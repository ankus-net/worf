using System.ComponentModel;
using System.Globalization;
using System.Numerics;

namespace Worf.Tests;

/// <summary>
/// Keeps the test process's threads on one processor while a cost test times statements, and lets them run anywhere
/// again once disposed. In a quiet Linux virtual machine, a client whose threads woke on whichever processor was free
/// made a round of 40 statements take four times as long, and the fastest of 48 rounds differ by 0.6 to 1.9 times
/// between two sessions sending the same statements; with the client on one processor, they agree within a hundredth.
/// The servers' sessions a test measures run on the process's other processors, as a session that shares the client's
/// waits for it: on a CI runner of four processors, a session's SELECTs of 100 draws took 1.63 times as long as its
/// twin's for the same CPU, and sessions put on the client's processor on purpose measured 1.1 to 1.4. The threads are
/// moved with taskset, on Linux only: on CI's Windows runners, a client held to one processor made the session it
/// started first slower still.
/// </summary>
internal sealed class OneProcessor : IAsyncDisposable
{
    // The process's affinity mask before, to put back, or null if its threads weren't moved, and the processor they
    // were moved to.
    private readonly string? _mask;
    private readonly int _processor;

    private OneProcessor(string? mask, int processor = -1)
    {
        _mask = mask;
        _processor = processor;
    }

    /// <summary>
    /// Moves the test process's threads to the processor the caller runs on.
    /// </summary>
    /// <param name="cancellationToken">Cancels the move.</param>
    /// <returns>What lets the threads go on disposal.</returns>
    public static async Task<OneProcessor> PinAsync(CancellationToken cancellationToken)
    {
        if (!OperatingSystem.IsLinux())
        {
            return new OneProcessor(null);
        }

        string process = Environment.ProcessId.ToString(CultureInfo.InvariantCulture);
        try
        {
            // taskset -p reports "pid 123's current affinity mask: ffffff".
            (int read, string report, _) = await ProcessRunner.RunAsync("taskset", ["-p", process], cancellationToken);
            string mask = report.Trim().Split(' ')[^1];
            if (read != 0 || mask.Length == 0)
            {
                return new OneProcessor(null);
            }

            int processor = Thread.GetCurrentProcessorId();
            (int moved, _, _) = await ProcessRunner.RunAsync("taskset",
                ["-a", "-p", "-c", processor.ToString(CultureInfo.InvariantCulture), process], cancellationToken);
            return moved == 0 ? new OneProcessor(mask, processor) : new OneProcessor(null);
        }
        catch (Win32Exception)
        {
            // Without taskset, the threads stay where they are.
            return new OneProcessor(null);
        }
    }

    /// <summary>
    /// Has a server's session run on any processor the test process could but the one its threads were moved to.
    /// </summary>
    /// <param name="pid">The session's server process.</param>
    /// <param name="cancellationToken">Cancels the move.</param>
    /// <returns>The work.</returns>
    public async Task KeepAwayAsync(int pid, CancellationToken cancellationToken)
    {
        if (_mask is null)
        {
            return;
        }

        BigInteger allowed = BigInteger.Parse("0" + _mask.Replace(",", "", StringComparison.Ordinal), NumberStyles.HexNumber, CultureInfo.InvariantCulture);
        List<int> others = [];
        for (int cpu = 0; cpu < 4096 && allowed >> cpu != BigInteger.Zero; cpu++)
        {
            if (cpu != _processor && !(allowed >> cpu & BigInteger.One).IsZero)
            {
                others.Add(cpu);
            }
        }

        if (others.Count > 0)
        {
            _ = await ProcessRunner.RunAsync("taskset", ["-p", "-c", string.Join(',', others), pid.ToString(CultureInfo.InvariantCulture)], cancellationToken);
        }
    }

    /// <summary>
    /// Lets the test process's threads run where they could before.
    /// </summary>
    /// <returns>The work.</returns>
    public async ValueTask DisposeAsync()
    {
        if (_mask is not null)
        {
            _ = await ProcessRunner.RunAsync("taskset", ["-a", "-p", _mask, Environment.ProcessId.ToString(CultureInfo.InvariantCulture)],
                CancellationToken.None);
        }
    }
}
