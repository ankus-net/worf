using System.ComponentModel;
using System.Globalization;

namespace Worf.Tests;

/// <summary>
/// Keeps the test process's threads on one processor while a cost test times statements, and lets them run anywhere
/// again once disposed. In a quiet Linux virtual machine, a client whose threads woke on whichever processor was free
/// made a round of 40 statements take four times as long, and the fastest of 48 rounds differ by 0.6 to 1.9 times
/// between two sessions sending the same statements; with the client on one processor, they agree within a hundredth.
/// The servers run where they did. The threads are moved with taskset, on Linux only: on CI's Windows runners, a
/// client held to one processor made the session it started first slower still.
/// </summary>
internal sealed class OneProcessor : IAsyncDisposable
{
    // The process's affinity mask before, to put back, or null if its threads weren't moved.
    private readonly string? _mask;

    private OneProcessor(string? mask) => _mask = mask;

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

            string processor = Thread.GetCurrentProcessorId().ToString(CultureInfo.InvariantCulture);
            (int moved, _, _) = await ProcessRunner.RunAsync("taskset", ["-a", "-p", "-c", processor, process], cancellationToken);
            return new OneProcessor(moved == 0 ? mask : null);
        }
        catch (Win32Exception)
        {
            // Without taskset, the threads stay where they are.
            return new OneProcessor(null);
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
