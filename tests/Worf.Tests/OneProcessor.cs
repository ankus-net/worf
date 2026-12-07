using System.ComponentModel;
using System.Diagnostics;
using System.Globalization;
using System.Numerics;
using System.Runtime.InteropServices;

namespace Worf.Tests;

/// <summary>
/// Keeps the test process's threads on one processor while a cost test times statements, and lets them run anywhere
/// again once disposed. In a quiet Linux virtual machine, a client whose threads woke on whichever processor was free
/// made a round of 40 statements take four times as long, and the fastest of 48 rounds differ by 0.6 to 1.9 times
/// between two sessions sending the same statements; with the client on one processor, they agree within a hundredth.
/// The servers' sessions a test measures run on the process's processors outside the client's core, as one beside the
/// client costs more: on CI's Linux runners, of four processors, one measured session in three, on either side, used
/// 1.2 to 1.35 times the CPU of its twin over all its rounds, while it neither waited for a processor nor slept more,
/// and a session put on the client's processor on purpose measured 1.1 to 1.4. Where the
/// client's core has no other processor the process can use, the sessions run anywhere but on the client's. The
/// threads are moved with taskset on Linux, and on Windows with the processes' affinity masks, the sessions' too: a
/// client held to one processor there with its sessions left anywhere made the session it started first slower still,
/// as the sessions shared its processor. macOS lets no process choose its processors.
/// </summary>
internal sealed partial class OneProcessor : IAsyncDisposable
{
    // The process's affinity mask before, to put back, or null if its threads weren't moved, the processor they were
    // moved to, and those the measured sessions run on.
    private readonly string? _mask;
    private readonly int _processor;
    private readonly List<int> _away;

    private OneProcessor(string? mask, int processor = -1, List<int>? away = null)
    {
        _mask = mask;
        _processor = processor;
        _away = away ?? [];
    }

    /// <summary>
    /// Moves the test process's threads to the processor the caller runs on.
    /// </summary>
    /// <param name="cancellationToken">Cancels the move.</param>
    /// <returns>What lets the threads go on disposal.</returns>
    public static async Task<OneProcessor> PinAsync(CancellationToken cancellationToken)
    {
        if (OperatingSystem.IsWindows())
        {
            // Windows moves a process's threads with its affinity mask, which a process sets for another of its user's.
            using Process client = Process.GetCurrentProcess();
            long mask = client.ProcessorAffinity;
            int processor = Thread.GetCurrentProcessorId();
            long core = CoreOf(processor);
            List<int> others = [.. Enumerable.Range(0, 64).Where(cpu => (core >> cpu & 1) == 0 && (mask >> cpu & 1) != 0)];
            others = others.Count > 0 ? others : [.. Enumerable.Range(0, 64).Where(cpu => cpu != processor && (mask >> cpu & 1) != 0)];
            if (processor >= 64 || others.Count == 0)
            {
                return new OneProcessor(null);
            }

            client.ProcessorAffinity = (nint)(1L << processor);
            return new OneProcessor(mask.ToString("x", CultureInfo.InvariantCulture), processor, others);
        }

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
            return moved == 0 ? new OneProcessor(mask, processor, Away(mask, processor)) : new OneProcessor(null);
        }
        catch (Win32Exception)
        {
            // Without taskset, the threads stay where they are.
            return new OneProcessor(null);
        }
    }

    /// <summary>
    /// Has a server's session run on the processors the test process could use outside the core its threads were moved
    /// to.
    /// </summary>
    /// <param name="pid">The session's server process.</param>
    /// <param name="cancellationToken">Cancels the move.</param>
    /// <returns>The work.</returns>
    public async Task KeepAwayAsync(int pid, CancellationToken cancellationToken)
    {
        if (_away.Count > 0 && OperatingSystem.IsWindows())
        {
            using Process session = Process.GetProcessById(pid);
            session.ProcessorAffinity = (nint)_away.Aggregate(0L, (mask, cpu) => mask | (1L << cpu));
        }
        else if (_away.Count > 0)
        {
            _ = await ProcessRunner.RunAsync("taskset", ["-p", "-c", string.Join(',', _away), pid.ToString(CultureInfo.InvariantCulture)], cancellationToken);
        }
    }

    /// <summary>
    /// Describes where the client and the sessions it measures run, as a cost test reports it.
    /// </summary>
    /// <returns>The description.</returns>
    public override string ToString() => _mask is null
        ? "the client's threads run where the system puts them"
        : string.Create(CultureInfo.InvariantCulture, $"the client runs on processor {_processor}, the sessions it measures on {string.Join(',', _away)}");

    // The processors of an affinity mask outside a processor's core, as the system lists the core's threads, or, where
    // that leaves none, all but the processor.
    private static List<int> Away(string mask, int processor)
    {
        BigInteger allowed = BigInteger.Parse("0" + mask.Replace(",", "", StringComparison.Ordinal), NumberStyles.HexNumber, CultureInfo.InvariantCulture);
        List<int> usable = [];
        for (int cpu = 0; cpu < 4096 && allowed >> cpu != BigInteger.Zero; cpu++)
        {
            if (!(allowed >> cpu & BigInteger.One).IsZero)
            {
                usable.Add(cpu);
            }
        }

        HashSet<int> core = [processor];
        string threads = $"/sys/devices/system/cpu/cpu{processor.ToString(CultureInfo.InvariantCulture)}/topology/thread_siblings_list";
        if (File.Exists(threads))
        {
            // The list reads as "2-3" or "2,14".
            foreach (int[] ends in File.ReadAllText(threads).Trim().Split(',', StringSplitOptions.RemoveEmptyEntries)
                .Select(part => part.Split('-').Select(end => int.Parse(end, CultureInfo.InvariantCulture)).ToArray()))
            {
                core.UnionWith(Enumerable.Range(ends[0], ends[^1] - ends[0] + 1));
            }
        }

        List<int> outside = [.. usable.Where(cpu => !core.Contains(cpu))];
        return outside.Count > 0 ? outside : [.. usable.Where(cpu => cpu != processor)];
    }

    /// <summary>
    /// Lets the test process's threads run where they could before.
    /// </summary>
    /// <returns>The work.</returns>
    // The processors of a processor's core on Windows, as GetLogicalProcessorInformationEx lists the cores of the
    // processor group the process runs in, or the processor alone where it can't tell: a session on the client's
    // core's other processor ran its rounds at two speeds, 45 and 70 million cycles, as the client read its rows.
    private static long CoreOf(int processor)
    {
        const int RelationProcessorCore = 0;
        int size = 0;
        _ = GetLogicalProcessorInformationEx(RelationProcessorCore, 0, ref size);
        nint buffer = Marshal.AllocHGlobal(Math.Max(size, 1));
        try
        {
            if (!GetLogicalProcessorInformationEx(RelationProcessorCore, buffer, ref size))
            {
                return 1L << processor;
            }

            // Each entry is its relation, its size, and a processor relationship whose first group mask, at 32 bytes in,
            // holds the core's processors of its group.
            for (int at = 0; at < size; at += Marshal.ReadInt32(buffer, at + 4))
            {
                long processors = Marshal.ReadInt64(buffer, at + 32);
                if ((processors >> processor & 1) != 0)
                {
                    return processors;
                }
            }

            return 1L << processor;
        }
        finally
        {
            Marshal.FreeHGlobal(buffer);
        }
    }

    [LibraryImport("kernel32.dll", SetLastError = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    private static partial bool GetLogicalProcessorInformationEx(int relationship, nint buffer, ref int length);

    public async ValueTask DisposeAsync()
    {
        if (_mask is not null && OperatingSystem.IsWindows())
        {
            using Process client = Process.GetCurrentProcess();
            client.ProcessorAffinity = (nint)long.Parse(_mask, NumberStyles.HexNumber, CultureInfo.InvariantCulture);
        }
        else if (_mask is not null)
        {
            _ = await ProcessRunner.RunAsync("taskset", ["-a", "-p", _mask, Environment.ProcessId.ToString(CultureInfo.InvariantCulture)],
                CancellationToken.None);
        }
    }
}
