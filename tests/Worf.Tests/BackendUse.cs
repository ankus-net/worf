using System.Diagnostics;
using System.Globalization;

namespace Worf.Tests;

/// <summary>
/// What a server process has used so far: its CPU, and on Linux the time it waited, runnable, for a processor and the
/// times it slept, from its scheduler statistics. Elsewhere the CPU is the processor time the system gives, which
/// Windows counts in ticks of 15.6 ms, and the rest is zero. A cost test reports what each side's server used over the
/// rounds it measured, which tells work the statements cost from time their server waited, and a wait for a
/// processor from one for anything else.
/// </summary>
/// <param name="Cpu">The CPU, in 100-nanosecond ticks.</param>
/// <param name="Waited">The time spent runnable on no processor, in the same ticks.</param>
/// <param name="Slept">The times the process slept.</param>
internal readonly record struct BackendUse(long Cpu, long Waited, long Slept)
{
    /// <summary>
    /// Reads what a process has used so far.
    /// </summary>
    /// <param name="pid">The process.</param>
    /// <returns>What it has used.</returns>
    public static BackendUse Read(int pid)
    {
        string process = pid.ToString(CultureInfo.InvariantCulture);
        if (OperatingSystem.IsLinux())
        {
            // schedstat holds the nanoseconds run, the nanoseconds waited on a run queue and the times run.
            const string Sleeps = "voluntary_ctxt_switches:";
            string[] stats = File.ReadAllText($"/proc/{process}/schedstat").Split(' ');
            string? sleeps = File.ReadLines($"/proc/{process}/status").FirstOrDefault(line => line.StartsWith(Sleeps, StringComparison.Ordinal));
            long slept = sleeps is null ? 0 : long.Parse(sleeps.AsSpan(Sleeps.Length).Trim(), CultureInfo.InvariantCulture);
            return new BackendUse(long.Parse(stats[0], CultureInfo.InvariantCulture) / 100, long.Parse(stats[1], CultureInfo.InvariantCulture) / 100, slept);
        }

        using Process server = Process.GetProcessById(pid);
        return new BackendUse(server.TotalProcessorTime.Ticks, 0, 0);
    }

    /// <summary>
    /// Gives what a process used between two reads.
    /// </summary>
    /// <param name="after">The later read.</param>
    /// <param name="before">The earlier one.</param>
    /// <returns>What it used between them.</returns>
    public static BackendUse operator -(BackendUse after, BackendUse before) =>
        new(after.Cpu - before.Cpu, after.Waited - before.Waited, after.Slept - before.Slept);

    /// <summary>
    /// Adds what a process used over two stretches.
    /// </summary>
    /// <param name="first">The first stretch's.</param>
    /// <param name="second">The second's.</param>
    /// <returns>Both.</returns>
    public static BackendUse operator +(BackendUse first, BackendUse second) =>
        new(first.Cpu + second.Cpu, first.Waited + second.Waited, first.Slept + second.Slept);

    /// <summary>
    /// Describes what a process used, as a cost test reports it.
    /// </summary>
    /// <returns>The description.</returns>
    public override string ToString() => OperatingSystem.IsLinux()
        ? string.Create(CultureInfo.InvariantCulture, $"{Cpu / 1e4:F1} ms CPU, {Waited / 1e4:F1} ms waiting for a processor, {Slept} sleeps")
        : string.Create(CultureInfo.InvariantCulture, $"{Cpu / 1e4:F1} ms CPU");
}
