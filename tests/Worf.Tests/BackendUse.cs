using System.Diagnostics;
using System.Globalization;
using System.Runtime.InteropServices;

namespace Worf.Tests;

/// <summary>
/// What a server process has used so far: its CPU and the part of it spent in the kernel, and on Linux its minor page
/// faults, the time it waited, runnable, for a processor and the times it slept, from its scheduler statistics. Elsewhere
/// the CPU is the processor time the system gives, which Windows counts in ticks of 15.6 ms, so on Windows the cycles
/// its processors ran it count, and the faults, waits and sleeps are zero. A cost test reports what each side's server used over the rounds it measured, which tells work the
/// statements cost from time their server waited, a wait for a processor from one for anything else, and the kernel's
/// work of mapping memory afresh, as glibc's thresholds can leave a session to, from the statements' own, as
/// <see cref="MallocThresholds"/> says.
/// </summary>
/// <param name="Cpu">The CPU, in 100-nanosecond ticks.</param>
/// <param name="Kernel">The part of the CPU spent in the kernel, in the same ticks, counted in the kernel's 10 ms ticks.</param>
/// <param name="Faults">The minor page faults.</param>
/// <param name="Waited">The time spent runnable on no processor, in the same ticks.</param>
/// <param name="Slept">The times the process slept.</param>
/// <param name="Cycles">On Windows, the processor cycles the process ran, as QueryProcessCycleTime gives them.</param>
internal readonly partial record struct BackendUse(long Cpu, long Kernel, long Faults, long Waited, long Slept, long Cycles = 0)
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
            // schedstat holds the nanoseconds run, the nanoseconds waited on a run queue and the times run; stat the minor
            // faults and the kernel's ticks, at 100 a second, as its 10th and 15th fields, the 8th and 13th past the
            // command's name.
            const string Sleeps = "voluntary_ctxt_switches:";
            string[] stats = File.ReadAllText($"/proc/{process}/schedstat").Split(' ');
            string stat = File.ReadAllText($"/proc/{process}/stat");
            string[] fields = stat[(stat.LastIndexOf(')') + 2)..].Split(' ');
            string? sleeps = File.ReadLines($"/proc/{process}/status").FirstOrDefault(line => line.StartsWith(Sleeps, StringComparison.Ordinal));
            long slept = sleeps is null ? 0 : long.Parse(sleeps.AsSpan(Sleeps.Length).Trim(), CultureInfo.InvariantCulture);
            return new BackendUse(long.Parse(stats[0], CultureInfo.InvariantCulture) / 100, long.Parse(fields[12], CultureInfo.InvariantCulture) * 100_000,
                long.Parse(fields[7], CultureInfo.InvariantCulture), long.Parse(stats[1], CultureInfo.InvariantCulture) / 100, slept);
        }

        // Windows counts a process's processor time in ticks of 15.6 ms, which tell nothing of a statement's work, and
        // its processors' cycles exactly, as QueryProcessCycleTime gives them.
        using Process server = Process.GetProcessById(pid);
        long cycles = OperatingSystem.IsWindows() && QueryProcessCycleTime(server.Handle, out ulong counted) ? (long)counted : 0;
        return new BackendUse(server.TotalProcessorTime.Ticks, server.PrivilegedProcessorTime.Ticks, 0, 0, 0, cycles);
    }

    [LibraryImport("kernel32.dll", SetLastError = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    private static partial bool QueryProcessCycleTime(nint process, out ulong cycles);

    /// <summary>
    /// Gives what a process used between two reads.
    /// </summary>
    /// <param name="after">The later read.</param>
    /// <param name="before">The earlier one.</param>
    /// <returns>What it used between them.</returns>
    public static BackendUse operator -(BackendUse after, BackendUse before) =>
        new(after.Cpu - before.Cpu, after.Kernel - before.Kernel, after.Faults - before.Faults, after.Waited - before.Waited, after.Slept - before.Slept,
            after.Cycles - before.Cycles);

    /// <summary>
    /// Adds what a process used over two stretches.
    /// </summary>
    /// <param name="first">The first stretch's.</param>
    /// <param name="second">The second's.</param>
    /// <returns>Both.</returns>
    public static BackendUse operator +(BackendUse first, BackendUse second) =>
        new(first.Cpu + second.Cpu, first.Kernel + second.Kernel, first.Faults + second.Faults, first.Waited + second.Waited, first.Slept + second.Slept,
            first.Cycles + second.Cycles);

    /// <summary>
    /// Describes what a process used, as a cost test reports it.
    /// </summary>
    /// <returns>The description.</returns>
    public override string ToString() => OperatingSystem.IsLinux()
        ? string.Create(CultureInfo.InvariantCulture,
            $"{Cpu / 1e4:F1} ms CPU, {Kernel / 1e4:F0} ms of it in the kernel, {Faults} page faults, {Waited / 1e4:F1} ms waiting for a processor, {Slept} sleeps")
        : OperatingSystem.IsWindows()
            ? string.Create(CultureInfo.InvariantCulture, $"{Cycles / 1e6:F1} million cycles, {Cpu / 1e4:F1} ms CPU, {Kernel / 1e4:F1} ms of it in the kernel")
            : string.Create(CultureInfo.InvariantCulture, $"{Cpu / 1e4:F1} ms CPU, {Kernel / 1e4:F1} ms of it in the kernel");
}
