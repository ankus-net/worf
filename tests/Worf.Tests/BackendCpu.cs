using System.Diagnostics;
using System.Globalization;

namespace Worf.Tests;

/// <summary>
/// Reads the CPU a server process has used: on Linux in nanoseconds from its scheduler statistics, and elsewhere as the
/// processor time the system gives, which Windows counts in ticks of 15.6 ms, so that only CPU over a second or more
/// compares there. A cost test that finds statements slow reports their server's CPU, which tells work the statements
/// cost from time their server waited.
/// </summary>
internal static class BackendCpu
{
    /// <summary>
    /// Reads a process's CPU so far, in 100-nanosecond ticks.
    /// </summary>
    /// <param name="pid">The process.</param>
    /// <returns>The CPU it has used.</returns>
    public static long Read(int pid)
    {
        if (OperatingSystem.IsLinux())
        {
            string stats = File.ReadAllText($"/proc/{pid.ToString(CultureInfo.InvariantCulture)}/schedstat");
            return long.Parse(stats.AsSpan(0, stats.IndexOf(' ', StringComparison.Ordinal)), CultureInfo.InvariantCulture) / 100;
        }

        using Process server = Process.GetProcessById(pid);
        return server.TotalProcessorTime.Ticks;
    }
}
