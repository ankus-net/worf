using System.Diagnostics;
using System.Globalization;
using Npgsql;

namespace Worf.Tests;

/// <summary>
/// A node's server restarted under callgrind, which counts a backend's instructions, with those that worf.so ran among
/// them: what the instruction tests set side by side, 100 statements of a form and 400, whose difference is 300
/// statements' instructions without what starting them costs. Both are counted in one session, after a run that warms
/// it up, between three calls of pg_conf_load_time, which nothing else calls and at each of which callgrind writes out what the backend ran since
/// the one before: a session under callgrind takes ten seconds to start and end. The server starts under valgrind
/// through pg_ctl's -p, so every process it forks runs under it, and is started again as the node had it as this is
/// disposed. Linux alone, where valgrind runs, which CI installs.
/// </summary>
internal sealed class CallgrindServer : IAsyncDisposable
{
    private readonly TestNode _node;
    private readonly TemporaryDirectory _counts;

    private CallgrindServer(TestNode node, TemporaryDirectory counts)
    {
        _node = node;
        _counts = counts;
    }

    /// <summary>
    /// Stops a node's server and starts it again under callgrind.
    /// </summary>
    /// <param name="node">The node.</param>
    /// <param name="cancellationToken">Cancels the restart.</param>
    /// <returns>The server.</returns>
    public static async Task<CallgrindServer> StartAsync(TestNode node, CancellationToken cancellationToken)
    {
        string valgrind = Environment.GetEnvironmentVariable("PATH")?.Split(Path.PathSeparator)
            .Select(directory => Path.Join(directory, "valgrind")).FirstOrDefault(File.Exists)
            ?? throw new InvalidOperationException("valgrind, which counts the instructions, isn't on the PATH");
        TemporaryDirectory counts = new($"worf-callgrind-{Guid.NewGuid():N}");
        string wrapper = Path.Join(counts.FullName, "postgres");
        // The .NET runtime's collector reserves address space for its regions by the host's memory, more than valgrind
        // gives the process it runs on a host with plenty, where the server didn't start: Ankus starts its own servers
        // under valgrind with a range of 32 GB, which the wrapper sets too unless the environment does.
        // pgstat_report_stat, which a backend calls between statements, and all it calls leave the counts. It checks the
        // clock while any statistics wait to be reported and flushes them at most once a second, and PostgreSQL keeps
        // I/O statistics, and from 18 each backend's own, whatever track_counts says. A statement under callgrind runs
        // some 50 times as long as without it, so a flush lands in one session's count and not its twin's: on 19, a
        // SELECT 1 after a draw from the managed sequence counted 100 instructions fewer than one after a draw from a
        // plain sequence in one run, and 100 more in another, each an I/O flush. --toggle-collect turns collection off
        // at the start unless --collect-atstart follows it.
        await File.WriteAllTextAsync(wrapper, $$"""
            #!/bin/sh
            [ -n "${DOTNET_GCRegionRange+set}" ] || export DOTNET_GCRegionRange={{GcRegionRange}}
            exec {{valgrind}} --tool=callgrind --trace-children=yes --vgdb=no --dump-before={{Marker}} --toggle-collect=pgstat_report_stat --collect-atstart=yes --callgrind-out-file={{counts.FullName}}/cg.%p {{node.ProgramPathOf("postgres")}} "$@"

            """, cancellationToken);
        if (!OperatingSystem.IsWindows())
        {
            File.SetUnixFileMode(wrapper, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        }

        await node.StopAsync("fast", cancellationToken);
        await node.StartServerAsync(cancellationToken, postgres: wrapper);
        return new CallgrindServer(node, counts);
    }

    // The address range the .NET runtime's collector reserves for its regions under valgrind, in hexadecimal bytes, as
    // DOTNET_GCRegionRange reads it: 32 GB, Ankus's own for the servers it starts under valgrind.
    private const string GcRegionRange = "800000000";

    // The function at whose start callgrind writes out a backend's counts, which neither PostgreSQL's statements here nor
    // worf's own call.
    private const string Marker = "pg_conf_load_time";

    /// <summary>
    /// Runs a session's statements, after a statement that settles glibc's malloc thresholds, the statements that set
    /// it up and a run of the shorter statements that warms it up, uncounted, and counts the instructions of the longer
    /// run of them less the shorter's, and those of worf.so: the session's first statements fill caches and keep what
    /// the guard keeps of a statement, which two sessions' counts set side by side cancel and one session's don't.
    /// </summary>
    /// <param name="database">The session's database.</param>
    /// <param name="setup">Statements the session runs first, as a draw.</param>
    /// <param name="warming">Statements of the same form that run before, uncounted.</param>
    /// <param name="shorter">The statements counted first, sent at once, each its own transaction.</param>
    /// <param name="longer">The statements counted after them, sent the same way.</param>
    /// <param name="cancellationToken">Cancels the session.</param>
    /// <returns>The instructions the longer run took more than the shorter, and worf.so's.</returns>
    public async Task<(long Total, long Worf)> CountAsync(string database, IReadOnlyList<string> setup, IReadOnlyList<string> warming,
        IReadOnlyList<string> shorter, IReadOnlyList<string> longer, CancellationToken cancellationToken)
    {
        int pid;
        await using (NpgsqlConnection session = await _node.OpenAsync(database, cancellationToken))
        {
            pid = session.ProcessID;

            // glibc's malloc thresholds settle as the cost tests settle them, with a value of 30 MB made of 30 kB pieces:
            // repeat's copy of one byte 30 million times took most of a session's time under callgrind.
            List<string> first = ["SELECT pg_catalog.length(pg_catalog.repeat(pg_catalog.repeat('x', 30000), 1000))", .. setup];
            foreach (string statement in first)
            {
                await using NpgsqlCommand command = new(statement, session) { CommandTimeout = 300 };
                _ = await command.ExecuteNonQueryAsync(cancellationToken);
            }

            foreach (IReadOnlyList<string> run in new[] { warming, shorter, longer })
            {
                await using NpgsqlBatch batch = new(session) { EnableErrorBarriers = true, Timeout = 900 };
                foreach (string statement in run.Append($"SELECT pg_catalog.{Marker}()"))
                {
                    batch.BatchCommands.Add(new NpgsqlBatchCommand(statement));
                }

                _ = await batch.ExecuteNonQueryAsync(cancellationToken);
            }
        }

        // The second and third parts, each what ran since the part before it, end at the same place in a call of the
        // marker, so that the difference is the statements' alone.
        (long Total, long Worf) shorterCount = await ReadAsync(pid, 2, cancellationToken);
        (long Total, long Worf) longerCount = await ReadAsync(pid, 3, cancellationToken);
        return (longerCount.Total - shorterCount.Total, longerCount.Worf - shorterCount.Worf);
    }

    // A part of a backend's counts as callgrind writes it out, once it has.
    private async Task<(long Total, long Worf)> ReadAsync(int pid, int part, CancellationToken cancellationToken)
    {
        string file = Path.Join(_counts.FullName, string.Create(CultureInfo.InvariantCulture, $"cg.{pid}.{part}"));
        Stopwatch waited = Stopwatch.StartNew();
        while (!File.Exists(file) || !File.ReadLines(file).Any(line => line.StartsWith("totals:", StringComparison.Ordinal)))
        {
            if (waited.Elapsed > TimeSpan.FromMinutes(3))
            {
                throw new TimeoutException($"callgrind's count {part} of backend {pid}");
            }

            await Task.Delay(100, cancellationToken);
        }

        return Read(file);
    }

    /// <summary>
    /// Stops the server and starts it again as the node had it.
    /// </summary>
    /// <returns>The work.</returns>
    public async ValueTask DisposeAsync()
    {
        using TemporaryDirectory counts = _counts;
        await _node.StopAsync("fast", CancellationToken.None);
        await _node.StartServerAsync(CancellationToken.None);
    }

    // The functions of PostgreSQL's builds with assertions that check and scribble on memory, which a build without
    // them doesn't run: they charge a statement for what the session keeps allocated and for the sizes it allocates,
    // and so drift by a thousand instructions a statement from one session to the next, and more than 26,000 against
    // a database without worf, where worf's own share holds to an instruction.
    private static readonly HashSet<string> s_checking =
    [
        "randomize_mem", "wipe_mem", "AllocSetCheck", "GenerationCheck", "SlabCheck", "BumpCheck", "MemoryContextCheck",
    ];

    // Whether a function is one of the C library's copies of its string and memory functions, which it picks as a
    // process starts by the processor's features and caches, as valgrind passes them on: worf's extra instructions over
    // the database without worf drifted by up to 10% between runs of one commit on CI's runners, in two clusters, as
    // the runners' processors differ, where the instructions in worf.so held to one. Those copies leave the counts on
    // both sides, as the functions above do.
    private static bool Picked(string function)
        => function.StartsWith("__mem", StringComparison.Ordinal) || function.StartsWith("__str", StringComparison.Ordinal) ||
            function.StartsWith("__stp", StringComparison.Ordinal) || function.StartsWith("__rawmemchr", StringComparison.Ordinal) ||
            function.StartsWith("__wmem", StringComparison.Ordinal) || function.StartsWith("__wcs", StringComparison.Ordinal);

    // A function's name without the level callgrind gives a call of it within itself, as MemoryContextCheck'2, which
    // checks a context's children before PostgreSQL 17.
    private static string Unrecursed(string function)
    {
        int level = function.IndexOf('\'', StringComparison.Ordinal);
        return level < 0 ? function : function[..level];
    }

    // Whether a call is one a build with assertions makes to scribble on memory it frees: wipe_mem, inlined into the
    // memory contexts' functions, fills a freed chunk with memset, a 30 MB one in one session and not its twin, which
    // a build without assertions doesn't.
    private static bool Wipes(string caller, string callee)
        => callee.Contains("memset", StringComparison.Ordinal) && (caller.StartsWith("AllocSet", StringComparison.Ordinal) ||
            caller.StartsWith("Generation", StringComparison.Ordinal) || caller.StartsWith("Slab", StringComparison.Ordinal) ||
            caller.StartsWith("Bump", StringComparison.Ordinal));

    // A callgrind file's instructions, but for those of the functions above and those they call, and those worf.so
    // ran: each function's own cost lines after the object and the function they're in, less the inclusive cost of each
    // call those functions make to another function, the line after its calls= line, which the other's own cost lines
    // counted; a call of one of them by another isn't, as the callee's own lines weren't counted, and its calls are
    // taken off in turn. A name follows its number where the number first comes, as a called function's may.
    private static (long Total, long Worf) Read(string file)
    {
        Dictionary<string, string> objects = [];
        Dictionary<string, string> functions = [];
        string current = "";
        string function = "";
        bool checking = false;
        bool callsChecking = false;
        bool wipes = false;
        long total = 0;
        long worf = 0;
        bool call = false;
        foreach (string line in File.ReadLines(file))
        {
            bool ownObject = line.StartsWith("ob=", StringComparison.Ordinal);
            bool ownFunction = line.StartsWith("fn=", StringComparison.Ordinal);
            if (ownObject || ownFunction || line.StartsWith("cob=", StringComparison.Ordinal) || line.StartsWith("cfn=", StringComparison.Ordinal))
            {
                Dictionary<string, string> names = ownObject || line[1] == 'o' ? objects : functions;
                int open = line.IndexOf('=', StringComparison.Ordinal) + 1;
                int close = line.IndexOf(')', StringComparison.Ordinal);
                string id = close > 0 ? line[open..(close + 1)] : line[open..];
                if (close > 0 && line.Length > close + 2)
                {
                    names[id] = line[(close + 2)..];
                }

                if (ownObject)
                {
                    current = names.GetValueOrDefault(id, id);
                }
                else if (ownFunction)
                {
                    function = Unrecursed(names.GetValueOrDefault(id, id));
                    checking = s_checking.Contains(function) || Picked(function);
                }
                else if (line[1] == 'f')
                {
                    string callee = Unrecursed(names.GetValueOrDefault(id, id));
                    callsChecking = s_checking.Contains(callee) || Picked(callee);
                    wipes = Wipes(function, callee);
                }
            }
            else if (line.StartsWith("calls=", StringComparison.Ordinal))
            {
                call = true;
            }
            else if (line.Length > 0 && (char.IsAsciiDigit(line[0]) || line[0] is '+' or '-' or '*'))
            {
                long cost = long.Parse(line.AsSpan(line.LastIndexOf(' ') + 1), CultureInfo.InvariantCulture);
                if (call)
                {
                    call = false;
                    total -= (checking || wipes) && !callsChecking ? cost : 0;
                    continue;
                }

                total += checking ? 0 : cost;
                worf += current.EndsWith("/worf.so", StringComparison.Ordinal) ? cost : 0;
            }
        }

        return (total, worf);
    }
}
