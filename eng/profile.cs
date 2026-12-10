// Times and profiles, with Windows Performance Recorder, the statements the cost tests compare: a new-text SELECT
// nextval and a one-row INSERT of a new number, each over a managed sequence and a plain one in worf's database and over
// a plain one in a database without worf, sent as the tests send them, a batch of statements each followed by a Sync,
// and a COPY of 100,000 rows into a table whose identity column's sequence is managed, or plain. Each side runs in three
// sessions of its own, in turns, the sides' order reversed each turn, as one session's kernel time and caches differ
// from another's by more than worf's work does on Windows, each after one statement that settles glibc's malloc
// thresholds where there are any and two batches that warm it up. Each session's batches run untraced, then traced as
// often again, WPR sampling every processor every
// millisecond, its default, with stacks on the samples alone, as sampled.wprp has it: the CPU profile's stack walks on
// every context switch and ready thread queued work into the sessions that their untraced batches don't do. Each trace
// is written beside a file with the session's process ID, the statements or rows it ran, and the untraced and traced
// batches' times a statement or row, for etl.cs, which sets the trace's processor time against them. The cluster must
// be running, with databases w and bare as the profile workflow makes them. WPR needs an elevated session, as hosted
// runners have; elsewhere the batches run twice untraced.
//
// With --as-test it runs the SELECT nextval and the INSERT as StatementsThatDraw and InsertsWithTheirValues measure them
// instead: three new sessions a side, opened at once, each settled and without JIT, the client's threads on one
// processor and the sessions' kept off its core, and 12 rounds of 500 statements, each in the next session of each side, the
// sides' order reversed each round, the first three warming the sessions up; each round's cycles of the session's
// process, as QueryProcessCycleTime gives them, and of each of its threads, and the medians of the measured rounds'
// ratios to the side without worf, as the tests count them. The nine measured rounds then run again traced, in one
// trace a form, which etl.cs reads by each session's process.
// Usage: dotnet run eng/profile.cs -- --port <port> --output <directory> [--host <host>] [--batches <count>] [--copies <count>] [--as-test]

#:package Npgsql
#:property AllowUnsafeBlocks=true

using System.Diagnostics;
using System.Globalization;
using System.Runtime.InteropServices;
using Npgsql;

string host = "127.0.0.1";
int port = 5432;
string output = "artifacts/profile";
int batches = 1200;
int copies = 40;
bool asTest = false;
for (int index = 0; index < args.Length; index++)
{
    switch (args[index])
    {
        case "--host":
            host = args[++index];
            break;
        case "--port":
            port = int.Parse(args[++index], CultureInfo.InvariantCulture);
            break;
        case "--output":
            output = args[++index];
            break;
        case "--batches":
            batches = int.Parse(args[++index], CultureInfo.InvariantCulture);
            break;
        case "--copies":
            copies = int.Parse(args[++index], CultureInfo.InvariantCulture);
            break;
        case "--as-test":
            asTest = true;
            break;
        default:
            Console.Error.WriteLine($"Unknown option: {args[index]}");
            return 1;
    }
}

const int PerBatch = 500;
const int PerCopy = 100_000;
string profile = Path.GetFullPath(Path.Join(AppContext.GetData("EntryPointFileDirectoryPath") as string ?? "eng", "sampled.wprp")) + "!Sampled";
Directory.CreateDirectory(output);
(string Name, string Statement)[] forms =
[
    ("nextval", "SELECT nextval('{0}'), {1}"),
    ("insert", "INSERT INTO dt_{0} (v) VALUES ({1})"),
    ("copy", "COPY idt_{0} (v) FROM STDIN"),
];
(string Name, string Database, string Sequence)[] sides = [("managed", "w", "s1"), ("plain", "w", "plain_s"), ("bare", "bare", "plain_s")];
long next = 1_000_000;
const int Sessions = 3;
if (asTest)
{
    return await AsTestAsync();
}

foreach ((string form, string statement) in forms)
{
    bool copying = form == "copy";
    int rounds = (copying ? copies : batches) / Sessions;
    int perRound = copying ? PerCopy : PerBatch;
    for (int turn = 0; turn < Sessions; turn++)
    {
        foreach ((string side, string database, string sequence) in turn % 2 == 0 ? sides : [.. sides.Reverse()])
        {
            await using NpgsqlConnection session = new($"Host={host};Port={port};Username=postgres;Database={database};Pooling=false");
            await session.OpenAsync();
            await using (NpgsqlCommand settle = new("SELECT pg_catalog.length(pg_catalog.repeat('x', 30000000))", session))
            {
                _ = await settle.ExecuteScalarAsync();
            }

            string sql = statement.Replace("{0}", sequence, StringComparison.Ordinal);
            for (int i = 0; i < 2; i++)
            {
                _ = copying ? await CopyAsync(session, sql) : await BatchAsync(session, sql);
            }

            double untraced = 0;
            for (int i = 0; i < rounds; i++)
            {
                untraced += copying ? await CopyAsync(session, sql) : await BatchAsync(session, sql);
            }

            string name = Path.Join(output, string.Create(CultureInfo.InvariantCulture, $"{form}-{side}-{turn}"));
            bool tracing = OperatingSystem.IsWindows();
            if (tracing && Run("wpr", $"-start \"{profile}\" -filemode") != 0)
            {
                Console.Error.WriteLine("wpr couldn't start, as without an elevated session");
                return 1;
            }

            double traced = 0;
            for (int i = 0; i < rounds; i++)
            {
                traced += copying ? await CopyAsync(session, sql) : await BatchAsync(session, sql);
            }

            if (tracing)
            {
                _ = Run("wpr", $"-stop \"{name}.etl\"");
            }

            long ran = (long)rounds * perRound;
            double untracedEach = untraced * 1000 / ran;
            double tracedEach = traced * 1000 / ran;
            await File.WriteAllTextAsync($"{name}.txt", string.Create(CultureInfo.InvariantCulture, $"{session.ProcessID} {ran} {untracedEach:F4} {tracedEach:F4}"));
            Console.WriteLine(string.Create(CultureInfo.InvariantCulture,
                $"{form} {side}: {untracedEach:F3} us a {(copying ? "row" : "statement")} untraced, {tracedEach:F3} traced, over {ran} each; traced as {name}.etl, session {session.ProcessID}"));
        }
    }
}

return 0;

// Sends a batch of statements, each with a number of its own, and gives its time in milliseconds.
async Task<double> BatchAsync(NpgsqlConnection session, string statement)
{
    await using NpgsqlBatch batch = new(session) { EnableErrorBarriers = true, Timeout = 120 };
    for (int i = 0; i < PerBatch; i++)
    {
        batch.BatchCommands.Add(new NpgsqlBatchCommand(statement.Replace("{1}", (next++).ToString(CultureInfo.InvariantCulture), StringComparison.Ordinal)));
    }

    Stopwatch timing = Stopwatch.StartNew();
    await using (NpgsqlDataReader reader = await batch.ExecuteReaderAsync())
    {
        do
        {
            while (await reader.ReadAsync())
            {
                // The rows are read only so that the session sends them all, as the cost tests read theirs.
            }
        }
        while (await reader.NextResultAsync());
    }

    return timing.Elapsed.TotalMilliseconds;
}

// Copies rows of a number each into a table, and gives the time in milliseconds.
async Task<double> CopyAsync(NpgsqlConnection session, string copy)
{
    Stopwatch timing = Stopwatch.StartNew();
    await using (NpgsqlBinaryImporter importer = await session.BeginBinaryImportAsync(copy.Replace("FROM STDIN", "FROM STDIN (FORMAT BINARY)", StringComparison.Ordinal)))
    {
        for (int i = 0; i < PerCopy; i++)
        {
            await importer.StartRowAsync();
            await importer.WriteAsync((int)(next++ % int.MaxValue));
        }

        _ = await importer.CompleteAsync();
    }

    return timing.Elapsed.TotalMilliseconds;
}

// Runs the SELECT nextval and the INSERT as the cost tests run them, as --as-test says.
async Task<int> AsTestAsync()
{
    const int WarmRounds = 3;
    const int MeasuredRounds = 9;
    using Process client = Process.GetCurrentProcess();
    long allowed = OperatingSystem.IsWindows() ? client.ProcessorAffinity : 0;
    int processor = Thread.GetCurrentProcessorId();
    long away = allowed & ~CoreOf(processor);
    away = away != 0 ? away : allowed & ~(1L << processor);
    if (OperatingSystem.IsWindows() && away != 0)
    {
        client.ProcessorAffinity = (nint)(1L << processor);
    }

    Console.WriteLine(away != 0 ? $"the client runs on processor {processor}, the sessions on those outside its core, mask {away:x}" : "the client's threads run where the system puts them");
    foreach ((string form, string statement) in forms.Where(form => form.Name != "copy"))
    {
        List<NpgsqlConnection>[] sessions = [.. sides.Select(_ => new List<NpgsqlConnection>())];
        try
        {
            for (int session = 0; session < Sessions; session++)
            {
                for (int side = 0; side < sides.Length; side++)
                {
                    NpgsqlConnection opened = new($"Host={host};Port={port};Username=postgres;Database={sides[side].Database};Pooling=false");
                    await opened.OpenAsync();
                    sessions[side].Add(opened);
                    if (OperatingSystem.IsWindows() && away != 0)
                    {
                        using Process backend = Process.GetProcessById(opened.ProcessID);
                        backend.ProcessorAffinity = (nint)away;
                    }

                    await using NpgsqlCommand settle = new("SELECT pg_catalog.length(pg_catalog.repeat('x', 30000000)); SET jit = off", opened);
                    _ = await settle.ExecuteNonQueryAsync();
                }
            }

            // The rounds untraced, as the tests count them, and the measured ones again traced.
            for (int pass = 0; pass < 2; pass++)
            {
                bool tracing = pass == 1 && OperatingSystem.IsWindows();
                string name = Path.Join(output, $"{form}-astest");
                if (tracing && Run("wpr", $"-start \"{profile}\" -filemode") != 0)
                {
                    Console.Error.WriteLine("wpr couldn't start, as without an elevated session");
                    return 1;
                }

                List<double>[] pairs = [[], []];
                Dictionary<string, List<string>> rounds = sides.ToDictionary(side => side.Name, _ => new List<string>());
                Dictionary<string, Dictionary<int, long>> threads = sides.ToDictionary(side => side.Name, _ => new Dictionary<int, long>());
                for (int round = pass == 0 ? 0 : WarmRounds; round < WarmRounds + MeasuredRounds; round++)
                {
                    double[] cycles = new double[sides.Length];
                    foreach (int side in round % 2 == 0 ? Enumerable.Range(0, sides.Length) : Enumerable.Range(0, sides.Length).Reverse())
                    {
                        NpgsqlConnection session = sessions[side][round % Sessions];
                        Dictionary<int, (int Place, long Cycles)> before = ThreadCycles(session.ProcessID);
                        long started = ProcessCycles(session.ProcessID);
                        _ = await BatchAsync(session, statement.Replace("{0}", sides[side].Sequence, StringComparison.Ordinal));
                        cycles[side] = ProcessCycles(session.ProcessID) - started;
                        rounds[sides[side].Name].Add(string.Create(CultureInfo.InvariantCulture, $"s{round % Sessions}:{cycles[side] / 1e6:F2}"));
                        foreach ((int id, (int place, long ran)) in ThreadCycles(session.ProcessID))
                        {
                            threads[sides[side].Name][place] = threads[sides[side].Name].GetValueOrDefault(place) + ran - (before.TryGetValue(id, out (int Place, long Cycles) was) ? was.Cycles : 0);
                        }
                    }

                    if (round >= WarmRounds)
                    {
                        pairs[0].Add(cycles[0] / cycles[2]);
                        pairs[1].Add(cycles[1] / cycles[2]);
                    }
                }

                if (tracing)
                {
                    _ = Run("wpr", $"-stop \"{name}.etl\"");
                    await File.WriteAllLinesAsync($"{name}.txt", sides.SelectMany((side, at) => sessions[at].Select((session, number) =>
                        string.Create(CultureInfo.InvariantCulture, $"{session.ProcessID} {MeasuredRounds / Sessions * PerBatch} {form}-astest-{side.Name}-{number}"))));
                }

                Console.WriteLine(string.Create(CultureInfo.InvariantCulture,
                    $"{form}, {(pass == 0 ? "untraced" : "traced")}: medians of the paired rounds {Median(pairs[0]):F3} managed and {Median(pairs[1]):F3} plain"));
                foreach ((string side, _, _) in sides)
                {
                    Console.WriteLine($"  {side} rounds, million cycles: {string.Join(" ", rounds[side])}; by thread: " +
                        string.Join(" ", threads[side].OrderBy(place => place.Key).Select(place => (place.Value / 1e6).ToString("F1", CultureInfo.InvariantCulture))));
                }
            }
        }
        finally
        {
            foreach (NpgsqlConnection session in sessions.SelectMany(side => side))
            {
                await session.DisposeAsync();
            }
        }
    }

    return 0;
}

// The middle of a list of ratios, the mean of the two in the middle for an even count.
static double Median(List<double> ratios)
{
    List<double> sorted = [.. ratios.Order()];
    return sorted.Count == 0 ? 1 : sorted.Count % 2 == 1 ? sorted[sorted.Count / 2] : (sorted[(sorted.Count / 2) - 1] + sorted[sorted.Count / 2]) / 2;
}

// The cycles a process's processors ran it, on Windows, or 0.
static long ProcessCycles(int pid)
{
    if (!OperatingSystem.IsWindows())
    {
        return 0;
    }

    using Process process = Process.GetProcessById(pid);
    return NativeCalls.QueryProcessCycleTime(process.Handle, out ulong cycles) ? (long)cycles : 0;
}

// The cycles each of a process's threads ran, on Windows, by its ID, with its place among them by when it started.
static Dictionary<int, (int Place, long Cycles)> ThreadCycles(int pid)
{
    Dictionary<int, (int Place, long Cycles)> threads = [];
    if (!OperatingSystem.IsWindows())
    {
        return threads;
    }

    using Process process = Process.GetProcessById(pid);
    List<(int Id, DateTime Started)> started = [];
    foreach (ProcessThread thread in process.Threads)
    {
        using (thread)
        {
            try
            {
                started.Add((thread.Id, thread.StartTime));
            }
            catch (InvalidOperationException)
            {
                // The thread ended as it was read.
            }
        }
    }

    int place = 0;
    foreach ((int id, _) in started.OrderBy(thread => thread.Started).ThenBy(thread => thread.Id))
    {
        nint handle = NativeCalls.OpenThread(0x0800, false, (uint)id);
        if (handle != 0)
        {
            threads[id] = (place, NativeCalls.QueryThreadCycleTime(handle, out ulong cycles) ? (long)cycles : 0);
            _ = NativeCalls.CloseHandle(handle);
        }

        place++;
    }

    return threads;
}

// The processors of a processor's core on Windows, as GetLogicalProcessorInformationEx lists them, or the processor
// alone where it can't tell.
static long CoreOf(int processor)
{
    if (!OperatingSystem.IsWindows())
    {
        return 1L << processor;
    }

    int size = 0;
    _ = NativeCalls.GetLogicalProcessorInformationEx(0, 0, ref size);
    nint buffer = Marshal.AllocHGlobal(Math.Max(size, 1));
    try
    {
        if (!NativeCalls.GetLogicalProcessorInformationEx(0, buffer, ref size))
        {
            return 1L << processor;
        }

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

// Runs a program and gives its exit code.
static int Run(string program, string arguments)
{
    using Process process = Process.Start(new ProcessStartInfo(program, arguments) { UseShellExecute = false })!;
    process.WaitForExit();
    return process.ExitCode;
}

// Windows' calls for the cycles a process and its threads ran.
internal static partial class NativeCalls
{
    [LibraryImport("kernel32.dll", SetLastError = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    internal static partial bool QueryProcessCycleTime(nint process, out ulong cycles);

    [LibraryImport("kernel32.dll", SetLastError = true)]
    internal static partial nint OpenThread(uint access, [MarshalAs(UnmanagedType.Bool)] bool inherit, uint threadId);

    [LibraryImport("kernel32.dll", SetLastError = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    internal static partial bool QueryThreadCycleTime(nint thread, out ulong cycles);

    [LibraryImport("kernel32.dll")]
    [return: MarshalAs(UnmanagedType.Bool)]
    internal static partial bool CloseHandle(nint handle);

    [LibraryImport("kernel32.dll", SetLastError = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    internal static partial bool GetLogicalProcessorInformationEx(int relationship, nint buffer, ref int length);
}
