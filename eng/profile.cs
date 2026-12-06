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
// Usage: dotnet run eng/profile.cs -- --port <port> --output <directory> [--host <host>] [--batches <count>] [--copies <count>]

#:package Npgsql

using System.Diagnostics;
using System.Globalization;
using Npgsql;

string host = "127.0.0.1";
int port = 5432;
string output = "artifacts/profile";
int batches = 1200;
int copies = 40;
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

// Runs a program and gives its exit code.
static int Run(string program, string arguments)
{
    using Process process = Process.Start(new ProcessStartInfo(program, arguments) { UseShellExecute = false })!;
    process.WaitForExit();
    return process.ExitCode;
}
