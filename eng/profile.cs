// Times and profiles, with Windows Performance Recorder, the statements the cost tests compare: a new-text SELECT
// nextval and a one-row INSERT of a new number, each over a managed sequence and a plain one in worf's database and over
// a plain one in a database without worf, sent as the tests send them, a batch of statements each followed by a Sync.
// Each side runs in a session of its own, after one statement that settles glibc's malloc thresholds where there are
// any and two batches that warm it up. Every side is timed first, then traced: WPR samples every processor every
// millisecond, its default, while the side's batches run, as a faster rate's stack walks doubled each statement's
// time, and each trace is written beside a file with the session's process ID and
// the statements it ran, for etl.cs. The cluster must be running, with databases w and bare as the profile workflow
// makes them. WPR needs an elevated session, as hosted runners have.
// Usage: dotnet run eng/profile.cs -- --port <port> --output <directory> [--batches <count>]

#:package Npgsql

using System.Diagnostics;
using System.Globalization;
using Npgsql;

int port = 5432;
string output = "artifacts/profile";
int batches = 120;
for (int index = 0; index < args.Length; index++)
{
    switch (args[index])
    {
        case "--port":
            port = int.Parse(args[++index], CultureInfo.InvariantCulture);
            break;
        case "--output":
            output = args[++index];
            break;
        case "--batches":
            batches = int.Parse(args[++index], CultureInfo.InvariantCulture);
            break;
        default:
            Console.Error.WriteLine($"Unknown option: {args[index]}");
            return 1;
    }
}

const int PerBatch = 500;
Directory.CreateDirectory(output);
(string Name, string Statement)[] forms =
[
    ("nextval", "SELECT nextval('{0}'), {1}"),
    ("insert", "INSERT INTO dt_{0} (v) VALUES ({1})"),
];
(string Name, string Database, string Sequence)[] sides = [("managed", "w", "s1"), ("plain", "w", "plain_s"), ("bare", "bare", "plain_s")];
long next = 1_000_000;
foreach ((string form, string statement) in forms)
{
    foreach ((string side, string database, string sequence) in sides)
    {
        await using NpgsqlConnection session = new($"Host=127.0.0.1;Port={port};Username=postgres;Database={database};Pooling=false");
        await session.OpenAsync();
        await using (NpgsqlCommand settle = new("SELECT pg_catalog.length(pg_catalog.repeat('x', 30000000))", session))
        {
            _ = await settle.ExecuteScalarAsync();
        }

        for (int i = 0; i < 2; i++)
        {
            _ = await BatchAsync(session, statement, sequence);
        }

        double fastest = double.MaxValue;
        for (int i = 0; i < 8; i++)
        {
            fastest = Math.Min(fastest, await BatchAsync(session, statement, sequence));
        }

        string name = Path.Join(output, $"{form}-{side}");
        if (Run("wpr", "-start CPU -filemode") != 0)
        {
            Console.Error.WriteLine("wpr couldn't start, as without an elevated session");
            return 1;
        }

        for (int i = 0; i < batches; i++)
        {
            _ = await BatchAsync(session, statement, sequence);
        }

        _ = Run("wpr", $"-stop \"{name}.etl\"");
        await File.WriteAllTextAsync($"{name}.txt", string.Create(CultureInfo.InvariantCulture, $"{session.ProcessID} {batches * PerBatch}"));
        Console.WriteLine(string.Create(CultureInfo.InvariantCulture,
            $"{form} {side}: fastest batch {fastest:F2} ms, {fastest * 1000 / PerBatch:F2} us a statement; traced as {name}.etl, session {session.ProcessID}"));
    }
}

return 0;

// Sends a batch of statements, each with a number of its own, and gives its time in milliseconds.
async Task<double> BatchAsync(NpgsqlConnection session, string statement, string sequence)
{
    await using NpgsqlBatch batch = new(session) { EnableErrorBarriers = true, Timeout = 120 };
    for (int i = 0; i < PerBatch; i++)
    {
        batch.BatchCommands.Add(new NpgsqlBatchCommand(statement.Replace("{0}", sequence, StringComparison.Ordinal)
            .Replace("{1}", (next++).ToString(CultureInfo.InvariantCulture), StringComparison.Ordinal)));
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

// Runs a program and gives its exit code.
static int Run(string program, string arguments)
{
    using Process process = Process.Start(new ProcessStartInfo(program, arguments) { UseShellExecute = false })!;
    process.WaitForExit();
    return process.ExitCode;
}
