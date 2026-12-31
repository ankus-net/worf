using System.Diagnostics;
using System.Globalization;
using Npgsql;

namespace Worf.Tests;

/// <summary>
/// Checks what loading worf costs statements in a database that doesn't have it.
/// </summary>
[TestClass]
public sealed class PreloadCostTests
{
    private const string Database = "postgres";

    /// <summary>
    /// Gets or sets the test context.
    /// </summary>
    public TestContext TestContext { get; set; } = null!;

    /// <summary>
    /// Statements in a database without worf, on a server with worf in shared_preload_libraries, cost what they cost on
    /// a server that doesn't load worf, less than 1.25 times as long, a bound that catches a gross regression, and the
    /// loop below less than 1.1 times: SELECT 1, a SELECT of a new constant each time, a read and an update of a row by
    /// its key, a one-row INSERT and SELECT nextval, each sent 500 times a round, and a DO block that reads a row into a
    /// variable 1,000 times, sent 3 times. They took 1.3 to 1.6 times as long, and the DO block 2.45 to 2.65 times
    /// (3400): worf's executor hooks ran for each statement and called PostgreSQL's executor back through Ankus. Each
    /// form runs in sessions of its own on each server in turn, a round's statements sent at once, each its own
    /// transaction, and the median of its eight rounds, each against the other server's beside it, counts, after two
    /// that warm the sessions up. A form is measured again, four times at most, on both servers started again and in
    /// sessions opened the other way round, and counts as slow when every attempt measures it so. On some of CI's Linux
    /// runners a server runs the DO block at one of two speeds, about 33 or 39 ms of CPU a block, the same in every
    /// session until it stops, whether it loads worf or not: three servers on 19, one loading worf, started six times,
    /// had two without worf measure the loop 0.84 to 0.86 times as long as each other in three of the six, and the one
    /// loading worf 1.17 and 1.19 times as long as one without it in a fourth, where a CI run's five attempts on the
    /// same two servers had all measured it 1.18 times. The test's threads stay on one processor as it measures, as
    /// OneProcessor says. Commits don't wait for the disk. The test runs alone, as other tests' load hides the
    /// difference, and on every version.
    /// </summary>
    /// <returns>The test.</returns>
    [TestMethod]
    [DoNotParallelize]
    [TestCategory("EveryVersion")]
    public async Task StatementsWhereWorfIsntCostWhatTheyDoOnAServerWithoutIt()
    {
        CancellationToken token = TestContext.CancellationToken;
        await using TestNode loading = await TestNode.StartAsync("loading", ["synchronous_commit = off", "autovacuum = off"], token);
        await using TestNode bare = await TestNode.StartAsync("bare", ["synchronous_commit = off", "autovacuum = off", "shared_preload_libraries = ''"], token);
        Assert.AreEqual("worf", await loading.SafePsqlAsync(Database, "SHOW shared_preload_libraries", token), "the first server's libraries");
        Assert.AreEqual("", await bare.SafePsqlAsync(Database, "SHOW shared_preload_libraries", token), "the second server's libraries");
        foreach (TestNode node in new[] { loading, bare })
        {
            _ = await node.SafePsqlAsync(Database, """
                CREATE TABLE pt (id int PRIMARY KEY, v int);
                INSERT INTO pt SELECT g, g FROM generate_series(1, 100000) g;
                CREATE TABLE it (id bigserial, v int);
                CREATE SEQUENCE ps;
                """, token);
            _ = await node.SafePsqlAsync(Database, "VACUUM ANALYZE pt", token);
        }

        // A statement worf leaves alone, as every statement here is, takes less than 1.25 times as long, which catches a
        // gross regression alone, as the hosted runners' VMs measure worf's work at two to four times its share of a
        // desktop's time; the loop keeps its bound.
        const double LeftAlone = 1.25;
        (string What, string Statement, int Times, double Bound)[] forms =
        [
            ("SELECT 1", "SELECT 1", 500, LeftAlone),
            ("a SELECT of a new constant each time", "SELECT {0}", 500, LeftAlone),
            ("a read of a row by its key", "SELECT v FROM pt WHERE id = {1}", 500, LeftAlone),
            ("an update of a row by its key", "UPDATE pt SET v = v + 1 WHERE id = {1}", 500, LeftAlone),
            ("a one-row INSERT", "INSERT INTO it (v) VALUES (1)", 500, LeftAlone),
            ("SELECT nextval", "SELECT nextval('ps')", 500, LeftAlone),
            ("a DO block that reads a row into a variable 1,000 times",
                "DO $$ DECLARE x int; BEGIN FOR i IN 1..1000 LOOP SELECT v INTO x FROM pt WHERE id = 5; END LOOP; END $$", 3, 1.1),
        ];
        long next = 0;
        List<string> slow = [];
        await using OneProcessor pinned = await OneProcessor.PinAsync(token);
        TestContext.WriteLine(pinned.ToString());
        foreach ((string what, string statement, int times, double bound) in forms)
        {
            List<double> paired = [];
            TimeSpan loaded = TimeSpan.MaxValue;
            TimeSpan without = TimeSpan.MaxValue;
            (BackendUse Loading, BackendUse Bare) used = default;
            for (int attempt = 0; attempt < 5 && (attempt == 0 || Median(paired) >= bound); attempt++)
            {
                // A server runs the loop at one of two speeds for as long as it runs, on some of CI's Linux runners, as
                // the summary says, so a form measured again is measured on both servers started again, and by that
                // attempt's rounds alone.
                if (attempt > 0)
                {
                    foreach (TestNode node in new[] { loading, bare })
                    {
                        await node.StopAsync("fast", token);
                        await node.StartServerAsync(token);
                    }

                    paired.Clear();
                    loaded = TimeSpan.MaxValue;
                    without = TimeSpan.MaxValue;
                    used = default;
                }

                // The sessions open in turns, so that where the host runs the session it starts first falls to each side in
                // turn.
                NpgsqlConnection first = await (attempt % 2 == 0 ? loading : bare).OpenAsync(Database, token);
                NpgsqlConnection second = await (attempt % 2 == 0 ? bare : loading).OpenAsync(Database, token);
                await using NpgsqlConnection withWorf = attempt % 2 == 0 ? first : second;
                await using NpgsqlConnection withoutWorf = attempt % 2 == 0 ? second : first;
                await pinned.KeepAwayAsync(withWorf.ProcessID, token);
                await MallocThresholds.SettleAsync(withWorf, token);
                await pinned.KeepAwayAsync(withoutWorf.ProcessID, token);
                await MallocThresholds.SettleAsync(withoutWorf, token);
                (NpgsqlConnection Connection, bool Loading)[] runs = [(withWorf, true), (withoutWorf, false)];
                for (int round = 0; round < 10; round++)
                {
                    string[] texts = [.. Enumerable.Range(0, times).Select(i => string.Format(CultureInfo.InvariantCulture, statement, next + i,
                        ((next + i) % 100000) + 1))];
                    next += times;
                    Dictionary<bool, TimeSpan> took = [];
                    foreach ((NpgsqlConnection connection, bool isLoading) in round % 2 == 0 ? runs : [.. runs.Reverse()])
                    {
                        await using NpgsqlBatch batch = new(connection) { EnableErrorBarriers = true, Timeout = 120 };
                        foreach (string text in texts)
                        {
                            batch.BatchCommands.Add(new NpgsqlBatchCommand(text));
                        }

                        BackendUse before = BackendUse.Read(connection.ProcessID);
                        Stopwatch timing = Stopwatch.StartNew();
                        await using (NpgsqlDataReader reader = await batch.ExecuteReaderAsync(token))
                        {
                            do
                            {
                                while (await reader.ReadAsync(token))
                                {
                                    _ = reader.GetValue(0);
                                }
                            }
                            while (await reader.NextResultAsync(token));
                        }

                        timing.Stop();
                        BackendUse spent = BackendUse.Read(connection.ProcessID) - before;
                        took[isLoading] = timing.Elapsed;
                        if (round >= 2)
                        {
                            used = isLoading ? (used.Loading + spent, used.Bare) : (used.Loading, used.Bare + spent);
                            loaded = isLoading && timing.Elapsed < loaded ? timing.Elapsed : loaded;
                            without = !isLoading && timing.Elapsed < without ? timing.Elapsed : without;
                        }
                    }

                    if (round >= 2)
                    {
                        paired.Add(took[true].TotalMilliseconds / took[false].TotalMilliseconds);
                    }
                }
            }

            TestContext.WriteLine($"{what}: fastest {loaded.TotalMilliseconds:F3} ms where worf is loaded, {without.TotalMilliseconds:F3} ms where it isn't, " +
                $"median of the paired rounds {Median(paired):F3}; the loading server's session {used.Loading}, the other's {used.Bare}");
            if (Median(paired) >= bound)
            {
                slow.Add($"{what}, whose paired rounds took {Median(paired):F3} times as long where worf is loaded (fastest {loaded}, against {without}), " +
                    $"its session over the measured rounds {used.Loading}, the other's {used.Bare}");
            }
        }

        Assert.IsEmpty(slow, $"the statements whose paired rounds took too long where worf is loaded: {string.Join("; ", slow)}");
    }

    // The middle of the ratios of paired rounds, the mean of the two in the middle for an even count, or 1 for none.
    private static double Median(List<double> ratios)
    {
        if (ratios.Count == 0)
        {
            return 1;
        }

        List<double> sorted = [.. ratios.Order()];
        return sorted.Count % 2 == 1 ? sorted[sorted.Count / 2] : (sorted[(sorted.Count / 2) - 1] + sorted[sorted.Count / 2]) / 2;
    }
}
