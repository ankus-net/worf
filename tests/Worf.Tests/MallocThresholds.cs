using Npgsql;

namespace Worf.Tests;

/// <summary>
/// Settles a measured session's malloc thresholds where its server runs on glibc, so that the statements a cost test
/// compares map no memory afresh in one session that they reuse in another. glibc maps an allocation at or above its
/// mmap threshold, and as it frees a mapped one larger than the threshold it raises the threshold to that size and its
/// trim threshold to twice it, so which of PostgreSQL's blocks a session maps, and faults in page by page, on every
/// statement depends on what the session freed before. A VALUES list of 5,000 rows took 1,200 more page faults a list
/// in one session than in another of the same server, and 1.30 times as long for the same instructions: in worf's
/// database, and, with the mmap threshold fixed, in the database without worf, at 0.80. With both thresholds fixed high
/// neither session faulted, and the lists took 1.01 times as long. A 30 MB value, mapped and freed, raises both
/// thresholds above anything a measured statement allocates, after which the sessions took 236 faults a list each and
/// the lists 1.01 to 1.03 times as long. Elsewhere it costs one allocation.
/// </summary>
internal static class MallocThresholds
{
    /// <summary>
    /// Settles a session's malloc thresholds, as <see cref="MallocThresholds"/> says.
    /// </summary>
    /// <param name="session">The session.</param>
    /// <param name="cancellationToken">Cancels the statement.</param>
    /// <returns>The settling.</returns>
    public static async Task SettleAsync(NpgsqlConnection session, CancellationToken cancellationToken)
    {
        await using NpgsqlCommand settle = new("SELECT pg_catalog.length(pg_catalog.repeat('x', 30000000))", session);
        _ = await settle.ExecuteScalarAsync(cancellationToken);
    }
}
