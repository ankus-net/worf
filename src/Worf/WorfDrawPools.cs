using System.Runtime.CompilerServices;

namespace Worf;

/// <summary>
/// The draws each managed sequence's shared pool holds for the statements that find no draws counted for them, as
/// 8-byte words, a cache line for each sequence at the place its entry has in the shared table of drawers, which
/// backends read and write without a call into PostgreSQL: whose pool it is, the count of changes to the blocks told
/// when it was filled, and the draws it has left. A statement takes its draw from the pool in place of the check
/// that takes the sequence's gate and reads its position, and the pool's promise in the shared table holds the
/// values back from every other count, as a statement's own count does. A backend may take several draws at once and
/// draw them while the pool isn't emptied to be filled again.
/// </summary>
[InlineArray(Entries * EntryLongs)]
internal struct WorfDrawPools
{
    /// <summary>
    /// The number of pools, one for each entry of the shared table of drawers.
    /// </summary>
    internal const int Entries = 1024;

    /// <summary>
    /// The size of a pool, in words: a cache line.
    /// </summary>
    internal const int EntryLongs = 8;

    /// <summary>
    /// The word that holds the pool's database, in its high half, and its sequence.
    /// </summary>
    internal const int Key = 0;

    /// <summary>
    /// The word that holds the count of changes to the blocks told when the pool was filled, which a draw taken from
    /// it must still read.
    /// </summary>
    internal const int Epoch = 1;

    /// <summary>
    /// The word that holds the draws the pool has left.
    /// </summary>
    internal const int Draws = 2;

    /// <summary>
    /// The word that holds the time a backend started to fill the pool, while one does, so that one fills it at a time.
    /// </summary>
    internal const int Filling = 3;

    /// <summary>
    /// The word that counts the times the pool was emptied to be filled again, or for a switch or another sequence,
    /// which a backend that took draws from it reads before it draws one of them: the promise of a pool filled since
    /// no longer counts them.
    /// </summary>
    internal const int Fills = 4;

    private long _word;
}
