using System.Runtime.CompilerServices;

namespace Worf;

/// <summary>
/// The draws each managed sequence's shared pool holds for the statements that find no draws counted for them, as
/// 8-byte words, a cache line for each sequence at the place its entry has in the shared table of drawers, which
/// backends read and write without a call into PostgreSQL: whose pool it is, the count of changes to the blocks told
/// when it was filled, the draws it has left and those it gave that are still out. A statement takes its draw from
/// the pool in place of the check that takes the sequence's gate and reads its position, and the pool's promise in the
/// shared table holds the values back from every other count, as a statement's own count does, until each draw taken
/// is drawn or given back, however often the pool is filled meanwhile. A backend may take several draws at once.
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
    /// The word that holds the draws the pool has left, in its low <see cref="OutShift"/> bits, and above them the
    /// draws it gave that are out: taken and not yet drawn or given back, which a backend counts down once its draws
    /// are made, so that a take and a fill each read and change both at once.
    /// </summary>
    internal const int Draws = 2;

    /// <summary>
    /// The bits of the <see cref="Draws"/> word that hold the draws the pool has left, more than a pool holds.
    /// </summary>
    internal const int OutShift = 24;

    /// <summary>
    /// The word that holds the time a backend started to fill the pool, while one does, so that one fills it at a time.
    /// </summary>
    internal const int Filling = 3;

    private long _word;
}
