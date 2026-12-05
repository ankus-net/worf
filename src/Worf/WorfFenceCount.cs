namespace Worf;

/// <summary>
/// What shared memory holds of the fences: how many are held, which every write reads without the fences' lock, and
/// without a call into PostgreSQL.
/// </summary>
internal struct WorfFenceCount
{
    /// <summary>
    /// The number of fences held.
    /// </summary>
    public int Held;
}
