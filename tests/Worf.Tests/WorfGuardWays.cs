namespace Worf.Tests;

/// <summary>
/// Which way the guard took a statement's runs, as it notes each at DEBUG1.
/// </summary>
/// <param name="Plan">The runs that went by what the guard kept, found by the plan.</param>
/// <param name="Text">Those found by the text.</param>
/// <param name="Shape">Those found by the plan's shape.</param>
/// <param name="Full">The runs the guard followed in full.</param>
/// <param name="Hid">The runs that hid their table's triggers as they started.</param>
/// <param name="Walked">The runs the guard left alone after a walk of the plan.</param>
/// <param name="Notes">The guard's other notes at DEBUG1, the most frequent first, with their counts.</param>
internal sealed record WorfGuardWays(int Plan, int Text, int Shape, int Full, int Hid, int Walked, string Notes)
{
    /// <inheritdoc/>
    public override string ToString()
        => $"found {Plan} by plan, {Text} by text and {Shape} by shape, followed {Full} in full, hid {Hid} tables' triggers and walked {Walked} plans" +
            (Notes.Length > 0 ? $" ({Notes})" : "");
}
