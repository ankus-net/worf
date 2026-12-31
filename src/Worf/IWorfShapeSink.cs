namespace Worf;

/// <summary>
/// Takes the words of a plan's shape as the guard walks the plan: <see cref="WorfShapeWriter"/> writes them, and
/// <see cref="WorfShapeMatcher"/> sets them against a kept shape's without writing them. The walk is built for each,
/// so a word costs only what the one taking it does.
/// </summary>
internal interface IWorfShapeSink
{
    /// <summary>
    /// Takes a word.
    /// </summary>
    /// <param name="word">The word.</param>
    void Put(long word);

    /// <summary>
    /// Takes two values of 32 bits as one word, the first in its low half.
    /// </summary>
    /// <param name="low">The first.</param>
    /// <param name="high">The second.</param>
    void Put(long low, long high);
}
