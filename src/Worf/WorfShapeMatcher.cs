using System.Runtime.CompilerServices;

namespace Worf;

/// <summary>
/// Sets the words of a plan's shape against a kept shape's as the guard walks the plan, writing none of them, as the
/// next statement of the shape the last statement found had does: writing and hashing a shape to look it up cost a
/// one-row INSERT of a new text each time 300 instructions more.
/// </summary>
internal ref struct WorfShapeMatcher : IWorfShapeSink
{
    private readonly ReadOnlySpan<long> _against;
    private int _length;
    private bool _differs;

    /// <summary>
    /// Initializes a new instance of the <see cref="WorfShapeMatcher"/> struct.
    /// </summary>
    /// <param name="against">The kept shape.</param>
    internal WorfShapeMatcher(ReadOnlySpan<long> against)
    {
        _against = against;
        _length = 0;
        _differs = false;
    }

    /// <summary>
    /// Gets a value indicating whether the words taken are the kept shape, all of it.
    /// </summary>
    internal readonly bool Matches => !_differs && _length == _against.Length;

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Put(long word)
    {
        int length = _length;
        if ((uint)length < (uint)_against.Length && _against[length] == word)
        {
            _length = length + 1;
        }
        else
        {
            _differs = true;
        }
    }

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Put(long low, long high) => Put((uint)low | (high << 32));
}
