using System.Runtime.CompilerServices;

namespace Worf;

/// <summary>
/// Writes the words of a plan's shape, as the guard reads it to find a kept statement, into an array kept for the
/// backend, which grows as a shape needs: the walk carries it on its stack, as words written through the guard's
/// static fields cost each 18 instructions.
/// </summary>
internal ref struct WorfShapeWriter : IWorfShapeSink
{
    private long[] _words;
    private int _length;

    /// <summary>
    /// Initializes a new instance of the <see cref="WorfShapeWriter"/> struct, which writes from the start of an array.
    /// </summary>
    /// <param name="words">The array.</param>
    internal WorfShapeWriter(long[] words)
    {
        _words = words;
        _length = 0;
    }

    /// <summary>
    /// Gets the array the words are in, which is another than the one given where the shape outgrew it.
    /// </summary>
    internal readonly long[] Words => _words;

    /// <summary>
    /// Gets how many words are written.
    /// </summary>
    internal readonly int Length => _length;

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Put(long word)
    {
        long[] words = _words;
        int length = _length;
        if ((uint)length < (uint)words.Length)
        {
            words[length] = word;
            _length = length + 1;
        }
        else
        {
            Grow(word);
        }
    }

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Put(long low, long high) => Put((uint)low | (high << 32));

    private void Grow(long word)
    {
        Array.Resize(ref _words, _words.Length * 2);
        _words[_length++] = word;
    }
}
