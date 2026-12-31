namespace Worf;

/// <summary>
/// What the guard read of statements, kept by each statement's text, the search path and the role it runs as. The
/// texts it keeps are bounded in number and in length together, as a session that sends many long statements, each
/// with values of its own, would otherwise keep every one.
/// </summary>
/// <typeparam name="T">What is kept of a statement.</typeparam>
internal sealed class WorfTextCache<T>
{
    // The most statements, and the most characters of their texts, kept at once: the cache starts again past either.
    private const int MostTexts = 1000;
    private const long MostCharacters = 1 << 19;

    private readonly Dictionary<(string Text, string Path, uint User), T> _kept = [];
    private long _characters;

    /// <summary>
    /// Finds what is kept of a statement.
    /// </summary>
    /// <param name="key">The statement's text, the search path and the role it runs as.</param>
    /// <param name="value">What is kept, when it is.</param>
    /// <returns>Whether anything is kept.</returns>
    internal bool TryGetValue((string Text, string Path, uint User) key, out T value) => _kept.TryGetValue(key, out value!);

    /// <summary>
    /// Keeps what was read of a statement, unless its text alone is longer than the cache holds.
    /// </summary>
    /// <param name="key">The statement's text, the search path and the role it runs as.</param>
    /// <param name="value">What to keep.</param>
    internal void Keep((string Text, string Path, uint User) key, T value)
    {
        long characters = key.Text.Length + key.Path.Length;
        if (characters > MostCharacters / 8)
        {
            return;
        }

        if (_kept.Count >= MostTexts || _characters + characters > MostCharacters)
        {
            Clear();
        }

        if (_kept.TryAdd(key, value))
        {
            _characters += characters;
        }
        else
        {
            _kept[key] = value;
        }
    }

    /// <summary>
    /// Forgets every statement.
    /// </summary>
    internal void Clear()
    {
        _kept.Clear();
        _characters = 0;
    }
}
