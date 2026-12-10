using System.Globalization;

namespace Worf.Tests;

/// <summary>
/// The costs of a cost test's rounds, each side's by its session and its place there, the warm round first, and on
/// Windows the cycles each side's backends ran over the measured rounds by thread, by each thread's place among its
/// process's by when it started: what tells a session's first rounds, or a thread beside the session's own, from the
/// statements' work, where a profile of many batches in long sessions and a test's few rounds in new ones differ.
/// </summary>
internal sealed class RoundCosts
{
    private readonly Dictionary<string, SortedDictionary<int, List<double>>> _rounds = [];
    private readonly Dictionary<string, SortedDictionary<int, long>> _threads = [];

    /// <summary>
    /// Notes a round's cost.
    /// </summary>
    /// <param name="side">The side it ran on.</param>
    /// <param name="session">The session it ran in, among the side's.</param>
    /// <param name="cost">Its cost, as the test counts it.</param>
    public void Add(string side, int session, double cost)
    {
        SortedDictionary<int, List<double>> sessions = _rounds.TryGetValue(side, out SortedDictionary<int, List<double>>? kept) ? kept : _rounds[side] = [];
        (sessions.TryGetValue(session, out List<double>? rounds) ? rounds : sessions[session] = []).Add(cost);
    }

    /// <summary>
    /// Notes the cycles a side's backend's threads ran over a measured round.
    /// </summary>
    /// <param name="side">The side.</param>
    /// <param name="before">The threads' cycles before the round.</param>
    /// <param name="after">Their cycles after it.</param>
    public void AddThreads(string side, Dictionary<int, (int Place, long Cycles)> before, Dictionary<int, (int Place, long Cycles)> after)
    {
        if (after.Count == 0)
        {
            return;
        }

        SortedDictionary<int, long> places = _threads.TryGetValue(side, out SortedDictionary<int, long>? kept) ? kept : _threads[side] = [];
        foreach ((int id, (int place, long cycles)) in after)
        {
            places[place] = places.GetValueOrDefault(place) + cycles - (before.TryGetValue(id, out (int Place, long Cycles) was) ? was.Cycles : 0);
        }
    }

    /// <inheritdoc/>
    public override string ToString() => string.Join("; ", _rounds.Select(side =>
        $"{side.Key} rounds by session {string.Join(" ", side.Value.Select(session => $"[{string.Join(" ", session.Value.Select(cost => cost.ToString(cost >= 1e5 ? "0.00e0" : "F3", CultureInfo.InvariantCulture)))}]"))}" +
        (_threads.TryGetValue(side.Key, out SortedDictionary<int, long>? places)
            ? $", million cycles by thread {string.Join(" ", places.Select(place => (place.Value / 1e6).ToString("F1", CultureInfo.InvariantCulture)))}" : "")));
}
