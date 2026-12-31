using System.Runtime.InteropServices;

namespace Worf;

/// <summary>
/// A plan the sequence range guard walked and left alone, of a statement that starts within another, as a PL/pgSQL
/// loop's does, kept by the plan's address while the plan's memory lasts: a statement that starts with the plan again
/// is left alone as before, without the walk, while nothing the walk read has changed since, as the stamps say.
/// </summary>
[StructLayout(LayoutKind.Sequential)]
internal struct WorfLeftAlonePlan
{
    /// <summary>
    /// The plan's address, or zero for a place that holds none.
    /// </summary>
    public nint Plan;

    /// <summary>
    /// The address of the plan's tree.
    /// </summary>
    public nint Tree;

    /// <summary>
    /// The entry's number, which the callback in the plan's memory removes it by.
    /// </summary>
    public long Number;

    /// <summary>
    /// How often the guard had heard of a change to a table, a type, a constraint, a function or a schema.
    /// </summary>
    public long TablesStamp;

    /// <summary>
    /// The blocks' version the backend had read.
    /// </summary>
    public long Version;

    /// <summary>
    /// The version of the blocks this backend's own transaction had changed.
    /// </summary>
    public long LocalVersion;

    /// <summary>
    /// The count of changes to the blocks told, as the backend last read them.
    /// </summary>
    public long Changes;

    /// <summary>
    /// The executor's flags the statement started with.
    /// </summary>
    public int Flags;

    /// <summary>
    /// Whether the plan calls a function or an operator, whose start PostgreSQL tells the object access hook of.
    /// </summary>
    public bool Calls;
}
