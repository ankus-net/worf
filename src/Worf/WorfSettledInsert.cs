using Ankus.Postgres;

namespace Worf;

/// <summary>
/// What the sequence range guard keeps of an INSERT of one row whose guarded columns take their defaults, or of a
/// SELECT, once it has run in full: where the plan draws, and what the plan and the session looked like then. The
/// statement's next runs, as each turn of a loop makes one, go by it while nothing it rests on has changed, in place of
/// reading the plan, the table and the calls again.
/// </summary>
internal sealed class WorfSettledInsert
{
    /// <summary>
    /// Gets the plan's top node, which a plan made anew for the statement replaces.
    /// </summary>
    internal required nint Tree { get; init; }

    /// <summary>
    /// Gets where the text the statement came in is, and the statement's place and length in it.
    /// </summary>
    internal required (nint Source, int Location, int Length) Text { get; init; }

    /// <summary>
    /// Gets a hash of the statement's own text, which tells another statement that later stands where it stood.
    /// </summary>
    internal required long Hash { get; init; }

    /// <summary>
    /// Gets the statement's own text, for one that ran on its own, which the client sends again and PostgreSQL plans
    /// again each time, or null.
    /// </summary>
    internal byte[]? Bytes { get; init; }

    /// <summary>
    /// Gets the shape of the statement's plan, for one that ran on its own whose values are plain, which another
    /// statement whose values differ but whose plan has that shape goes by too, or null.
    /// </summary>
    internal long[]? Shape { get; init; }

    /// <summary>
    /// Gets the kinds of the plan's nodes, the top one first and each node's below it after it, which a plan made anew
    /// for the same text must have for the statement to go by what was kept, as its statistics may change it.
    /// </summary>
    internal required long[] Nodes { get; init; }

    /// <summary>
    /// Gets how often a table, a type, a function or a schema had changed, and the blocks, as the statement ran.
    /// </summary>
    internal required (long Tables, long Blocks, long Local) Stamp { get; init; }

    /// <summary>
    /// Gets the search path the statement ran under.
    /// </summary>
    internal required string SearchPath { get; init; }

    /// <summary>
    /// Gets the draws the plan makes for each row, by the step each stands at in the expression that works the row
    /// out, as PostgreSQL builds it, the last first, with the sequence each draws from and whether it is an identity
    /// column's, which is no call of nextval, and whether no step writes the sequence the call names, as for a
    /// constant, so that the draw's form that checks no privilege serves without a look at the expression's steps.
    /// </summary>
    internal required (int Step, uint Seqoid, bool Identity, bool Constant)[] Draws { get; init; }

    /// <summary>
    /// Gets a value indicating whether a step of that expression jumps to another, whose place a bracket put in before
    /// it moves.
    /// </summary>
    internal required bool Jumps { get; init; }

    /// <summary>
    /// Gets a value indicating whether a step of that expression reads a column of a row, which PostgreSQL checks the
    /// row's type for as the expression first runs: one that reads none needs no check.
    /// </summary>
    internal required bool ReadsColumns { get; init; }

    /// <summary>
    /// Gets the column whose value the guard's trigger sets against the value drawn, where the table's own triggers
    /// may change a row, or zero where the rows skip the trigger.
    /// </summary>
    internal required short Verifies { get; init; }

    /// <summary>
    /// Gets or sets the version of the blocks, and of this backend's own changes to them, at which every sequence the
    /// statement draws from was last found ready for a statement on its own: managed, unmoved and its grantor heard
    /// from.
    /// </summary>
    internal (long Version, long Local) ReadyAt { get; set; } = (-1, -1);

    /// <summary>
    /// Gets or sets the statement run, the versions of the blocks and of this backend's own changes, and the count of
    /// changes to the command's drawers, at which every sequence the statement draws from was last found ready for a
    /// statement within another: managed, unmoved, its grantor heard from, drawn from without its gate and counted
    /// for the run.
    /// </summary>
    internal (nint Run, long Version, long Local, long Changes) ReadyWithin { get; set; } = (0, -1, -1, -1);

    /// <summary>
    /// Gets the opcode each draw's step had when its kind was last looked up, and that kind, so that a statement that
    /// finds the same opcode at the step knows its kind without the lookup, which cost it 44 instructions.
    /// </summary>
    internal (long Opcode, ExprEvalOp Kind)[] Kinds => _kinds ??= new (long, ExprEvalOp)[Draws.Length];

    /// <summary>
    /// Gets the entry's number, which no other entry of the backend has.
    /// </summary>
    internal long Number { get; } = ++s_numbers;

    /// <summary>
    /// Gets or sets a value indicating whether the entry goes as the memory its plan is in does, so that its plan's
    /// address finds it alone.
    /// </summary>
    internal bool Bound { get; set; }

    private static long s_numbers;

    private (long Opcode, ExprEvalOp Kind)[]? _kinds;
}
