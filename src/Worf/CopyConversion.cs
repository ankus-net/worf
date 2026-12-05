using System.Buffers;
using System.Text;
using Ankus.Postgres;

namespace Worf;

/// <summary>
/// Copies a table whose values convert from the provider's types through PostgreSQL's own <c>COPY FROM</c>, as the
/// other tables are copied. Each row's converted values are converted as replication converts a value sent as text,
/// and written as the column type's output writes them, which COPY's input reads back, and a value that fails names
/// its row and column as COPY's errors do. Under <c>worf.exception_behaviour</c> other than <c>error</c>, which copies
/// every table this way, a row that fails, whether a value fails to convert, its column's input refuses it or a
/// constraint does, is skipped and recorded in <c>worf.exception_log</c>, or disables the subscription once the copy
/// rolls back. Under <c>discard</c> and <c>transdiscard</c>, the table copies in batches, each in its own <c>COPY</c>
/// and subtransaction, which go on past each row that fails, its values converted first in subtransactions that write
/// nothing, so that a row whose value fails to convert is left out without a <c>COPY</c> failing. Under
/// <c>sub_disable</c>, the table copies in one <c>COPY</c>, in a subtransaction, and a row that fails, which COPY names,
/// is read again to record.
/// </summary>
internal static unsafe partial class CopyConversion
{
    // The operation the exception log records a row of the copy as.
    private const string Operation = "COPY";

    // The copy in progress: the connection its rows come from and whether they ended, the number of the last row
    // read, a row still to pass to COPY and how much of it is left, and COPY's state.
    private static WorfConnection? s_conn;
    private static bool s_ended;
    private static ulong s_line;
    private static byte[] s_row = new byte[8192];
    private static int s_rowStart;
    private static int s_rowEnd;
    private static CopyFromStateData* s_cstate;

    // The rows of a copy in batches that failed: those of the batch under way, by their place in it, which are recorded
    // in order once it's copied, and those to record since, in the copy's transaction, a run at a time, so that a copy
    // that skips many rows neither keeps them all nor takes a transaction ID for each. The rows to record are written as
    // the exception log records them, one after another, in the database encoding, which PostgreSQL takes as they are,
    // so that rows however wide take no memory of their own, and each copied column's name as a JSON string. A row
    // goes in whole up to the most jsonb holds, and is recorded without its data past that.
    private const int RecordRows = 1000;
    private const int RecordBytes = 8 * 1024 * 1024;
    private static readonly List<(ulong Line, int Row, PgException Error)> s_batchFailed = [];
    private static readonly List<(long ActionCounter, int Start, int Length, PgException Error)> s_toRecord = [];
    private static byte[] s_toRecordJson = new byte[64 * 1024];
    private static int s_toRecordBytes;
    private static int s_rowJsonStart;
    private static bool s_rowTooLarge;
    private static byte[][] s_columnNames = [];
    private static readonly SearchValues<byte> s_jsonEscapes = SearchValues.Create([.. Enumerable.Range(0, 0x20).Select(b => (byte)b), (byte)'"', (byte)'\\']);

    // Each copied column's conversion, or null, a converted column's name and its type's output function, the memory
    // context a row converts in, a value's text, which COPY's errors show, and the row as converted.
    private static WorfColumnConversion?[] s_conversions = [];
    private static sbyte** s_names;
    private static FmgrInfo* s_outputs;
    private static MemoryContextData* s_context;
    private static byte* s_text;
    private static int s_textSize;
    private static byte[] s_converted = new byte[8192];
    private static int s_convertedLength;

    // How many of the provider's rows a copy in batches copies in one subtransaction, and how much of their text at
    // most, past one row: as one fails, the rows before it are copied again and the copy goes on after it, or, when
    // COPY names no row, the batch is split in halves.
    private const int BatchRows = 1000;
    private const int BatchBytes = 8 * 1024 * 1024;

    // When worf.exception_behaviour skips or records rows: what the exception log records with each, or null, the
    // behaviour, and the copied columns' names.
    private static WorfFailedChange? s_change;
    private static WorfExceptionBehaviour s_behaviour;

    // The target's immediate unique indexes and exclusion constraints that a batch's rows are checked against before its
    // COPY under discard and transdiscard; the table, qualified; the fields in the copy's rows of the columns they read,
    // the relation of a batch's rows as the checks read them, and its column of each row's place; and the text of
    // those fields as they're checked.
    private static List<HeldConstraint> s_heldConstraints = [];
    private static string s_heldTable = "";
    private static int[] s_heldFields = [];
    private static string s_heldCandidates = "";
    private static string? s_heldTests;
    private static string s_heldRow = "";
    private static byte[] s_keyText = [];
    private static List<string> s_columns = [];

    // A row or merge that failed under sub_disable, which disables the subscription once the copy rolls back.
    private static (WorfFailedChange Change, PgException Error)? s_disabling;

    // A batch of the provider's rows: their bytes, where each starts and how long it is, and the first's number, which
    // the others follow. Then the rows that converted, which COPY reads: their text, where each starts and how long it
    // is, and which of the batch's rows it is, and the next and the end of those a copy of the batch passes to COPY,
    // and how much of the one under way COPY has read.
    private static byte[] s_batchData = new byte[64 * 1024];
    private static readonly List<(int Start, int Length)> s_batchRows = new(BatchRows);
    private static ulong s_batchLine;
    private static byte[] s_batchText = new byte[64 * 1024];
    private static readonly List<(int Start, int Length, int Row)> s_batchConverted = new(BatchRows);
    private static int s_batchNext;
    private static int s_batchEnd;
    private static int s_batchRead;

    // What a copy in batches checks of each row besides COPY, so that a row that fails is left out, rather than fail its
    // batch's COPY, which would take a transaction ID and a copy of the rows before it again: each copied column's
    // input, which the conversion step runs on the rows' text, with the input function, type parameter and typmod of
    // each, and the condition each batch's COPY runs on each row once its defaults are in, which numbers the row as the
    // provider's, and checks the table's NOT NULL columns and CHECK constraints, leaving a row that fails out as it's
    // recorded, with each check's error, and the rows it left out in the COPY under way. A later failure of that COPY
    // copies them again, so they're kept only once it succeeds.
    private static FmgrInfo* s_checkInputs;
    private static uint[] s_checkIoparams = [];
    private static int[] s_checkTypmods = [];
    private static List* s_checkWhere;
    private static readonly List<(string State, string Message)> s_checkErrors = [];
    private static readonly List<(ulong Line, int Row, PgException Error)> s_checkSkipped = [];
    private static bool s_checking;
    private static int s_copyIndex;
    private static int s_copyRow;

    // The line COPY was at as a copy ended, which a failure leaves naming the row that failed.
    private static ulong s_failedLine;

    [PgNativeCallback(nameof(ReadRows))]
    private static partial copy_data_source_cb DataSource { get; }

    [PgNativeCallback(nameof(ReadBatch))]
    private static partial copy_data_source_cb BatchSource { get; }

    /// <summary>
    /// Copies the rows of a <c>COPY ... TO STDOUT</c> started on the connection into a local table, or a table of its
    /// columns, converting the columns that need it. Runs in the copy's target transaction.
    /// </summary>
    /// <param name="conn">The provider connection, whose copy has started.</param>
    /// <param name="rel">The remote relation, mapped to the local table.</param>
    /// <param name="into">The table the rows go into: the local table, or one with its copied columns.</param>
    /// <param name="attnames">The copied columns, in order.</param>
    /// <param name="conversions">Each local column's conversion, by its number less one, or null where the column's
    /// own input reads the provider's text, or null when no column converts.</param>
    /// <param name="commitLsn">The position the copy is consistent with, which the exception log records.</param>
    /// <param name="restart">Starts the provider's copy again, for a copy in batches.</param>
    /// <returns>The number of rows copied.</returns>
    internal static ulong Copy(WorfConnection conn, WorfRelation rel, uint into, List<string> attnames,
        WorfColumnConversion?[]? conversions, ulong commitLsn, Action restart)
    {
        RelationData* relation = NativeMethods.table_open(into, RowExclusiveLock);
        RelationData* table = into == rel.Reloid ? relation : NativeMethods.table_open(rel.Reloid, NoLock);
        MemoryContextData* context;
        fixed (byte* name = "worf copy conversion\0"u8)
        {
            // The name is static, as a memory context's has to be.
            context = NativeMethods.AllocSetContextCreateInternal(NativeGlobals.CurrentMemoryContext, (sbyte*)name, 0,
                8 * 1024, 8 * 1024 * 1024);
        }

        try
        {
            ParseState* pstate = NativeMethods.make_parsestate(null);
            _ = NativeMethods.addRangeTableEntryForRelation(pstate, relation, AccessShareLock, null, false, false);
            List* attnamelist = null;
            s_conversions = new WorfColumnConversion?[attnames.Count];
            s_names = (sbyte**)NativeMethods.palloc0((ulong)(sizeof(sbyte*) * attnames.Count));
            s_outputs = (FmgrInfo*)NativeMethods.palloc0((ulong)(sizeof(FmgrInfo) * attnames.Count));
            for (int i = 0; i < attnames.Count; i++)
            {
                sbyte* attname = Worf.PStrDup(attnames[i]);
                attnamelist = NativeMethods.lappend(attnamelist, NativeMethods.makeString(attname));
                int attnum = NativeMethods.attnameAttNum(table, attname, false);
                if (attnum > 0 && conversions?[attnum - 1] is { } conversion)
                {
                    uint typoutput;
                    bool typisvarlena;
                    NativeMethods.getTypeOutputInfo(NativeMethods.TupleDescAttr(table->rd_att, attnum - 1)->atttypid, &typoutput,
                        &typisvarlena);
                    NativeMethods.fmgr_info(typoutput, &s_outputs[i]);
                    s_conversions[i] = conversion;
                    s_names[i] = attname;
                }
            }

            s_textSize = 256;
            s_text = (byte*)NativeMethods.palloc((ulong)s_textSize);
            s_conn = conn;
            s_ended = false;
            s_line = 0;
            s_rowStart = s_rowEnd = 0;
            s_context = context;
            s_change = null;

            // Unless worf.exception_behaviour stops at a failure, the rows that fail are recorded.
            s_batchFailed.Clear();
            s_toRecord.Clear();
            s_toRecordBytes = 0;
            if (Apply.ExceptionBehaviour != WorfExceptionBehaviour.Error)
            {
                WorfSubscription sub = Apply.MySubscription!;
                s_behaviour = Apply.ExceptionBehaviour;
                s_columns = attnames;
                s_columnNames = [.. attnames.Select(attname =>
                {
                    StringBuilder name = new();
                    Executor.EscapeJson(name, attname);
                    return Worf.ToServer(name.Append(": ").ToString());
                })];
                s_change = new WorfFailedChange
                {
                    Subscription = sub,
                    WriterNodeId = sub.Origin.Id,
                    CommitTime = NativeMethods.GetCurrentTransactionStartTimestamp(),
                    CommitLsn = commitLsn,
                    Operation = Operation,
                    Relation = rel,
                };
            }

            if (s_change is not null)
            {
                PrepareChecks(relation, attnames);
            }

            bool snapshot = !NativeMethods.ActiveSnapshotSet();
            if (snapshot)
            {
                NativeMethods.PushActiveSnapshot(NativeMethods.GetTransactionSnapshot());
            }

            // A copy that skips or records rows copies them all at once first, as fast as one that stops at a failure,
            // in a subtransaction, and only once a row fails, the copy starts again: under sub_disable to record the row
            // that failed, and otherwise, or when COPY named none, in batches, which find the rows that fail.
            ulong copied;
            if (s_change is null)
            {
                copied = CopyAll(pstate, relation, attnamelist);
            }
            else
            {
                try
                {
                    copied = PgTransaction.RunInSubtransaction(() => CopyAll(pstate, relation, attnamelist), PgSubtransactionMode.Atomic);
                }
                catch (PgException error) when (!Apply.IsTransient(error))
                {
                    // The rest of the provider's rows are read and passed over before the copy starts again.
                    ulong failedLine = s_failedLine;
                    while (!s_ended)
                    {
                        s_rowStart = s_rowEnd = 0;
                        PgInterrupts.Check();
                        if (s_conn!.Receive(TimeSpan.FromSeconds(1), out _) == PgReplicationReceiveStatus.Ended)
                        {
                            s_ended = true;
                        }
                    }

                    restart();
                    if (s_behaviour == WorfExceptionBehaviour.SubDisable && failedLine > 0)
                    {
                        if (FindRow(failedLine) is WorfFailedChange change)
                        {
                            s_disabling = (change, error);
                            throw;
                        }

                        restart();
                    }

                    WorfLog.Log($"copying table {rel.Nspname}.{rel.Relname} again in batches, as a row failed: {error.Message}");
                    copied = CopyInBatches(pstate, relation, attnamelist, attnames);
                }
            }

            if (snapshot)
            {
                NativeMethods.PopActiveSnapshot();
            }

            NativeMethods.free_parsestate(pstate);
            NativeMethods.MemoryContextDelete(context);
            return copied;
        }
        finally
        {
            s_checkWhere = null;
            s_checkInputs = null;
            s_checking = false;
            s_checkErrors.Clear();
            s_checkSkipped.Clear();
            s_conn = null;
            s_cstate = null;
            s_conversions = [];
            s_names = null;
            s_outputs = null;
            s_context = null;
            s_text = null;
            s_change = null;
            s_columnNames = [];
            s_batchFailed.Clear();
            s_toRecord.Clear();
            s_toRecordBytes = 0;
            Release();
            if (table != relation)
            {
                NativeMethods.table_close(table, NoLock);
            }

            NativeMethods.table_close(relation, NoLock);
        }
    }

    /// <summary>
    /// Copies the provider's rows in one COPY.
    /// </summary>
    private static ulong CopyAll(ParseState* pstate, RelationData* relation, List* attnamelist)
    {
        s_failedLine = 0;

        // The defaults of the columns the provider doesn't send name the sequences they draw from.
        SequenceRangeGuard.StartingCopy(relation, attnamelist);
        CopyFromStateData* cstate = null;
        ulong copied;
        try
        {
            cstate = NativeMethods.BeginCopyFrom(pstate, relation, null, null, false, DataSource, attnamelist, Worf.CopyFromOptions());
            s_cstate = cstate;
            copied = NativeMethods.CopyFrom(cstate);
        }
        finally
        {
            // A failure leaves it naming the row that failed. COPY's state goes with its subtransaction when it fails,
            // and EndCopyFrom frees it when it doesn't, so the conversions that follow write nothing through it.
            s_failedLine = cstate is null ? 0 : cstate->cur_lineno;
            s_cstate = null;
            SequenceRangeGuard.StartedExpressions();
        }

        NativeMethods.EndCopyFrom(cstate);

        // Text COPY can stop at an end-of-data line, and data after it would leave the connection mid-copy.
        byte extra;
        if (ReadRows(&extra, 1, 1) != 0)
        {
            throw new PgException(PgSqlStates.ProtocolViolation, "the copy sent data after its end-of-data marker");
        }

        return copied;
    }

    /// <summary>
    /// Reads the provider's rows up to one, which failed, and describes it as the exception log records it.
    /// </summary>
    /// <returns>The row, or null when the provider sent fewer rows.</returns>
    private static WorfFailedChange? FindRow(ulong line)
    {
        s_ended = false;
        ulong read = 0;
        while (true)
        {
            PgInterrupts.Check();
            PgReplicationReceiveStatus status = s_conn!.Receive(TimeSpan.FromSeconds(1), out ReadOnlySpan<byte> message);
            if (status == PgReplicationReceiveStatus.Ended)
            {
                s_ended = true;
                return null;
            }

            if (status == PgReplicationReceiveStatus.Message && ++read == line)
            {
                s_line = line;
                return Failed(message);
            }
        }
    }

    /// <summary>
    /// Copies the provider's rows in batches, each in its own COPY and subtransaction. A row that fails is recorded:
    /// skipped, or kept to disable the subscription as it fails the copy. Each batch takes a transaction ID, and each
    /// row that COPY fails one or two more, for the rows before it copied again and those after it; a row whose value
    /// fails to convert takes none.
    /// </summary>
    private static ulong CopyInBatches(ParseState* pstate, RelationData* relation, List* attnamelist, List<string> attnames)
    {
        s_ended = false;
        s_batchLine = 1;
        ulong copied = 0;
        PrepareHeldKeyChecks(relation, attnames);
        while (!s_ended)
        {
            s_batchRows.Clear();
            int used = 0;
            while (s_batchRows.Count < BatchRows && used < BatchBytes)
            {
                PgInterrupts.Check();
                PgReplicationReceiveStatus status = s_conn!.Receive(TimeSpan.FromSeconds(1), out ReadOnlySpan<byte> message);
                if (status == PgReplicationReceiveStatus.Ended)
                {
                    s_ended = true;
                    break;
                }

                if (status == PgReplicationReceiveStatus.Message)
                {
                    Reserve(ref s_batchData, used, message.Length);

                    message.CopyTo(s_batchData.AsSpan(used));
                    s_batchRows.Add((used, message.Length));
                    used += message.Length;
                }
            }

            ConvertBatch();
            LeaveOutHeldKeys();
            copied += CopyBatch(pstate, relation, attnamelist, 0, s_batchConverted.Count);

            // The batch's rows that failed are recorded in order, whether they failed to convert or COPY failed them, a
            // run at a time, as soon as a run is that large.
            s_batchFailed.Sort((x, y) => x.Line.CompareTo(y.Line));
            foreach ((ulong line, int row, PgException error) in s_batchFailed)
            {
                int start = s_toRecordBytes;
                int length = AppendRowJson(BatchRow(row), line);
                s_toRecord.Add(((long)Math.Min(line, long.MaxValue), start, length, error));
                if (s_toRecord.Count >= RecordRows || s_toRecordBytes >= RecordBytes)
                {
                    FlushFailures();
                }
            }

            s_batchFailed.Clear();
            if (s_ended)
            {
                FlushFailures();
            }

            s_batchLine += (ulong)s_batchRows.Count;
        }

        return copied;
    }

    /// <summary>
    /// Finds the target's immediate unique indexes and exclusion constraints whose columns the copy writes, which a
    /// batch's rows are checked against before its COPY under discard and transdiscard, as <see cref="HeldValues"/>
    /// checks them: COPY fails a row they refuse, which then costs the transaction IDs of the batch's subtransactions
    /// that fail and copy its rows again.
    /// </summary>
    private static void PrepareHeldKeyChecks(RelationData* relation, List<string> attnames)
    {
        s_heldConstraints = [];
        s_heldFields = [];
        if (s_behaviour is not (WorfExceptionBehaviour.Discard or WorfExceptionBehaviour.Transdiscard))
        {
            return;
        }

        uint reloid = relation->rd_id;
        s_heldConstraints = HeldValues.Find(reloid, attnames, 0);
        if (s_heldConstraints.Count == 0)
        {
            return;
        }

        // The batch's rows go to the checks as the columns the constraints read, of their types, named as the table's,
        // with each row's place in the batch.
        s_heldTable = (relation->rd_rel->relkind == (sbyte)'p' ? "" : "ONLY ") + Worf.QuoteQualifiedIdentifier(
            Worf.FromServer(NativeMethods.get_namespace_name(relation->rd_rel->relnamespace)), Worf.FromServer(NativeMethods.get_rel_name(reloid)));
        // A row that a NOT NULL column or a CHECK constraint refuses, as the condition each batch's COPY runs tests them,
        // isn't copied, so it holds no key for the batch's later rows: the candidates are only the rows that pass the
        // tests of the columns the copy writes.
        List<string> tests = [];
        HashSet<string> tested = [];
        if (!FiresBeforeRowInsert(relation))
        {
            foreach (WorfRow test in Worf.Read("""
                SELECT a.attname::pg_catalog.text, NULL::pg_catalog.text[] FROM pg_catalog.pg_attribute a
                WHERE a.attrelid = $1 AND a.attname = ANY ($2) AND a.attnum > 0 AND NOT a.attisdropped AND a.attnotnull AND a.attgenerated = ''
                UNION ALL
                SELECT pg_catalog.pg_get_expr(c.conbin, c.conrelid), ARRAY(SELECT a.attname::pg_catalog.text FROM pg_catalog.pg_attribute a
                    WHERE a.attrelid = c.conrelid AND a.attnum = ANY (c.conkey))
                FROM pg_catalog.pg_constraint c
                WHERE c.conrelid = $1 AND c.contype = 'c' AND (pg_catalog.to_jsonb(c) ->> 'conenforced') IS DISTINCT FROM 'false'
                    AND NOT (0 = ANY (c.conkey)) AND NOT EXISTS (SELECT FROM pg_catalog.pg_attribute a
                        WHERE a.attrelid = c.conrelid AND a.attnum = ANY (c.conkey) AND (a.attgenerated <> '' OR NOT (a.attname = ANY ($2))))
                """, 0, SpiParameter.Create(reloid), SpiParameter.Create(attnames.ToArray())))
            {
                if (test.Get<string[]?>(1) is string[] columns)
                {
                    tests.Add($"({test.Get<string>(0)}) IS NOT FALSE");
                    tested.UnionWith(columns);
                }
                else
                {
                    tests.Add($"{Worf.QuoteIdentifier(test.Get<string>(0))} IS NOT NULL");
                    _ = tested.Add(test.Get<string>(0));
                }
            }
        }

        string[] read = [.. s_heldConstraints.SelectMany(constraint => constraint.Reads).Concat(tested).Distinct()];
        WorfRows types = Worf.Read("""
            SELECT a.attname::pg_catalog.text, pg_catalog.format_type(a.atttypid, NULL) FROM pg_catalog.pg_attribute a
            WHERE a.attrelid = $1 AND a.attname = ANY ($2) AND NOT a.attisdropped
            """, 0, SpiParameter.Create(reloid), SpiParameter.Create(read));
        Dictionary<string, string> typeOf = types.ToDictionary(row => row.Get<string>(0), row => row.Get<string>(1));
        s_heldFields = [.. read.Select(column => attnames.IndexOf(column))];
        s_heldRow = HeldValues.FreeName(attnames, "worf_row");
        string rows = $"""
            SELECT {string.Join(", ", read.Select((column, j) => $"r.c{j}::{typeOf[column]} AS {Worf.QuoteIdentifier(column)}"))},
                r.n::pg_catalog.int8 AS {Worf.QuoteIdentifier(s_heldRow)}
            FROM ROWS FROM ({string.Join(", ", read.Select((_, j) => $"pg_catalog.unnest(${j + 1}::pg_catalog.text[])"))},
                pg_catalog.unnest(${read.Length + 1}::pg_catalog.int4[])) AS r ({string.Join(", ", read.Select((_, j) => $"c{j}"))}, n)
            """;
        s_heldCandidates = $"({rows})";
        s_heldTests = tests.Count == 0 ? null : string.Join(" AND ", tests);
    }

    /// <summary>
    /// Leaves out of a batch's COPY its rows that the constraints <see cref="PrepareHeldKeyChecks"/> found refuse, as
    /// rows the table holds or earlier rows of the batch that are copied hold their keys, and keeps them to record with
    /// the error COPY would raise, so that they cost no subtransaction. A row that a check can't read, as one whose
    /// text its column's type doesn't take, or that a row written since conflicts with, as one a concurrent transaction
    /// writes, is left for COPY to fail.
    /// </summary>
    private static void LeaveOutHeldKeys()
    {
        if (s_heldConstraints.Count == 0 || s_batchConverted.Count == 0)
        {
            return;
        }

        int rows = s_batchConverted.Count;
        List<(int Start, int Length)>[] texts = [.. s_heldFields.Select(_ => new List<(int Start, int Length)>(rows))];
        int used = 0;
        for (int row = 0; row < rows; row++)
        {
            (int start, int length, int _) = s_batchConverted[row];
            ReadOnlySpan<byte> text = s_batchText.AsSpan(start, length);
            if (text.Length > 0 && text[^1] == (byte)'\n')
            {
                text = text[..^1];
            }

            for (int k = 0; k < s_heldFields.Length; k++)
            {
                ReadOnlySpan<byte> raw = Field(text, s_heldFields[k]);
                if (raw.SequenceEqual("\\N"u8))
                {
                    texts[k].Add((0, -1));
                    continue;
                }

                int unescaped = Unescape(raw);
                Reserve(ref s_keyText, used, unescaped);
                new ReadOnlySpan<byte>(s_text, unescaped).CopyTo(s_keyText.AsSpan(used));
                texts[k].Add((used, unescaped));
                used += unescaped;
            }
        }

        SpiParameter[] parameters = [.. texts.Select(keys => Worf.TextArrayParameter(s_keyText, keys)), SpiParameter.Create(Enumerable.Range(0, rows).ToArray())];
        long[] untested = Untested(parameters, rows);
        string candidates = untested.Length == 0 ? s_heldCandidates
            : $"(SELECT * FROM {s_heldCandidates} AS c WHERE NOT (c.{Worf.QuoteIdentifier(s_heldRow)} OPERATOR(pg_catalog.=) ANY (${parameters.Length + 1}::pg_catalog.int8[])))";
        SortedDictionary<long, PgException> refused = [];
        _ = HeldValues.Refused(s_heldConstraints, s_heldTable, candidates, Worf.QuoteIdentifier(s_heldRow), "true", false, these =>
        {
            foreach ((long row, PgException error) in these)
            {
                refused[row] = error;
            }
        }, [.. parameters, SpiParameter.Create(untested)]);
        if (refused.Count == 0)
        {
            return;
        }

        foreach ((long row, PgException error) in refused)
        {
            int provider = s_batchConverted[(int)row].Row;
            s_batchFailed.Add((s_batchLine + (ulong)provider, provider, error));
        }

        int kept = 0;
        for (int row = 0; row < rows; row++)
        {
            if (!refused.ContainsKey(row))
            {
                s_batchConverted[kept++] = s_batchConverted[row];
            }
        }

        s_batchConverted.RemoveRange(kept, rows - kept);
    }

    /// <summary>
    /// Finds the batch's rows that a NOT NULL column or a CHECK constraint refuses, as the condition of the batch's COPY
    /// tests them, which COPY doesn't copy, so that they hold no key for the rows after them: all at once, or, when a
    /// CHECK expression fails on a row, as one that divides by zero does, in halves of the batch's rows, down to the
    /// rows whose test fails, which count among them, as COPY fails them too. The tests only read, so they take no
    /// transaction ID.
    /// </summary>
    private static long[] Untested(SpiParameter[] parameters, int rows)
    {
        if (s_heldTests is not string tests)
        {
            return [];
        }

        string row = Worf.QuoteIdentifier(s_heldRow);
        string inPart = $"""
            SELECT c.{row} FROM {s_heldCandidates} AS c
            WHERE CASE WHEN c.{row} OPERATOR(pg_catalog.>=) ${parameters.Length + 1} AND c.{row} OPERATOR(pg_catalog.<) ${parameters.Length + 2}
                THEN NOT ({tests}) ELSE false END
            """;
        List<long> refused = [];
        bool Test(long from, long to)
        {
            try
            {
                PgTransaction.RunInSubtransaction(() => refused.AddRange(Worf.Read(inPart, 0,
                    [.. parameters, SpiParameter.Create(from), SpiParameter.Create(to)]).Select(found => found.Get<long>(0))));
                return true;
            }
            catch (PgException)
            {
                // A CHECK expression failed on a row of the part, which is tested in halves, or counts among the rows
                // refused alone.
            }

            if (to - from == 1)
            {
                refused.Add(from);
                return false;
            }

            long middle = from + ((to - from) / 2);
            bool whole = Test(from, middle);
            _ = whole ? Halve(middle, to) : Test(middle, to);
            return false;
        }

        // A part whose first half passed holds the row that failed in its second half, which is tested in halves at once.
        bool Halve(long from, long to)
        {
            if (to - from == 1)
            {
                return Test(from, to);
            }

            long middle = from + ((to - from) / 2);
            bool whole = Test(from, middle);
            return whole ? Halve(middle, to) : Test(middle, to);
        }

        _ = Test(0, rows);
        return [.. refused];
    }

    /// <summary>
    /// A field of a row in COPY's text format, by its place.
    /// </summary>
    private static ReadOnlySpan<byte> Field(ReadOnlySpan<byte> row, int field)
    {
        for (int i = 0; i < field; i++)
        {
            int tab = row.IndexOf((byte)'\t');
            row = tab < 0 ? [] : row[(tab + 1)..];
        }

        int end = row.IndexOf((byte)'\t');
        return end < 0 ? row : row[..end];
    }

    /// <summary>
    /// Records the failed rows kept so far.
    /// </summary>
    private static void FlushFailures()
    {
        ExceptionLog.RecordCopied(s_change!, s_toRecord, s_toRecordJson);
        s_toRecord.Clear();
        s_toRecordBytes = 0;
    }

    /// <summary>
    /// Gives back the buffers a copy grew for its rows, as a memory context goes once a copy ends, so that a worker
    /// keeps none of a wide table's rows' size after it.
    /// </summary>
    private static void Release()
    {
        const int Batch = 64 * 1024;
        const int Row = 8192;
        s_batchData = s_batchData.Length > Batch ? new byte[Batch] : s_batchData;
        s_batchText = s_batchText.Length > Batch ? new byte[Batch] : s_batchText;
        s_toRecordJson = s_toRecordJson.Length > Batch ? new byte[Batch] : s_toRecordJson;
        s_keyText = s_keyText.Length > Batch ? new byte[Batch] : s_keyText;
        s_converted = s_converted.Length > Row ? new byte[Row] : s_converted;
        s_row = s_row.Length > Row ? new byte[Row] : s_row;
    }

    /// <summary>
    /// Makes room in a buffer for more bytes after those used, doubling it, as far as an array goes.
    /// </summary>
    private static void Reserve(ref byte[] buffer, int used, int more)
    {
        long needed = (long)used + more;
        if (needed > buffer.Length)
        {
            Array.Resize(ref buffer, (int)Math.Min(Math.Max(needed, (long)buffer.Length * 2), Array.MaxLength));
        }
    }

    /// <summary>
    /// Prepares what a copy in batches checks of each row besides COPY: each copied column's input, and the condition
    /// each batch's COPY runs, of <c>worf.copy_row</c>, which numbers the row, and <c>worf.copy_check</c> on each NOT
    /// NULL column and enforced CHECK constraint, as COPY would check them. The condition runs before COPY fires the
    /// table's BEFORE ROW triggers and computes its generated columns, so it leaves to COPY the constraints of a table
    /// that has such a trigger that fires under apply's replica role, which can change a row, and those that name a
    /// generated column.
    /// </summary>
    private static void PrepareChecks(RelationData* relation, List<string> attnames)
    {
        PrepareInputs(relation, attnames);
        uint copyRow = Worf.ReadScalar<uint>("SELECT 'worf.copy_row()'::pg_catalog.regprocedure::pg_catalog.oid");
        uint copyCheck = Worf.ReadScalar<uint>("SELECT 'worf.copy_check(integer, boolean)'::pg_catalog.regprocedure::pg_catalog.oid");
        s_checkErrors.Clear();
        List* where = NativeMethods.lappend(null, NativeMethods.makeFuncExpr(copyRow, BoolOid, null, 0, 0, CoercionForm.COERCE_EXPLICIT_CALL));
        if (!FiresBeforeRowInsert(relation))
        {
            foreach ((nint passes, string state, string message) in ConstraintTests(relation))
            {
                List* args = NativeMethods.lappend(NativeMethods.lappend(null,
                    NativeMethods.makeConst(Int4Oid, -1, 0, 4, (ulong)s_checkErrors.Count, false, true)), (void*)passes);
                where = NativeMethods.lappend(where, NativeMethods.makeFuncExpr(copyCheck, BoolOid, args, 0, 0, CoercionForm.COERCE_EXPLICIT_CALL));
                s_checkErrors.Add((state, message));
            }
        }

        s_checkWhere = where;
    }

    /// <summary>
    /// Looks up the input function of each copied column, which the copy checks each row's values with.
    /// </summary>
    private static void PrepareInputs(RelationData* relation, List<string> attnames)
    {
        TupleDescData* desc = relation->rd_att;
        s_checkInputs = (FmgrInfo*)NativeMethods.palloc0((ulong)(sizeof(FmgrInfo) * attnames.Count));
        s_checkIoparams = new uint[attnames.Count];
        s_checkTypmods = new int[attnames.Count];
        for (int i = 0; i < attnames.Count; i++)
        {
            int attnum = NativeMethods.attnameAttNum(relation, Worf.PStrDup(attnames[i]), false);
            if (attnum > 0)
            {
                FormData_pg_attribute* att = NativeMethods.TupleDescAttr(desc, attnum - 1);
                uint input;
                uint ioparam;
                NativeMethods.getTypeInputInfo(att->atttypid, &input, &ioparam);
                NativeMethods.fmgr_info(input, &s_checkInputs[i]);
                s_checkIoparams[i] = ioparam;
                s_checkTypmods[i] = att->atttypmod;
            }
        }
    }

    /// <summary>
    /// Checks whether a table, or one of its partitions, has a BEFORE ROW INSERT trigger that fires under apply's replica
    /// role, which can change a row before COPY checks it.
    /// </summary>
    private static bool FiresBeforeRowInsert(RelationData* relation) => Worf.ReadScalar<bool>("""
        SELECT EXISTS (SELECT FROM pg_catalog.pg_trigger g
            WHERE (g.tgrelid = $1 OR g.tgrelid IN (SELECT p.relid FROM pg_catalog.pg_partition_tree($1) p))
                AND g.tgenabled IN ('A', 'R') AND (g.tgtype OPERATOR(pg_catalog.&) $2) = $2)
        """, SpiParameter.Create(relation->rd_id), SpiParameter.Create(BeforeRowInsert));

    /// <summary>
    /// Builds the tests of a table's NOT NULL columns and enforced CHECK constraints, with the errors COPY would raise,
    /// but those on generated columns, which COPY computes after the condition runs.
    /// </summary>
    private static List<(nint Passes, string State, string Message)> ConstraintTests(RelationData* relation)
    {
        TupleDescData* desc = relation->rd_att;
        string relname = Worf.FromServer((sbyte*)&relation->rd_rel->relname);
        List<(nint Passes, string State, string Message)> tests = [];
        for (int i = 0; i < desc->natts; i++)
        {
            FormData_pg_attribute* att = NativeMethods.TupleDescAttr(desc, i);
            if (att->attisdropped || !att->attnotnull || att->attgenerated != 0)
            {
                continue;
            }

            NullTest* test = (NullTest*)NativeMethods.palloc0((ulong)sizeof(NullTest));
            test->xpr.type = NodeTag.T_NullTest;
            test->arg = (Expr*)NativeMethods.makeVar(1, (short)(i + 1), att->atttypid, att->atttypmod, att->attcollation, 0);
            test->nulltesttype = NullTestType.IS_NOT_NULL;
            test->location = -1;
            tests.Add(((nint)test, PgSqlStates.NotNullViolation,
                $"null value in column \"{Worf.FromServer((sbyte*)&att->attname)}\" of relation \"{relname}\" violates not-null constraint"));
        }

        TupleConstr* constr = desc->constr;
        for (int i = 0; constr is not null && i < constr->num_check; i++)
        {
#if !ANKUS_PG15 && !ANKUS_PG16 && !ANKUS_PG17
            if (!constr->check[i].ccenforced)
            {
                continue;
            }
#endif
            Node* expression = (Node*)NativeMethods.stringToNode(constr->check[i].ccbin);
            if (NamesGenerated(desc, expression))
            {
                continue;
            }

            BooleanTest* test = (BooleanTest*)NativeMethods.palloc0((ulong)sizeof(BooleanTest));
            test->xpr.type = NodeTag.T_BooleanTest;
            test->arg = (Expr*)expression;
            test->booltesttype = BoolTestType.IS_NOT_FALSE;
            test->location = -1;
            tests.Add(((nint)test, PgSqlStates.CheckViolation,
                $"new row for relation \"{relname}\" violates check constraint \"{Worf.FromServer(constr->check[i].ccname)}\""));
        }

        return tests;
    }

    /// <summary>
    /// Checks whether an expression on a table's row names one of its generated columns, or the whole row, which
    /// holds them.
    /// </summary>
    private static bool NamesGenerated(TupleDescData* desc, Node* expression)
    {
        Bitmapset* attnums = null;
        NativeMethods.pull_varattnos(expression, 1, &attnums);
        for (int member = NativeMethods.bms_next_member(attnums, -1); member >= 0; member = NativeMethods.bms_next_member(attnums, member))
        {
            int attnum = member + FirstLowInvalidHeapAttributeNumber;
            if (attnum == 0 || (attnum > 0 && NativeMethods.TupleDescAttr(desc, attnum - 1)->attgenerated != 0))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Numbers the row a batch's COPY is at as the provider's, so that its errors name it so, in the copy's condition.
    /// </summary>
    /// <returns>True, so that the condition goes on to its checks.</returns>
    [PgFunction(Sql = """
        CREATE FUNCTION worf.copy_row() RETURNS boolean VOLATILE LANGUAGE c AS '@MODULE_PATHNAME@', '@FUNCTION_NAME@';
        REVOKE ALL ON FUNCTION worf.copy_row() FROM public;
        """)]
    internal static bool CopyRowNumber()
    {
        if (s_cstate is not null && s_copyIndex < s_batchEnd)
        {
            s_copyRow = s_batchConverted[s_copyIndex].Row;
            s_line = s_batchLine + (ulong)s_copyRow;
            s_cstate->cur_lineno = s_line;
            s_copyIndex++;
        }

        return true;
    }

    /// <summary>
    /// Leaves out the row a batch's COPY is at when it fails one of the copy's checks, keeping it to record with the
    /// check's error, in the copy's condition.
    /// </summary>
    /// <param name="check">The check, by its place among the copy's.</param>
    /// <param name="passes">Whether the row passes it.</param>
    /// <returns>Whether COPY writes the row.</returns>
    [PgFunction(Sql = """
        CREATE FUNCTION worf.copy_check(check_number integer, passes boolean) RETURNS boolean VOLATILE LANGUAGE c AS '@MODULE_PATHNAME@', '@FUNCTION_NAME@';
        REVOKE ALL ON FUNCTION worf.copy_check(integer, boolean) FROM public;
        """)]
    internal static bool CopyCheckRow(int check, bool passes)
    {
        if (!passes && s_cstate is not null && check >= 0 && check < s_checkErrors.Count)
        {
            (string state, string message) = s_checkErrors[check];
            s_checkSkipped.Add((s_line, s_copyRow, new PgException(state, message)));
        }

        return passes;
    }

    private const uint BoolOid = 16;
    private const uint Int4Oid = 23;

    /// <summary>
    /// Converts a batch's rows as COPY reads them, as many at a time as convert in one subtransaction, which writes
    /// nothing and so takes no transaction ID. A row whose value fails to convert, from its data, is left out of the
    /// copy and kept to record, or, under <c>sub_disable</c>, fails it.
    /// </summary>
    private static void ConvertBatch()
    {
        s_batchConverted.Clear();
        int used = 0;
        int next = 0;
        string table = $"{s_change!.Relation!.Nspname}.{s_change.Relation.Relname}";
        bool converts = Array.Exists(s_conversions, conversion => conversion is not null);
        s_checking = s_checkInputs is not null;
        while (next < s_batchRows.Count)
        {
            try
            {
                PgTransaction.RunInSubtransaction(() =>
                {
                    for (; next < s_batchRows.Count; next++)
                    {
                        s_line = s_batchLine + (ulong)next;
                        if (converts)
                        {
                            using PgErrorContext context = PgErrorContext.Push(Worf.Shown($"converting row {s_line} of the copy of table {table}"));
                            WriteRow(BatchRow(next));
                        }
                        else
                        {
                            WriteRow(BatchRow(next));
                        }

                        Reserve(ref s_batchText, used, s_convertedLength);

                        s_converted.AsSpan(0, s_convertedLength).CopyTo(s_batchText.AsSpan(used));
                        s_batchConverted.Add((used, s_convertedLength, next));
                        used += s_convertedLength;
                    }
                }, PgSubtransactionMode.Atomic);
            }
            catch (PgException error) when (!Apply.IsTransient(error))
            {
                if (s_behaviour == WorfExceptionBehaviour.SubDisable)
                {
                    s_disabling = (Failed(BatchRow(next)), error);
                    throw;
                }

                s_batchFailed.Add((s_line, next, error));
                next++;
            }
        }

        s_checking = false;
    }

    /// <summary>
    /// Copies some of a batch's converted rows in one COPY and subtransaction. When a row fails, which COPY's errors
    /// name by the provider's row, as the copy's condition numbers it, the rows before it are copied again, it's kept to
    /// record, and the copy goes on from the row after it; a failure that names none of them has them copied again in
    /// halves, down to a row of its own.
    /// </summary>
    private static ulong CopyBatch(ParseState* pstate, RelationData* relation, List* attnamelist, int start, int count)
        => CopyRun(pstate, relation, attnamelist, start, count);

    /// <summary>
    /// Copies a run of a batch's converted rows in one COPY and subtransaction. When a row fails, which COPY's errors
    /// name, the rows before it are copied again, it's kept to record, and the copy goes on from the row after it; a
    /// failure that names none of them has them copied again in halves, down to a row of its own.
    /// </summary>
    private static ulong CopyRun(ParseState* pstate, RelationData* relation, List* attnamelist, int start, int count)
    {
        ulong copied = 0;
        int end = start + count;
        while (start < end)
        {
            try
            {
                copied += CopyRange(pstate, relation, attnamelist, start, end);
                break;
            }
            catch (PgException error) when (!Apply.IsTransient(error))
            {
                // The copy's condition numbered the row COPY was at as the provider's.
                int failed = -1;
                if (s_failedLine >= s_batchLine)
                {
                    int found = s_batchConverted.BinarySearch(start, end - start, (0, 0, (int)Math.Min(s_failedLine - s_batchLine, int.MaxValue)),
                        Comparer<(int Start, int Length, int Row)>.Create((x, y) => x.Row.CompareTo(y.Row)));
                    failed = found >= 0 ? found : -1;
                }

                if (failed < 0 && end - start > 1)
                {
                    int half = (end - start) / 2;
                    return copied + CopyRun(pstate, relation, attnamelist, start, half) +
                        CopyRun(pstate, relation, attnamelist, start + half, end - start - half);
                }

                failed = Math.Max(failed, start);
                int row = s_batchConverted[failed].Row;
                ulong line = s_batchLine + (ulong)row;
                s_line = line;
                if (s_behaviour == WorfExceptionBehaviour.SubDisable)
                {
                    s_disabling = (Failed(BatchRow(row)), error);
                    throw;
                }

                if (failed > start)
                {
                    copied += CopyRun(pstate, relation, attnamelist, start, failed - start);
                }

                s_batchFailed.Add((line, row, error));
                start = failed + 1;
            }
        }

        return copied;
    }

    /// <summary>
    /// Copies a batch's converted rows from one to before another in one COPY and subtransaction, and keeps the line
    /// that COPY was at, which a failure leaves naming the row that failed.
    /// </summary>
    private static ulong CopyRange(ParseState* pstate, RelationData* relation, List* attnamelist, int start, int end)
        => PgTransaction.RunInSubtransaction(() =>
        {
            s_batchNext = start;
            s_batchEnd = end;
            s_batchRead = 0;
            s_cstate = null;
            s_failedLine = 0;

            return Worf.InOwnContext(() =>
            {
                ulong rows;
                SequenceRangeGuard.StartingCopy(relation, attnamelist);
                CopyFromStateData* cstate = null;
                try
                {
                    cstate = NativeMethods.BeginCopyFrom(pstate, relation, (Node*)s_checkWhere, null, false, BatchSource,
                        attnamelist, Worf.CopyFromOptions());
                    s_cstate = cstate;
                    s_copyIndex = start;
                    s_checkSkipped.Clear();
                    rows = NativeMethods.CopyFrom(cstate);
                }
                finally
                {
                    // COPY's state goes with the context when it fails, and EndCopyFrom frees it when it doesn't, so
                    // the line it's at is read here, and nothing writes through it after.
                    s_failedLine = cstate is null ? 0 : cstate->cur_lineno;
                    s_cstate = null;
                    SequenceRangeGuard.StartedExpressions();
                }

                NativeMethods.EndCopyFrom(cstate);
                s_batchFailed.AddRange(s_checkSkipped);
                s_checkSkipped.Clear();
                return rows;
            });
        }, PgSubtransactionMode.Atomic);

    /// <summary>
    /// A row of the batch.
    /// </summary>
    private static ReadOnlySpan<byte> BatchRow(int index) => s_batchData.AsSpan(s_batchRows[index].Start, s_batchRows[index].Length);

    /// <summary>
    /// COPY's data source for a copy of a batch: its converted rows, one after another.
    /// </summary>
    private static int ReadBatch(void* outbuf, int minread, int maxread)
    {
        _ = minread;
        Span<byte> output = new(outbuf, maxread);
        int written = 0;
        while (written < maxread && s_batchNext < s_batchEnd)
        {
            (int rowStart, int length, int row) = s_batchConverted[s_batchNext];
            s_line = s_batchLine + (ulong)row;
            int len = Math.Min(length - s_batchRead, maxread - written);
            s_batchText.AsSpan(rowStart + s_batchRead, len).CopyTo(output[written..]);
            s_batchRead += len;
            written += len;
            if (s_batchRead == length)
            {
                s_batchNext++;
                s_batchRead = 0;
            }
        }

        return written;
    }

    /// <summary>
    /// Describes a row of the copy that failed, as the exception log records it.
    /// </summary>
    private static WorfFailedChange Failed(ReadOnlySpan<byte> message)
    {
        int start = s_toRecordBytes;
        int length = AppendRowJson(message, s_line);
        string? json = length < 0 ? null : Worf.FromServer(s_toRecordJson.AsSpan(start, length));
        s_toRecordBytes = start;
        return new()
        {
            Subscription = s_change!.Subscription,
            WriterNodeId = s_change.WriterNodeId,
            CommitTime = s_change.CommitTime,
            CommitLsn = s_change.CommitLsn,
            ActionCounter = (long)Math.Min(s_line, long.MaxValue),
            Operation = Operation,
            Relation = s_change.Relation,
            NewTuple = json,
        };
    }

    /// <summary>
    /// Keeps a merge of a table's copy, or the copy, that failed as a whole under <c>sub_disable</c>, to disable the
    /// subscription and record it once the copy rolled back.
    /// </summary>
    /// <param name="rel">The table.</param>
    /// <param name="commitLsn">The position the copy is consistent with.</param>
    /// <param name="error">The failure.</param>
    /// <param name="operation">What failed: the merge, or the copy, which a deferrable constraint fails as a whole.</param>
    internal static void DisableAfterMerge(WorfRelation rel, ulong commitLsn, PgException error, string operation = "MERGE")
    {
        if (Apply.ExceptionBehaviour != WorfExceptionBehaviour.SubDisable)
        {
            return;
        }

        WorfSubscription sub = Apply.MySubscription!;
        s_disabling = (new WorfFailedChange
        {
            Subscription = sub,
            WriterNodeId = sub.Origin.Id,
            CommitTime = NativeMethods.GetCurrentTransactionStartTimestamp(),
            CommitLsn = commitLsn,
            Operation = operation,
            Relation = rel,
        }, error);
    }

    /// <summary>
    /// Disables the subscription after a row of its copy, or its merge, failed under <c>sub_disable</c>, once the copy
    /// rolled back, and records the row, as apply does with a failed remote transaction.
    /// </summary>
    internal static void DisableAfterFailure()
    {
        if (s_disabling is not (WorfFailedChange change, PgException error))
        {
            return;
        }

        s_disabling = null;
        PgBackgroundWorker.RunTransaction(() =>
        {
            ExceptionLog.Record(change, WorfExceptionBehaviour.SubDisable, error);
            WorfSubscription sub = WorfNode.GetSubscription(change.Subscription.Id);
            sub.Enabled = false;
            WorfNode.AlterSubscription(sub);
        });
        WorfLog.Log(change.Operation == "MERGE"
            ? $"disabling subscription {change.Subscription.Name} after the merge of table {change.Relation!.Nspname}.{change.Relation.Relname}'s copy failed"
            : $"disabling subscription {change.Subscription.Name} after a row of table {change.Relation!.Nspname}.{change.Relation.Relname} failed in its copy");
    }

    /// <summary>
    /// COPY's data source: passes it the provider's rows that have arrived, converted, whole unless one is longer
    /// than COPY reads at once. A row that fails fails the copy, which, when worf.exception_behaviour skips or records
    /// rows, runs in a subtransaction that the copy in batches takes over from.
    /// </summary>
    private static int ReadRows(void* outbuf, int minread, int maxread)
    {
        _ = minread;
        Span<byte> output = new(outbuf, maxread);
        int written = 0;
        while (true)
        {
            // A row that didn't fit after others, or the rest of one longer than COPY reads at once.
            if (s_rowStart < s_rowEnd)
            {
                int len = s_rowEnd - s_rowStart;
                if (len > maxread - written)
                {
                    if (written > 0)
                    {
                        return written;
                    }

                    len = maxread;
                }

                s_row.AsSpan(s_rowStart, len).CopyTo(output[written..]);
                s_rowStart += len;
                written += len;
                if (s_rowStart < s_rowEnd)
                {
                    return written;
                }

                continue;
            }

            if (s_ended)
            {
                return written;
            }

            PgReplicationReceiveStatus status = s_conn!.Receive(written == 0 ? TimeSpan.FromSeconds(1) : TimeSpan.Zero,
                out ReadOnlySpan<byte> message);
            if (status == PgReplicationReceiveStatus.Ended)
            {
                s_ended = true;
                return written;
            }

            if (status != PgReplicationReceiveStatus.Message)
            {
                if (written > 0)
                {
                    return written;
                }

                PgInterrupts.Check();
                continue;
            }

            // Each message is a row, which ends with its newline.
            s_line++;
            WriteRow(message);
            ReadOnlySpan<byte> row = s_converted.AsSpan(0, s_convertedLength);
            if (row.Length <= maxread - written)
            {
                row.CopyTo(output[written..]);
                written += row.Length;
                continue;
            }

            if (s_row.Length < row.Length)
            {
                s_row = new byte[Math.Max(row.Length, s_row.Length * 2)];
            }

            row.CopyTo(s_row);
            s_rowStart = 0;
            s_rowEnd = row.Length;
        }
    }

    /// <summary>
    /// Writes a row as COPY reads it, with its converted values converted and written as their type's output writes
    /// them. While a value converts, COPY's errors name its row, column and text, which a failure leaves them naming.
    /// </summary>
    private static void WriteRow(ReadOnlySpan<byte> message)
    {
        s_convertedLength = 0;
        ulong lineno = s_cstate is null ? 0 : s_cstate->cur_lineno;
        MemoryContextData* oldcontext = Worf.MemoryContextSwitchTo(s_context);
        try
        {
            NativeMethods.MemoryContextReset(s_context);
            bool newline = message.Length > 0 && message[^1] == (byte)'\n';
            ReadOnlySpan<byte> row = newline ? message[..^1] : message;
            int field = 0;
            int start = 0;
            for (int i = 0; i <= row.Length; i++)
            {
                if (i < row.Length && row[i] != (byte)'\t')
                {
                    continue;
                }

                ReadOnlySpan<byte> raw = row[start..i];
                if (field < s_conversions.Length && s_conversions[field] is { } conversion && !raw.SequenceEqual("\\N"u8))
                {
                    _ = Unescape(raw);
                    if (s_cstate is not null)
                    {
                        s_cstate->cur_lineno = s_line;
                        s_cstate->cur_attname = s_names[field];
                        s_cstate->cur_attval = (sbyte*)s_text;
                    }

                    ulong value = conversion.ConvertText((sbyte*)s_text, out bool isnull);
                    if (isnull)
                    {
                        Append("\\N"u8);
                    }
                    else
                    {
                        sbyte* output = NativeMethods.OutputFunctionCall(&s_outputs[field], value);
                        AppendEscaped(new ReadOnlySpan<byte>(output, Worf.StrLen(output)));
                    }

                    ForgetValue(lineno);
                }
                else
                {
                    // A value COPY would read itself is read here first, which fails it without a write.
                    if (s_checking && field < s_checkIoparams.Length && s_checkIoparams[field] != 0 && !raw.SequenceEqual("\\N"u8))
                    {
                        _ = Unescape(raw);
                        _ = NativeMethods.InputFunctionCall(&s_checkInputs[field], (sbyte*)s_text, s_checkIoparams[field], s_checkTypmods[field]);
                    }

                    Append(raw);
                }

                if (i < row.Length)
                {
                    Append("\t"u8);
                }

                field++;
                start = i + 1;
            }

            if (newline)
            {
                Append("\n"u8);
            }
        }
        finally
        {
            _ = Worf.MemoryContextSwitchTo(oldcontext);
        }
    }

    /// <summary>
    /// Stops COPY's errors naming the value that converted, and gives them the line COPY is reading back.
    /// </summary>
    private static void ForgetValue(ulong lineno)
    {
        if (s_cstate is null)
        {
            return;
        }

        s_cstate->cur_lineno = lineno;
        s_cstate->cur_attname = null;
        s_cstate->cur_attval = null;
    }

    /// <summary>
    /// Reads a field as COPY's text format writes it into the value's text, with its terminating zero.
    /// </summary>
    /// <returns>Its length.</returns>
    private static int Unescape(ReadOnlySpan<byte> raw)
    {
        if (s_textSize <= raw.Length)
        {
            s_textSize = Math.Max(raw.Length + 1, s_textSize * 2);
            s_text = (byte*)NativeMethods.repalloc(s_text, (ulong)s_textSize);
        }

        int n = 0;
        for (int i = 0; i < raw.Length; i++)
        {
            byte c = raw[i];
            if (c != (byte)'\\' || i + 1 == raw.Length)
            {
                s_text[n++] = c;
                continue;
            }

            c = raw[++i];
            switch (c)
            {
                case (byte)'b': s_text[n++] = 8; break;
                case (byte)'f': s_text[n++] = 12; break;
                case (byte)'n': s_text[n++] = 10; break;
                case (byte)'r': s_text[n++] = 13; break;
                case (byte)'t': s_text[n++] = 9; break;
                case (byte)'v': s_text[n++] = 11; break;
                case >= (byte)'0' and <= (byte)'7':
                {
                    int value = c - '0';
                    for (int digits = 1; digits < 3 && i + 1 < raw.Length && raw[i + 1] is >= (byte)'0' and <= (byte)'7'; digits++)
                    {
                        value = (value << 3) + (raw[++i] - '0');
                    }

                    s_text[n++] = (byte)value;
                    break;
                }

                case (byte)'x' when i + 1 < raw.Length && char.IsAsciiHexDigit((char)raw[i + 1]):
                {
                    int value = HexValue(raw[++i]);
                    if (i + 1 < raw.Length && char.IsAsciiHexDigit((char)raw[i + 1]))
                    {
                        value = (value << 4) + HexValue(raw[++i]);
                    }

                    s_text[n++] = (byte)value;
                    break;
                }

                default: s_text[n++] = c; break;
            }
        }

        s_text[n] = 0;
        return n;
    }

    private static int HexValue(byte digit) => digit <= (byte)'9' ? digit - '0' : (digit | 0x20) - 'a' + 10;

    /// <summary>
    /// Adds bytes to the converted row.
    /// </summary>
    private static void Append(ReadOnlySpan<byte> bytes)
    {
        if (s_converted.Length < s_convertedLength + bytes.Length)
        {
            Array.Resize(ref s_converted, Math.Max(s_convertedLength + bytes.Length, s_converted.Length * 2));
        }

        bytes.CopyTo(s_converted.AsSpan(s_convertedLength));
        s_convertedLength += bytes.Length;
    }

    /// <summary>
    /// Adds a value to the converted row as COPY's text format writes it, with its backslashes and control characters
    /// escaped.
    /// </summary>
    private static void AppendEscaped(ReadOnlySpan<byte> value)
    {
        int start = 0;
        for (int i = 0; i < value.Length; i++)
        {
            byte escape = value[i] switch
            {
                (byte)'\\' => (byte)'\\',
                8 => (byte)'b',
                9 => (byte)'t',
                10 => (byte)'n',
                11 => (byte)'v',
                12 => (byte)'f',
                13 => (byte)'r',
                _ => 0,
            };
            if (escape != 0)
            {
                Append(value[start..i]);
                Append([(byte)'\\', escape]);
                start = i + 1;
            }
        }

        Append(value[start..]);
    }

    /// <summary>
    /// Writes a row as the exception log records a row, a JSON object of the columns' text, after the rows to record.
    /// </summary>
    /// <param name="message">The row, as the provider sent it.</param>
    /// <param name="line">The row's number, which a warning names.</param>
    /// <returns>The JSON's length, or -1 for a row too large to record its data.</returns>
    private static int AppendRowJson(ReadOnlySpan<byte> message, ulong line)
    {
        // The text goes into the JSON as it is, rather than escaped as \u, which jsonb takes only for ASCII outside a
        // UTF-8 database, with a SQL_ASCII database's bytes that aren't UTF-8. The text of every server encoding is
        // escaped byte by byte, as none uses bytes below 0x80 within its characters.
        ReadOnlySpan<byte> row = message.Length > 0 && message[^1] == (byte)'\n' ? message[..^1] : message;
        s_rowJsonStart = s_toRecordBytes;
        s_rowTooLarge = false;
        AppendJson("{"u8);
        int field = 0;
        int start = 0;
        for (int i = 0; i <= row.Length && field < s_columnNames.Length; i++)
        {
            if (i < row.Length && row[i] != (byte)'\t')
            {
                continue;
            }

            AppendJson(field == 0 ? ""u8 : ", "u8);
            AppendJson(s_columnNames[field]);
            ReadOnlySpan<byte> raw = row[start..i];
            if (raw.SequenceEqual("\\N"u8))
            {
                AppendJson("null"u8);
            }
            else if (raw.Length - (3L * raw.Count((byte)'\\')) > ExceptionLog.MaxJsonBytes)
            {
                // Text that unescaped would still be too large for jsonb, as an escape takes four bytes at most, isn't
                // unescaped to find that out.
                s_rowTooLarge = true;
            }
            else
            {
                // The text is read once it's unescaped, which may move it.
                int length = Unescape(raw);
                AppendJsonString(new ReadOnlySpan<byte>(s_text, length));
            }

            field++;
            start = i + 1;
        }

        AppendJson("}"u8);
        if (s_rowTooLarge)
        {
            s_toRecordBytes = s_rowJsonStart;
            WorfLog.Warning($"row {line} of the copy of table {s_change!.Relation!.Nspname}.{s_change.Relation.Relname} is too large for worf.exception_log to record its data");
            return -1;
        }

        return s_toRecordBytes - s_rowJsonStart;
    }

    /// <summary>
    /// Writes text as a JSON string after the rows to record, with its quotes, backslashes and control characters
    /// escaped, and its other bytes as they are, as <c>to_jsonb</c> writes a SQL_ASCII database's that aren't UTF-8.
    /// </summary>
    private static void AppendJsonString(ReadOnlySpan<byte> value)
    {
        AppendJson("\""u8);
        while (value.IndexOfAny(s_jsonEscapes) is int escape and >= 0)
        {
            AppendJson(value[..escape]);
            byte c = value[escape];
            switch (c)
            {
                case (byte)'\b':
                    AppendJson("\\b"u8);
                    break;
                case (byte)'\f':
                    AppendJson("\\f"u8);
                    break;
                case (byte)'\n':
                    AppendJson("\\n"u8);
                    break;
                case (byte)'\r':
                    AppendJson("\\r"u8);
                    break;
                case (byte)'\t':
                    AppendJson("\\t"u8);
                    break;
                case (byte)'"' or (byte)'\\':
                    AppendJson([(byte)'\\', c]);
                    break;
                default:
                    AppendJson([(byte)'\\', (byte)'u', (byte)'0', (byte)'0', "0123456789abcdef"u8[c >> 4], "0123456789abcdef"u8[c & 0xf]]);
                    break;
            }

            value = value[(escape + 1)..];
        }

        AppendJson(value);
        AppendJson("\""u8);
    }

    /// <summary>
    /// Adds bytes to the rows to record, unless the row being written is already too large to record.
    /// </summary>
    private static void AppendJson(ReadOnlySpan<byte> bytes)
    {
        if (s_rowTooLarge || s_toRecordBytes - s_rowJsonStart + (long)bytes.Length > ExceptionLog.MaxJsonBytes)
        {
            s_rowTooLarge = true;
            return;
        }

        Reserve(ref s_toRecordJson, s_toRecordBytes, bytes.Length);
        bytes.CopyTo(s_toRecordJson.AsSpan(s_toRecordBytes));
        s_toRecordBytes += bytes.Length;
    }

    private const int AccessShareLock = 1;
    private const int RowExclusiveLock = 3;
    private const int NoLock = 0;

    // TRIGGER_TYPE_ROW, TRIGGER_TYPE_BEFORE and TRIGGER_TYPE_INSERT from catalog/pg_trigger.h, and
    // FirstLowInvalidHeapAttributeNumber from access/sysattr.h, by which pull_varattnos offsets its attribute numbers.
    private const short BeforeRowInsert = (1 << 0) | (1 << 1) | (1 << 2);
    private const int FirstLowInvalidHeapAttributeNumber = -7;
}
