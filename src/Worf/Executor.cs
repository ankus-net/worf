using System.Globalization;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using Ankus.Postgres;

[assembly: PgSql("dropped-columns", """
    CREATE TABLE worf.dropped_column (
        relid oid NOT NULL,
        attname name NOT NULL,
        attnum smallint NOT NULL,
        PRIMARY KEY (relid, attname)
    );

    COMMENT ON TABLE worf.dropped_column IS
        'Columns dropped from local tables, which apply ignores in rows from nodes that still have them';
    """)]

namespace Worf;

/// <summary>
/// worf executor related functions.
/// </summary>
internal static unsafe partial class Executor
{
    // PERFORM_DELETION_INTERNAL and PERFORM_DELETION_CONCURRENTLY from catalog/dependency.h.
    private const int PerformDeletionInternal = 0x0001;

    // EXEC_FLAG_EXPLAIN_ONLY, and nextval's OID, F_NEXTVAL.
    private const int ExecFlagExplainOnly = 0x0001;
    private const uint NextvalOid = 1574;
    private const int PerformDeletionConcurrently = 0x0002;

    // SESSION_REPLICATION_ROLE_REPLICA from commands/trigger.h.
    private const int SessionReplicationRoleReplica = 1;

    // The SQLSTATE of the error that rolls back a subtransaction worf's drop took or waited for a lock in, which is worf's
    // own and never leaves the drop.
    private const string LockWaited = "WRF02";

    // RVR_MISSING_OK from catalog/namespace.h.
    private const uint RangeVarMissingOk = 1;

    // ACL_TRUNCATE from nodes/parsenodes.h, whose AclMode is 32 bits wide before PostgreSQL 16.
#if ANKUS_PG15
    private const uint AclTruncate = 1 << 4;
#else
    private const ulong AclTruncate = 1 << 4;
#endif

    private static DropBehavior s_lastDropBehavior = DropBehavior.DROP_RESTRICT;
    private static bool s_droppingWorfObj;
    private static object_access_hook_type s_nextObjectAccessHook;

    private static ProcessUtility_hook_type s_nextProcessUtilityHook;
    private static bool s_singleUserStartNoted;
    private static ExecutorStart_hook_type s_nextExecutorStartHook;
    private static ExecutorRun_hook_type s_nextExecutorRunHook;
    private static ExecutorEnd_hook_type s_nextExecutorFinishHook;
    private static ExecutorEnd_hook_type s_nextExecutorEndHook;
    private static amvalidate_function s_nextNeedsFmgrHook;
    private static fmgr_hook_type s_nextFmgrHook;

    // worf's own hooks, read once as they're installed: each read of a callback property builds the callback again,
    // and the run, finish and end hooks leave their chains and come back as statements the guard follows alternate with
    // those it leaves alone.
    private static object_access_hook_type s_objectAccessCall;
    private static ExecutorStart_hook_type s_executorStartCall;
    private static ExecutorRun_hook_type s_executorRunCall;
    private static ExecutorEnd_hook_type s_executorFinishCall;
    private static ExecutorEnd_hook_type s_executorEndCall;
    private static amvalidate_function s_needsFmgrHookCall;
    private static bool s_installed;

#if ANKUS_PG15 || ANKUS_PG16 || ANKUS_PG17
    // EXTENSIONOID, the id of the catalog cache of extensions, which only PostgreSQL 19's bindings name.
    private const int ExtensionCacheId = 83;
#elif ANKUS_PG18
    private const int ExtensionCacheId = 28;
#endif

    // Whether this backend's database has no worf, so that worf's executor, object access and fmgr hooks stand aside,
    // whether it has looked since the hooks last took part, the hooks it took out of PostgreSQL's chains, one bit each,
    // whether it watches the catalog of extensions, and how deep it is in a CREATE or ALTER EXTENSION, which keeps them.
    private static bool s_standingAside;
    private static bool s_databaseChecked;
    private static int s_hooksOut;
    private static bool s_watchingExtensions;
    private static int s_changingExtension;

    /// <summary>
    /// Gets the tables truncated by the current statement.
    /// </summary>
    internal static List<uint> TruncatedTables { get; } = [];

    [PgNativeCallback(nameof(WorfProcessUtility))]
    private static partial ProcessUtility_hook_type ProcessUtilityCallback { get; }

    [PgNativeCallback(nameof(WorfObjectAccess))]
    private static partial object_access_hook_type ObjectAccessCallback { get; }

    [PgNativeCallback(nameof(WorfExecutorStart))]
    private static partial ExecutorStart_hook_type ExecutorStartCallback { get; }

    [PgNativeCallback(nameof(WorfExecutorRun))]
    private static partial ExecutorRun_hook_type ExecutorRunCallback { get; }

    [PgNativeCallback(nameof(WorfExecutorFinish))]
    private static partial ExecutorEnd_hook_type ExecutorFinishCallback { get; }

    [PgNativeCallback(nameof(WorfExecutorEnd))]
    private static partial ExecutorEnd_hook_type ExecutorEndCallback { get; }

    [PgNativeCallback(nameof(CheckTruncatePrivilege))]
    private static partial RangeVarGetRelidCallback TruncatePrivilegeCallback { get; }

    [PgNativeCallback(nameof(WorfNeedsFmgrHook))]
    private static partial amvalidate_function NeedsFmgrHookCallback { get; }

    [PgNativeCallback(nameof(WorfFmgrHook))]
    private static partial fmgr_hook_type FmgrHookCallback { get; }

    [PgNativeCallback(nameof(ExtensionsChanged))]
    private static partial SyscacheCallbackFunction ExtensionsCallback { get; }

    /// <summary>
    /// Creates the executor state for one relation, as a query that reads or writes it would.
    /// </summary>
    /// <param name="rel">The relation.</param>
    /// <param name="forwrite">Whether the query writes the relation.</param>
    /// <returns>The executor state.</returns>
    internal static EState* CreateEstateForRelation(RelationData* rel, bool forwrite)
    {
        // Dummy range table entry needed by executor.
        RangeTblEntry* rte = (RangeTblEntry*)NativeMethods.palloc0((ulong)sizeof(RangeTblEntry));
        rte->type = NodeTag.T_RangeTblEntry;
        rte->rtekind = RTEKind.RTE_RELATION;
        rte->relid = rel->rd_id;
        rte->relkind = rel->rd_rel->relkind;

        // Initialize executor state.
        EState* estate = NativeMethods.CreateExecutorState();

        List* rangeTable = NativeMethods.lappend(null, rte);
#if ANKUS_PG15
        NativeMethods.ExecInitRangeTable(estate, rangeTable);
#else
        List* perminfos = null;
        _ = NativeMethods.addRTEPermissionInfo(&perminfos, rte);
#if ANKUS_PG16 || ANKUS_PG17
        NativeMethods.ExecInitRangeTable(estate, rangeTable, perminfos);
#else
        NativeMethods.ExecInitRangeTable(estate, rangeTable, perminfos, NativeMethods.bms_make_singleton(1));
#endif
#endif

        estate->es_output_cid = NativeMethods.GetCurrentCommandId(forwrite);

        return estate;
    }

    /// <summary>
    /// Prepares the per-tuple expression context of an executor state for tuples of a descriptor.
    /// </summary>
    /// <param name="estate">The executor state.</param>
    /// <param name="tupdesc">The tuples' descriptor.</param>
    /// <returns>The expression context.</returns>
    internal static ExprContext* PreparePerTupleEcontext(EState* estate, TupleDescData* tupdesc)
    {
        ExprContext* econtext = estate->es_per_tuple_exprcontext is not null
            ? estate->es_per_tuple_exprcontext
            : NativeMethods.MakePerTupleExprContext(estate);

        MemoryContextData* oldContext = NativeGlobals.CurrentMemoryContext;
        NativeGlobals.CurrentMemoryContext = estate->es_query_cxt;
        econtext->ecxt_scantuple = NativeMethods.ExecInitExtraTupleSlot(estate, null, NativeGlobals.DangerousAddressOf_TTSOpsHeapTuple());
        NativeGlobals.CurrentMemoryContext = oldContext;

        NativeMethods.ExecSetSlotDescriptor(econtext->ecxt_scantuple, tupdesc);

        return econtext;
    }

    /// <summary>
    /// Compiles a row filter for evaluation.
    /// </summary>
    /// <param name="rowFilter">The row filter.</param>
    /// <returns>The expression state.</returns>
    internal static ExprState* PrepareRowFilter(Node* rowFilter)
    {
        uint exprtype = NativeMethods.exprType(rowFilter);
        Node* expr = NativeMethods.coerce_to_target_type(null,   // no UNKNOWN params here
            rowFilter, exprtype, 16 /* BOOLOID */, -1, CoercionContext.COERCION_ASSIGNMENT,
            CoercionForm.COERCE_IMPLICIT_CAST, -1);

        // This should never happen but just to be sure.
        if (expr is null)
        {
            throw new PgException(PgSqlStates.DatatypeMismatch, "cannot cast the row_filter to boolean",
                hint: "You will need to rewrite the row_filter.");
        }

        expr = (Node*)NativeMethods.expression_planner((Expr*)expr);

        return NativeMethods.ExecInitExpr((Expr*)expr, null);
    }

    /// <summary>
    /// Evaluates an expression, as <c>ExecEvalExpr</c> does.
    /// </summary>
    /// <param name="state">The expression state.</param>
    /// <param name="econtext">The expression context.</param>
    /// <param name="isNull">Whether the result is null.</param>
    /// <returns>The result.</returns>
    internal static ulong ExecEvalExpr(ExprState* state, ExprContext* econtext, out bool isNull)
    {
        bool isnull;
        ulong result = state->evalfunc.Invoke(state, econtext, &isnull);
        isNull = isnull;
        return result;
    }

    /// <summary>
    /// Installs the executor hooks.
    /// </summary>
    internal static void ExecutorInit()
    {
        if (s_installed)
        {
            return;
        }

        s_nextProcessUtilityHook = NativeGlobals.ProcessUtility_hook;
        NativeGlobals.ProcessUtility_hook = ProcessUtilityCallback;

        s_objectAccessCall = ObjectAccessCallback;
        s_executorStartCall = ExecutorStartCallback;
        s_executorRunCall = ExecutorRunCallback;
        s_executorFinishCall = ExecutorFinishCallback;
        s_executorEndCall = ExecutorEndCallback;
        s_needsFmgrHookCall = NeedsFmgrHookCallback;

        // Object access hook
        s_nextObjectAccessHook = NativeGlobals.object_access_hook;
        NativeGlobals.object_access_hook = s_objectAccessCall;

        // Executor start hook, which holds back writes to tables another node changes.
        s_nextExecutorStartHook = NativeGlobals.ExecutorStart_hook;
        NativeGlobals.ExecutorStart_hook = s_executorStartCall;

        // Executor run and finish hooks, which tell the sequence range guard a statement routing rows to partitions runs.
        s_nextExecutorRunHook = NativeGlobals.ExecutorRun_hook;
        NativeGlobals.ExecutorRun_hook = s_executorRunCall;
        s_nextExecutorFinishHook = NativeGlobals.ExecutorFinish_hook;
        NativeGlobals.ExecutorFinish_hook = s_executorFinishCall;

        // Executor end hook, which tells the sequence range guard a statement has ended.
        s_nextExecutorEndHook = NativeGlobals.ExecutorEnd_hook;
        NativeGlobals.ExecutorEnd_hook = s_executorEndCall;

        // The fmgr hook check, which PostgreSQL makes before it runs or inlines a function that isn't built in, notes
        // the functions DDL being replicated uses.
        s_nextNeedsFmgrHook = NativeGlobals.needs_fmgr_hook;
        NativeGlobals.needs_fmgr_hook = s_needsFmgrHookCall;

        // The fmgr hook, which runs as the functions the check asked for it for start, as the trigger functions whose
        // C code the sequence range guard can't see draw.
        // Where no other library has the hook, and under a postmaster, worf's runs within PostgreSQL's own call, so
        // that a call of nextval that goes through it draws without a call into worf's managed side.
        s_nextFmgrHook = NativeGlobals.fmgr_hook;
        CountsDraws = s_nextFmgrHook.IsNull && NativeGlobals.IsPostmasterEnvironment;
        s_hookedTriggerAddress = (nint)HookedTriggerCallback.DangerousGetAddress();
        NativeGlobals.fmgr_hook = CountsDraws
            ? new fmgr_hook_type((delegate* unmanaged[Cdecl]<FmgrHookEventType, FmgrInfo*, ulong*, void>)&WorfDrawHook)
            : FmgrHookCallback;

        // Where PostgreSQL keeps the object access hook and the fmgr hook check, and worf's own, which the hooks that
        // leave their chains between statements write through, read now: Ankus checks a callback's binding as it's
        // first read, which it refuses outside a call from PostgreSQL through Ankus, as in the callback that forgets a
        // kept statement as its memory goes, which takes the check out, and which a cancelled statement's cleanup may
        // be the first to run.
        nint program = NativeLibrary.GetMainProgramHandle();
        s_objectAccessHook = NativeLibrary.TryGetExport(program, "object_access_hook", out nint access) ? (nint*)access : null;
        s_objectAccessAddress = (nint)s_objectAccessCall.DangerousGetAddress();
        s_objectAccessHookRead = true;
        s_fmgrCheckHook = NativeLibrary.TryGetExport(program, "needs_fmgr_hook", out nint check) ? (nint*)check : null;
        s_fmgrCheckAddress = (nint)s_needsFmgrHookCall.DangerousGetAddress();
        s_fmgrCheckHookRead = true;
        s_installed = true;
    }

    // The hooks a backend takes out of PostgreSQL's chains where its database has no worf, one bit each.
    private const int StartOut = 1;
    private const int RunOut = 2;
    private const int FinishOut = 4;
    private const int EndOut = 8;
    private const int AccessOut = 16;
    private const int NeedsFmgrOut = 32;

    /// <summary>
    /// Has worf's executor, object access and fmgr hooks stand aside in a backend whose database has no worf, as its first
    /// statement starts, so that its statements cost what they cost on a server that doesn't load worf: each hook that
    /// leads its chain leaves it, and one that another library put after it, which calls worf's, passes the call on at
    /// once. Each worf hook into PostgreSQL's executor called back through Ankus, which readies each call for an
    /// error, and a short statement cost 1.3 to 1.6 times as much, a PL/pgSQL loop's 2.45 to 2.65 times. The fmgr hook
    /// stays, which PostgreSQL calls only for the functions the check, now out, asked for it for, and so does the hook
    /// for utility statements, as CREATE EXTENSION takes the others back, as does a change to the catalog of extensions
    /// that another session makes, through a catalog cache callback. A single-user server keeps them, as worf notes its
    /// start whatever the database.
    /// </summary>
    private static void StandAsideWithoutWorf()
    {
        s_databaseChecked = true;
        if (!NativeGlobals.IsUnderPostmaster || s_changingExtension > 0 ||
            NativeMethods.get_extension_oid(Worf.PStrDup(Worf.ExtensionName), true) != 0)
        {
            return;
        }

        if (!s_watchingExtensions)
        {
#if ANKUS_PG19
            NativeMethods.CacheRegisterSyscacheCallback(SysCacheIdentifier.EXTENSIONOID, ExtensionsCallback, 0);
#else
            NativeMethods.CacheRegisterSyscacheCallback(ExtensionCacheId, ExtensionsCallback, 0);
#endif
            s_watchingExtensions = true;
        }

        s_standingAside = true;
        if (NativeGlobals.ExecutorStart_hook.DangerousGetAddress() == s_executorStartCall.DangerousGetAddress())
        {
            NativeGlobals.ExecutorStart_hook = s_nextExecutorStartHook;
            s_hooksOut |= StartOut;
        }

        if (NativeGlobals.ExecutorRun_hook.DangerousGetAddress() == s_executorRunCall.DangerousGetAddress())
        {
            NativeGlobals.ExecutorRun_hook = s_nextExecutorRunHook;
            s_hooksOut |= RunOut;
        }

        if (NativeGlobals.ExecutorFinish_hook.DangerousGetAddress() == s_executorFinishCall.DangerousGetAddress())
        {
            NativeGlobals.ExecutorFinish_hook = s_nextExecutorFinishHook;
            s_hooksOut |= FinishOut;
        }

        if (NativeGlobals.ExecutorEnd_hook.DangerousGetAddress() == s_executorEndCall.DangerousGetAddress())
        {
            NativeGlobals.ExecutorEnd_hook = s_nextExecutorEndHook;
            s_hooksOut |= EndOut;
        }

        if (NativeGlobals.object_access_hook.DangerousGetAddress() == s_objectAccessCall.DangerousGetAddress())
        {
            NativeGlobals.object_access_hook = s_nextObjectAccessHook;
            s_hooksOut |= AccessOut;
        }

        if (NativeGlobals.needs_fmgr_hook.DangerousGetAddress() == s_needsFmgrHookCall.DangerousGetAddress())
        {
            NativeGlobals.needs_fmgr_hook = s_nextNeedsFmgrHook;
            s_hooksOut |= NeedsFmgrOut;
        }

    }

    /// <summary>
    /// Puts worf's hooks back where they stood aside, each first in its chain again, before what another library put
    /// there since, so that the next statement looks at the database again. The guard goes by each statement's own
    /// query descriptor, so a statement already running, which worf's hooks didn't see start, passes through them.
    /// </summary>
    private static void TakeHooksBack()
    {
        s_databaseChecked = false;
        if (!s_standingAside)
        {
            return;
        }

        s_standingAside = false;
        if ((s_hooksOut & StartOut) != 0)
        {
            s_nextExecutorStartHook = NativeGlobals.ExecutorStart_hook;
            NativeGlobals.ExecutorStart_hook = s_executorStartCall;
        }

        if ((s_hooksOut & RunOut) != 0)
        {
            s_nextExecutorRunHook = NativeGlobals.ExecutorRun_hook;
            NativeGlobals.ExecutorRun_hook = s_executorRunCall;
        }

        if ((s_hooksOut & FinishOut) != 0)
        {
            s_nextExecutorFinishHook = NativeGlobals.ExecutorFinish_hook;
            NativeGlobals.ExecutorFinish_hook = s_executorFinishCall;
        }

        if ((s_hooksOut & EndOut) != 0)
        {
            s_nextExecutorEndHook = NativeGlobals.ExecutorEnd_hook;
            NativeGlobals.ExecutorEnd_hook = s_executorEndCall;
        }

        if ((s_hooksOut & AccessOut) != 0)
        {
            s_nextObjectAccessHook = NativeGlobals.object_access_hook;
            NativeGlobals.object_access_hook = s_objectAccessCall;
        }

        if ((s_hooksOut & NeedsFmgrOut) != 0)
        {
            s_nextNeedsFmgrHook = NativeGlobals.needs_fmgr_hook;
            NativeGlobals.needs_fmgr_hook = s_needsFmgrHookCall;
        }

        s_hooksOut = 0;
    }

    /// <summary>
    /// Takes worf's hooks back once the catalog of extensions changes, as worf may have been created in the database.
    /// </summary>
#if ANKUS_PG19
    private static void ExtensionsChanged(ulong arg, SysCacheIdentifier cacheid, uint hashvalue) => TakeHooksBack();
#else
    private static void ExtensionsChanged(ulong arg, int cacheid, uint hashvalue) => TakeHooksBack();
#endif

    private static void WorfStartTruncate() => TruncatedTables.Clear();

    private static void WorfFinishTruncate()
    {
        // If this is not worf node, don't do anything.
        WorfLocalNode? localNode = WorfNode.GetLocalNode(false, true);
        if (localNode is null || TruncatedTables.Count == 0)
        {
            return;
        }

        StringBuilder json = new();
        foreach (uint reloid in TruncatedTables)
        {
            // Format the query.
            string nspname = Worf.FromServer(NativeMethods.get_namespace_name(NativeMethods.get_rel_namespace(reloid)));
            string relname = Worf.FromServer(NativeMethods.get_rel_name(reloid));

            WorfLog.Debug3($"truncating the table {nspname}.{relname}");

            // It's easier to construct json manually than via Jsonb API...
            json.Clear();
            json.Append("{\"schema_name\": ");
            EscapeJson(json, nspname);
            json.Append(",\"table_name\": ");
            EscapeJson(json, relname);
            json.Append('}');

            List<WorfRepSet> repsets = ReplicationSet.GetTableReplicationSets(localNode.Node.Id, reloid);

            if (repsets.Count != 0)
            {
                List<string> repsetNames = [];

                foreach (WorfRepSet repset in repsets)
                {
                    repsetNames.Add(repset.Name);
                    WorfLog.Debug1($"truncating the table {nspname}.{relname} for {repset.Name} repset");
                }

                // Queue the truncate for replication.
                Queue.QueueMessage(repsetNames, NativeMethods.GetUserId(), Queue.QueueCommandTypeTruncate, json.ToString());
            }
        }

        TruncatedTables.Clear();
    }

    private static void WorfProcessUtility(PlannedStmt* pstmt, sbyte* queryString, bool readOnlyTree,
        ProcessUtilityContext context, ParamListInfoData* @params, QueryEnvironment* queryEnv, _DestReceiver* dest,
        QueryCompletion* qc)
    {
        PutAccessBack();
        PutFmgrCheckBack();
        NoteSingleUserStart();
#if ANKUS_PG15
        SequenceRangeGuard.TakeOffEndCallback();
#endif
        Node* parsetree = pstmt->utilityStmt;

        // A transaction that held off worf's drop without its lock takes the lock as it's prepared.
        if (parsetree->type == NodeTag.T_TransactionStmt && ((TransactionStmt*)parsetree)->kind == TransactionStmtKind.TRANS_STMT_PREPARE)
        {
            SequenceRangeGuard.HoldOffWorfDropForPrepare();
        }

        // A copy of a table's index on this node alone, which CREATE TABLE ... LIKE builds as a statement of its own, is
        // left out, as the other nodes have no such index to copy.
        if (context == ProcessUtilityContext.PROCESS_UTILITY_SUBCOMMAND && parsetree->type == NodeTag.T_IndexStmt &&
            LocalIndex.SkipsCopy((IndexStmt*)parsetree))
        {
            return;
        }

        s_droppingWorfObj = false;

        // Whether DDL on an index replicates depends on the indexes the statements before built.
        if (context != ProcessUtilityContext.PROCESS_UTILITY_SUBCOMMAND)
        {
            LocalIndex.Flush();
        }

        if (parsetree->type == NodeTag.T_TruncateStmt)
        {
            WorfStartTruncate();
        }

        if (parsetree->type == NodeTag.T_DropStmt)
        {
            s_lastDropBehavior = ((DropStmt*)parsetree)->behavior;
        }

        if (parsetree->type == NodeTag.T_CreatedbStmt)
        {
            Manager.WakeTemplate(TemplateOf((CreatedbStmt*)parsetree));
        }

        // A COPY into or TRUNCATE of a table another node changes waits for the change, where worf is, which alone
        // holds fences. Each takes its table's lock first, as an INSERT does, so that it can't start writing after a
        // fence has reported how far it waited. TRUNCATE checks the privilege before it locks, as PostgreSQL does.
        if (parsetree->type is NodeTag.T_CopyStmt or NodeTag.T_TruncateStmt && DdlLock.MayHoldFences())
        {
            if (parsetree->type == NodeTag.T_CopyStmt && ((CopyStmt*)parsetree)->is_from)
            {
                CheckWrite(((CopyStmt*)parsetree)->relation, PgLockMode.RowExclusive, default);
            }
            else if (parsetree->type == NodeTag.T_TruncateStmt)
            {
                List* relations = ((TruncateStmt*)parsetree)->relations;
                for (int i = 0; relations is not null && i < relations->length; i++)
                {
                    CheckWrite((RangeVar*)relations->elements[i].ptr_value, PgLockMode.AccessExclusive, TruncatePrivilegeCallback);
                }
            }
        }

        // Nor may one write to a table whose indexes on this node alone a statement under way hides.
        LocalIndex.CheckWrite(parsetree);

        SequenceRanges.CheckDdl(parsetree);
        if (parsetree->type != NodeTag.T_TransactionStmt)
        {
            DdlLock.UnfencePending();
        }

        if (SequenceRanges.SkipsDumpedGuard(parsetree))
        {
            return;
        }

        // Which objects a DROP drops is known only before it runs, and whether a statement uses temporary objects only
        // as it runs.
        string? ddl = DdlReplication.CommandToQueue(pstmt, queryString, context, out bool sessionLocal);

        // worf's drop, once DDL replication has had its say on what it drops with, by a role PostgreSQL lets drop it,
        // takes worf's tables at once, which PostgreSQL takes one by one as it finds what the drop drops, so that it
        // doesn't deadlock with worf's workers. With CASCADE it's refused on a provider before it takes anything, and
        // takes the tables whose triggers it drops too, warning of the sequences that keep their blocks' bounds; without,
        // PostgreSQL refuses it while those triggers depend on worf, so it takes none of them ahead of that.
        if (parsetree->type == NodeTag.T_DropStmt && DropsWorf((DropStmt*)parsetree, out bool owner) && owner)
        {
            bool cascade = ((DropStmt*)parsetree)->behavior == DropBehavior.DROP_CASCADE;
            if (cascade)
            {
                RefuseDropWhileProviding();
            }

            LockForWorfDrop(cascade);
            KeepOrWidenBounds();
        }

        (uint Role, string Settings) ddlContext = default;
        if (ddl is not null)
        {
            ddlContext = DdlReplication.Context();
            DdlReplication.WithSnapshot(() =>
            {
                DdlLock.LockNodes(parsetree);
                return true;
            });
        }

        // DDL that replicates can't make other objects use an index on this node alone, and neither it nor DDL from
        // another node chooses names or finds indexes to use by those indexes, which the other nodes don't have.
        Dictionary<uint, (string Name, string?[] Ties)>? ties = ddl is null ? null : LocalIndex.Ties(parsetree);
        bool isolated = LocalIndex.Isolate(parsetree, ddl is not null, context == ProcessUtilityContext.PROCESS_UTILITY_SUBCOMMAND);

        // A COPY FROM draws a buffer of values from a managed sequence before the guard sees the first of them, so it
        // checks the sequences for each row in a condition of its own, ahead of any it has.
        bool copying = parsetree->type == NodeTag.T_CopyStmt && ((CopyStmt*)parsetree)->is_from && ((CopyStmt*)parsetree)->relation is not null;
        uint copied = copying ? NativeMethods.RangeVarGetRelidExtended(((CopyStmt*)parsetree)->relation, 0, RangeVarMissingOk, default, null) : 0;
        string copyCondition = copied != 0 ? SequenceRangeGuard.CopyConditionText(copied, ((CopyStmt*)parsetree)->whereClause) : "";

        // The columns it reads, and whether a marker may stand for a column's default.
        short[]? copyRead = null;
        bool copyDefaults = false;
        if (copied != 0)
        {
            CopyStmt* read = (CopyStmt*)parsetree;
            if (read->attlist is not null)
            {
                RelationData* rel = NativeMethods.relation_open(copied, (int)PgLockMode.AccessShare);
                List* numbers = NativeMethods.CopyGetAttnums(rel->rd_att, rel, read->attlist);
                copyRead = new short[numbers is null ? 0 : numbers->length];
                for (int i = 0; i < copyRead.Length; i++)
                {
                    copyRead[i] = (short)numbers->elements[i].int_value;
                }

                NativeMethods.relation_close(rel, (int)PgLockMode.None);
            }

            for (int i = 0; read->options is not null && i < read->options->length; i++)
            {
                copyDefaults |= Worf.FromServer(((DefElem*)read->options->elements[i].ptr_value)->defname) == "default";
            }
        }

        Node* check = copying ? SequenceRangeGuard.CopyCondition(copied, copyCondition, copyRead, copyDefaults) : null;
        if (check is not null)
        {
            if (readOnlyTree)
            {
                pstmt = (PlannedStmt*)NativeMethods.copyObjectImpl(pstmt);
                parsetree = pstmt->utilityStmt;
                readOnlyTree = false;
            }

            CopyStmt* copy = (CopyStmt*)parsetree;
            copy->whereClause = copy->whereClause is null ? check
                : (Node*)NativeMethods.makeBoolExpr(BoolExprType.AND_EXPR, NativeMethods.lappend(NativeMethods.lappend(null, check), copy->whereClause), -1);
        }

        // A statement that commits on its way, and then fails, lets its fence go as its transaction aborts.
        // A transaction prepared after it changed worf or a database is noted as it's prepared, and the supervisor wakes
        // the managers once it has ended.
        if (parsetree->type == NodeTag.T_TransactionStmt && ((TransactionStmt*)parsetree)->kind == TransactionStmtKind.TRANS_STMT_PREPARE)
        {
            Worker.NotePrepared();
        }

        // A COPY FROM's calls of nextval, in the defaults it starts before its rows, name the sequences they draw from.
        bool startingCopy = copied != 0;

        uint xactFlags = DdlReplication.BeginStatement(ddl is not null);
        bool tracking = LocalIndex.BeginStatement(parsetree, ddl is not null);
        if (startingCopy)
        {
            SequenceRangeGuard.StartingCopy(copied, copyRead, copyDefaults, copyCondition);
        }

        // Other utility statements that start expressions outside a plan name the sequences their calls of nextval draw
        // from too.
        bool startingUtility = !startingCopy && SequenceRangeGuard.StartingUtility(parsetree);

        bool usedTemp;
        bool command = context == ProcessUtilityContext.PROCESS_UTILITY_TOPLEVEL;
        if (command)
        {
            SequenceRangeGuard.CountCommand(1);
        }

        // CREATE and ALTER EXTENSION take worf's hooks back where they stood aside, and keep them through the statement,
        // as worf may be what they create. A database dropped, which may have worf where this one doesn't, has its
        // sequences give up their change counters once the drop commits, as a dropped sequence gives up its own, so that
        // the sequences of the other databases have counters of their own.
        bool changingExtension = parsetree->type is NodeTag.T_CreateExtensionStmt or NodeTag.T_AlterExtensionStmt;
        if (changingExtension)
        {
            TakeHooksBack();
            s_changingExtension++;
        }

        uint droppedDatabase = parsetree->type == NodeTag.T_DropdbStmt ? NativeMethods.get_database_oid(((DropdbStmt*)parsetree)->dbname, true) : 0;
        try
        {
            if (!s_nextProcessUtilityHook.IsNull)
            {
                s_nextProcessUtilityHook.Invoke(pstmt, queryString, readOnlyTree, context, @params, queryEnv, dest, qc);
            }
            else
            {
                NativeMethods.standard_ProcessUtility(pstmt, queryString, readOnlyTree, context, @params, queryEnv, dest, qc);
            }

            // A block that drew outside any plan, as a DO block's assignments do, draws no more.
            if (context == ProcessUtilityContext.PROCESS_UTILITY_TOPLEVEL)
            {
                SequenceRangeGuard.EndCommand();
            }

            // A statement that may change the catalogs, in a subtransaction, ends it with a record decoding takes a
            // base snapshot from.
            if (MayChangeCatalogs(parsetree->type))
            {
                Worf.EndForDecoding();
            }

            // A dropped database's workers leave their slots, which the supervisor frees; a database that worf is
            // created in, or that ALTER DATABASE may have made one to manage, gets its manager once that commits, or,
            // for a prepared transaction, once the supervisor finds it ended.
            if (parsetree->type == NodeTag.T_DropdbStmt)
            {
                Worker.WakeSupervisor();
                if (droppedDatabase != 0)
                {
                    _ = PgTransaction.RegisterCallback(PgTransactionEvent.Commit, () => SequenceRangeTouches.FreeDatabase(droppedDatabase));
                }
            }
            else if (parsetree->type == NodeTag.T_CreateExtensionStmt &&
                Worf.FromServer(((CreateExtensionStmt*)parsetree)->extname) == Worf.ExtensionName)
            {
                Worker.ForgetIdleManagersAtCommit(false);
            }
            else if (parsetree->type is NodeTag.T_AlterDatabaseStmt or NodeTag.T_AlterDatabaseSetStmt)
            {
                Worker.ForgetIdleManagersAtCommit(true);
            }
        }
        finally
        {
            // What worf only notes goes first, and the rest goes whatever fails before it: a cancellation stays pending
            // until the statement ends, and fails every call into PostgreSQL meanwhile.
            if (changingExtension)
            {
                s_changingExtension--;
            }

            if (command)
            {
                SequenceRangeGuard.CountCommand(-1);
            }

            if (startingCopy || startingUtility)
            {
                SequenceRangeGuard.StartedExpressions();
            }

            try
            {
                if (copying)
                {
                    SequenceRangeGuard.EndCopy();
                }
            }
            finally
            {
                LocalIndex.EndStatement(tracking);
                LocalIndex.EndIsolation(isolated);
                usedTemp = DdlReplication.EndStatement(xactFlags, ddl is not null);
            }
        }

        LocalIndex.Restore(isolated);

        // A DROP leaves out its temporary objects itself, and any other statement that used one stays on this node, or
        // fails when it created or changed objects that outlast the session.
        bool local = sessionLocal || (parsetree->type != NodeTag.T_DropStmt &&
            (ddl is null ? usedTemp : TemporaryObjectUse.UsedBy(parsetree, ddl, usedTemp)));
        if (ddl is not null && !local)
        {
            LocalIndex.CheckTies(ties);
            if (tracking)
            {
                ddl = LocalIndex.NameBuilt(parsetree, ddl);
            }

            DdlReplication.QueueDdl(ddl, ddlContext);
            if (tracking)
            {
                LocalIndex.Queued();
            }
        }

        DdlLock.EndStatement(ddl is not null && !local);

        if (!local)
        {
            DdlReplication.AfterDdl(parsetree);
        }

        SequenceRanges.AfterDdl(parsetree);

        if (parsetree->type == NodeTag.T_TruncateStmt)
        {
            WorfFinishTruncate();
        }
    }

    /// <summary>
    /// Gets the template that CREATE DATABASE copies.
    /// </summary>
    private static string TemplateOf(CreatedbStmt* stmt)
    {
        List* options = stmt->options;
        for (int i = 0; options is not null && i < options->length; i++)
        {
            DefElem* option = (DefElem*)options->elements[i].ptr_value;
            if (Worf.FromServer(option->defname) == "template" && option->arg is not null)
            {
                return Worf.FromServer(NativeMethods.defGetString(option));
            }
        }

        return "template1";
    }

    /// <summary>
    /// Handle object drop. Calls to dependency tracking code.
    /// </summary>
    private static void WorfObjectAccess(ObjectAccessType access, uint classId, uint objectId, int subId, void* arg)
    {
        if (!s_nextObjectAccessHook.IsNull)
        {
            s_nextObjectAccessHook.Invoke(access, classId, objectId, subId, arg);
        }

        if (s_standingAside)
        {
            return;
        }

        TemporaryObjectUse.NoteObjectAccess(access, classId, objectId, subId);

        // A call of nextval is about to run, as its expression starts.
        if (access == ObjectAccessType.OAT_FUNCTION_EXECUTE && objectId == NextvalOid)
        {
            SequenceRangeGuard.BeforeNextval();
        }

        // A function that starts may be the guard's check in the trigger of a partition just opened.
        if (access == ObjectAccessType.OAT_FUNCTION_EXECUTE && SequenceRangeGuard.RoutesDefaults)
        {
            SequenceRangeGuard.SkipRoutedGuards();
        }

        if (access == ObjectAccessType.OAT_POST_CREATE && classId == Dependency.RelationRelationId && subId == 0)
        {
            LocalIndex.NoteCreated(objectId);
        }

        if (access == ObjectAccessType.OAT_DROP)
        {
            // ObjectAccessDrop holds only its dropflags.
            int dropflags = *(int*)arg;
            if (classId == Dependency.RelationRelationId && subId == 0)
            {
                LocalIndex.NoteDropped(objectId, (dropflags & PerformDeletionInternal) != 0, (dropflags & PerformDeletionConcurrently) != 0);
            }

            // No need to check for internal deletions.
            if ((dropflags & PerformDeletionInternal) != 0)
            {
                return;
            }

            // Dropping worf itself? A node that provides subscriptions keeps worf: the walsenders that serve them read
            // worf's tables as they decode changes, those made before the drop too, and can't once the drop has removed
            // them, nor serve the subscriptions after it, whose slots would then keep WAL for nothing.
            if (classId == Dependency.ExtensionRelationId)
            {
                uint extensionOid = NativeMethods.get_extension_oid(Worf.PStrDup(Worf.ExtensionName), true);
                if (objectId == extensionOid && objectId != 0)
                {
                    // worf's drop in a database gives up its sequences' change counters once it commits, as the database's
                    // drop does.
                    uint database = NativeGlobals.MyDatabaseId;
                    _ = PgTransaction.RegisterCallback(PgTransactionEvent.Commit, () => SequenceRangeTouches.FreeDatabase(database));

                    RefuseDropWhileProviding();

                    s_droppingWorfObj = true;
                }
            }

            // Dropping relation within worf?
            if (classId == Dependency.RelationRelationId)
            {
                uint pglnspoid = NativeMethods.get_namespace_oid(Worf.PStrDup(Worf.ExtensionName), true);
                uint relnspoid = NativeMethods.get_rel_namespace(objectId);

                if (pglnspoid == relnspoid)
                {
                    s_droppingWorfObj = true;
                }
            }

            // Don't do extra dependency checks for internal objects, those should be handled by Postgres.
            if (s_droppingWorfObj)
            {
                return;
            }

            // Dropped columns are recorded whether or not this database is a node yet, and a dropped managed sequence
            // leaves range management.
            if (classId == Dependency.RelationRelationId)
            {
                RecordDroppedColumn(objectId, subId);
                if (subId == 0 && NativeMethods.get_rel_relkind(objectId) == (sbyte)'S')
                {
                    // A lambda that captured the parameter had C# allocate its closure as every call of the hook began,
                    // as PostgreSQL makes one for each function it runs to fold a statement's constants (3701).
                    uint sequence = objectId;
                    Elevated.Run(() => SequenceRanges.NoteDropped(sequence));
                }
            }

            // No local node?
            if (WorfNode.GetLocalNode(false, true) is null)
            {
                return;
            }

            ObjectAddress obj = Dependency.Address(classId, objectId, subId);

            // Under worf.include_ddl_repset, a dropped table leaves every replication set it's in, rather than the
            // drop failing.
            DropBehavior behavior = NativeGlobals.SessionReplicationRole == SessionReplicationRoleReplica ||
                DdlReplication.IncludeDdlRepset
                ? DropBehavior.DROP_CASCADE
                : s_lastDropBehavior;

            Dependency.CheckDependency(obj, behavior);
        }
    }

    // Whether a utility statement may change the catalogs itself, rather than control the transaction or the session,
    // read or copy rows, or run statements of its own, which go through this hook too.
    private static bool MayChangeCatalogs(NodeTag tag) => tag is not (NodeTag.T_TransactionStmt or NodeTag.T_VariableSetStmt or
        NodeTag.T_VariableShowStmt or NodeTag.T_ExplainStmt or NodeTag.T_CopyStmt or NodeTag.T_PrepareStmt or NodeTag.T_ExecuteStmt or
        NodeTag.T_DeallocateStmt or NodeTag.T_FetchStmt or NodeTag.T_ClosePortalStmt or NodeTag.T_DeclareCursorStmt or NodeTag.T_CallStmt or
        NodeTag.T_DoStmt or NodeTag.T_NotifyStmt or NodeTag.T_ListenStmt or NodeTag.T_UnlistenStmt or NodeTag.T_CheckPointStmt or
        NodeTag.T_LoadStmt or NodeTag.T_LockStmt or NodeTag.T_ConstraintsSetStmt);

    // Starts a statement the guard leaves alone: a write to tables another node holds back, or whose indexes on this
    // node alone a statement has hidden, still fails. Nothing else of worf's looks at it, as at its run, finish and
    // end, so those hooks leave their chains where worf's leads each, until a statement the guard follows starts.
    // Each of worf's hooks called back through Ankus, and a SELECT 1 in worf's database took 1.32 times the
    // instructions it took in one without worf, a PL/pgSQL loop's INSERT twice as many.
    private static void StartUnfollowed(QueryDesc* queryDesc, int eflags)
    {
        if (Worf.InOwnSql && queryDesc->plannedstmt is not null)
        {
            queryDesc->plannedstmt->jitFlags = 0;
        }

        if (!s_singleUserStartNoted)
        {
            NoteSingleUserStart();
        }

        if (DdlLock.UnfencesPending)
        {
            DdlLock.UnfencePending();
        }

        SequenceRangeGuard.CountUnfollowed();
        if (queryDesc->operation != CmdType.CMD_SELECT && !(DdlLock.HoldsNoFences() && LocalIndex.HidesNone))
        {
            List<uint> written = DdlLock.WrittenTables(queryDesc, eflags);
            DdlLock.CheckWrite(written);
            LocalIndex.CheckWrites(written);
        }

        if (s_runHooksOut != (RunOut | FinishOut | EndOut))
        {
            TakeRunHooksOut(RunOut | FinishOut | EndOut);
        }

        if (!s_fmgrCheckOut && SequenceRangeGuard.LeavesFmgrCheck)
        {
            TakeFmgrCheckOut();
        }

        SequenceRangeGuard.StartingUnfollowed(1);
        try
        {
            if (SequenceRangeGuard.UnfollowedCalls)
            {
                StartPassingAccess(queryDesc, eflags);
            }
            else if (!s_nextExecutorStartHook.IsNull)
            {
                s_nextExecutorStartHook.Invoke(queryDesc, eflags);
            }
            else
            {
                NativeMethods.standard_ExecutorStart(queryDesc, eflags);
            }
        }
        finally
        {
            SequenceRangeGuard.StartingUnfollowed(-1);
        }

        // A statement whose calls of nextval start as it runs, as a VALUES list's rows' do as the scan reaches each, runs
        // with the object access hook out of its chain, so the run hook stays in for it, until its executor state's
        // memory goes, as at its end or after a failure.
        if (SequenceRangeGuard.DrawsAsItRuns && queryDesc->estate is not null &&
            SequenceRangeGuard.CallWhenGone(queryDesc->estate->es_query_cxt, &DrawerGone, queryDesc))
        {
            s_drawsAsItRuns = (nint)queryDesc;
            PutRunHooksBack(RunOut);
        }
    }

    // The statement the guard left alone whose calls of nextval start as it runs, while its executor state lasts.
    private static nint s_drawsAsItRuns;

    // Forgets the statement whose calls of nextval start as it runs as the memory of its executor state goes, calling
    // nothing of PostgreSQL's.
    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static void DrawerGone(void* queryDesc)
    {
        if ((nint)queryDesc == s_drawsAsItRuns)
        {
            s_drawsAsItRuns = 0;
        }
    }

    // Whether worf's object access hook is out of its chain while a statement runs, as TakeAccessOut has it.
    private static bool s_accessOut;

    /// <summary>
    /// Takes the object access hook out of its chain, where worf's leads it, while a statement the guard left alone
    /// whose calls of nextval start as it runs runs, which its run hook puts back as the run returns or fails: the
    /// guard left it alone as a client's statement outside any utility statement whose tables run no trigger of a
    /// user's, so it runs nothing of a user's, and a statement that starts within it, which the start hook sees, puts
    /// the hook back first where the guard follows it, as a utility statement does. Out of the run, as while a portal
    /// waits for its client's next fetch, the hook sees every call, as one a client makes through the fast-path
    /// interface. A call into worf for each of a list's 5,000 rows took the list 1.4 times as long, and a call the guard
    /// couldn't name waited for every block's grantor.
    /// </summary>
    /// <returns>Whether it took the hook out.</returns>
    private static bool TakeAccessOut()
    {
        nint* hook = ObjectAccessHookAddress();
        if (s_accessOut || hook is null || *hook != s_objectAccessAddress || DdlReplication.Running || SequenceRangeGuard.RoutesDefaults)
        {
            return false;
        }

        *hook = (nint)s_nextObjectAccessHook.DangerousGetAddress();
        s_accessOut = true;
        return true;
    }

    // Puts the object access hook back first in its chain, where TakeAccessOut took it out.
    private static void PutAccessBack()
    {
        if (s_accessOut)
        {
            *s_objectAccessHook = s_objectAccessAddress;
            s_accessOut = false;
        }
    }

    // Whether worf's fmgr hook check is out of its chain, as TakeFmgrCheckOut has it, where it is, and the address of
    // worf's, found once, with where PostgreSQL keeps the check, or null where the server doesn't export it.
    private static bool s_fmgrCheckOut;
    private static nint* s_fmgrCheckHook;
    private static bool s_fmgrCheckHookRead;
    private static nint s_fmgrCheckAddress;

    /// <summary>
    /// Takes the fmgr hook check out of its chain, where worf's leads it, in a client's backend while no statement the
    /// guard follows runs and no utility statement does, through PostgreSQL's variable, calling nothing of PostgreSQL's:
    /// the planner asks the check of each function it may inline, as each set-returning function in FROM, and each
    /// answer cost a statement a call into worf through Ankus, 23,000 instructions on a server that randomizes what it
    /// allocates, as Ankus builds its own. worf's answer then is the next hook's, but for the functions of the guard's
    /// triggers, those DDL being replicated runs and those a worker's triggers call, which a statement it follows, a
    /// utility statement and a worker each have the check in its chain for.
    /// </summary>
    internal static void TakeFmgrCheckOut()
    {
        if (s_fmgrCheckOut || !SequenceRangeGuard.LeavesFmgrCheck || DdlReplication.Running)
        {
            return;
        }

        if (!s_fmgrCheckHookRead)
        {
            s_fmgrCheckHook = NativeLibrary.TryGetExport(NativeLibrary.GetMainProgramHandle(), "needs_fmgr_hook", out nint hook) ? (nint*)hook : null;
            s_fmgrCheckAddress = (nint)NeedsFmgrHookCallback.DangerousGetAddress();
            s_fmgrCheckHookRead = true;
        }

        if (s_fmgrCheckHook is not null && *s_fmgrCheckHook == s_fmgrCheckAddress)
        {
            *s_fmgrCheckHook = (nint)s_nextNeedsFmgrHook.DangerousGetAddress();
            s_fmgrCheckOut = true;
        }
    }

    // Puts the fmgr hook check back first in its chain, where TakeFmgrCheckOut took it out.
    private static void PutFmgrCheckBack()
    {
        if (s_fmgrCheckOut)
        {
            *s_fmgrCheckHook = s_fmgrCheckAddress;
            s_fmgrCheckOut = false;
        }
    }

    // Starts a statement whose expressions' calls worf's object access hook looks for nothing in, as one the guard
    // leaves alone or one that goes by what it kept and calls none of a user's functions, which might run statements
    // as it starts, with the hook out of its chain meanwhile where worf's leads it, so that each call of a function, as
    // nextval, that starts doesn't call into worf. DDL being replicated notes the functions it runs, and partitions a
    // statement opens as it routes rows their guards' checks, so the hook stays for those. A call into worf cost each
    // call of nextval that started 1,000 instructions.
    private static void StartPassingAccess(QueryDesc* queryDesc, int eflags)
    {
        nint* hook = ObjectAccessHookAddress();
        bool passing = hook is not null && *hook == s_objectAccessAddress && !DdlReplication.Running && !SequenceRangeGuard.RoutesDefaults;
        if (passing)
        {
            *hook = (nint)s_nextObjectAccessHook.DangerousGetAddress();
        }

        try
        {
            if (!s_nextExecutorStartHook.IsNull)
            {
                s_nextExecutorStartHook.Invoke(queryDesc, eflags);
            }
            else
            {
                NativeMethods.standard_ExecutorStart(queryDesc, eflags);
            }
        }
        finally
        {
            if (passing)
            {
                *hook = s_objectAccessAddress;
            }
        }
    }

    // Where PostgreSQL keeps its object access hook, found once, or null where the server doesn't export it, and the
    // address of worf's.
    private static nint* s_objectAccessHook;
    private static bool s_objectAccessHookRead;
    private static nint s_objectAccessAddress;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static nint* ObjectAccessHookAddress()
    {
        if (!s_objectAccessHookRead)
        {
            ReadObjectAccessHook();
        }

        return s_objectAccessHook;
    }

    // Finds where PostgreSQL keeps its object access hook, and the address of worf's, once.
    private static void ReadObjectAccessHook()
    {
        s_objectAccessHook = NativeLibrary.TryGetExport(NativeLibrary.GetMainProgramHandle(), "object_access_hook", out nint hook) ? (nint*)hook : null;
        s_objectAccessAddress = (nint)ObjectAccessCallback.DangerousGetAddress();
        s_objectAccessHookRead = true;
    }

    // The run, finish and end hooks out of their chains for the statements the guard leaves alone, one bit each, as
    // s_hooksOut has them.
    private static int s_runHooksOut;

    // Takes some of the run, finish and end hooks out of their chains, each that worf's leads, as StandAsideWithoutWorf
    // does.
    private static void TakeRunHooksOut(int hooks)
    {
        if ((hooks & RunOut) != 0 && (s_runHooksOut & RunOut) == 0 && NativeGlobals.ExecutorRun_hook.DangerousGetAddress() == s_executorRunCall.DangerousGetAddress())
        {
            NativeGlobals.ExecutorRun_hook = s_nextExecutorRunHook;
            s_runHooksOut |= RunOut;
        }

        if ((hooks & FinishOut) != 0 && (s_runHooksOut & FinishOut) == 0 && NativeGlobals.ExecutorFinish_hook.DangerousGetAddress() == s_executorFinishCall.DangerousGetAddress())
        {
            NativeGlobals.ExecutorFinish_hook = s_nextExecutorFinishHook;
            s_runHooksOut |= FinishOut;
        }

        if ((hooks & EndOut) != 0 && (s_runHooksOut & EndOut) == 0 && NativeGlobals.ExecutorEnd_hook.DangerousGetAddress() == s_executorEndCall.DangerousGetAddress())
        {
            NativeGlobals.ExecutorEnd_hook = s_nextExecutorEndHook;
            s_runHooksOut |= EndOut;
        }
    }

    // Puts some of the run, finish and end hooks back first in their chains, as TakeHooksBack does, for a statement the
    // guard follows, which they stay in for while one runs.
    private static void PutRunHooksBack(int hooks)
    {
        if ((s_runHooksOut & hooks) == 0)
        {
            return;
        }

        if ((s_runHooksOut & hooks & RunOut) != 0)
        {
            s_nextExecutorRunHook = NativeGlobals.ExecutorRun_hook;
            NativeGlobals.ExecutorRun_hook = s_executorRunCall;
        }

        if ((s_runHooksOut & hooks & FinishOut) != 0)
        {
            s_nextExecutorFinishHook = NativeGlobals.ExecutorFinish_hook;
            NativeGlobals.ExecutorFinish_hook = s_executorFinishCall;
        }

        if ((s_runHooksOut & hooks & EndOut) != 0)
        {
            s_nextExecutorEndHook = NativeGlobals.ExecutorEnd_hook;
            NativeGlobals.ExecutorEnd_hook = s_executorEndCall;
        }

        s_runHooksOut &= ~hooks;
    }

    private static void WorfExecutorStart(QueryDesc* queryDesc, int eflags)
    {
        if (!s_databaseChecked)
        {
            StandAsideWithoutWorf();
        }

        if (s_standingAside)
        {
            if (!s_nextExecutorStartHook.IsNull)
            {
                s_nextExecutorStartHook.Invoke(queryDesc, eflags);
            }
            else
            {
                NativeMethods.standard_ExecutorStart(queryDesc, eflags);
            }

            return;
        }

        if (s_hookFailure is { } failure)
        {
            s_hookFailure = null;
            throw new InvalidOperationException($"worf's fmgr hook failed: {failure.GetType().Name}: {failure.Message}", failure);
        }

#if ANKUS_PG15
        SequenceRangeGuard.TakeOffEndCallback();
#endif

        // A statement within another whose plan the guard walked and left alone before, as each of a PL/pgSQL loop's
        // after the first, is left alone again without the walk and the looks before it, while nothing the walk read
        // has changed.
        if (SequenceRangeGuard.LeftAloneBefore(queryDesc, eflags))
        {
            StartUnfollowed(queryDesc, eflags);
            return;
        }

        // A statement that reads no table and calls no function, as SELECT 1 and a SELECT of constants do, holds nothing
        // the guard follows, writes or counts, and starts as PostgreSQL starts it, after one test of its plan, before any
        // of the counting by transaction: that counting and the guard's look at the plan cost SELECT 1 543 instructions
        // in 14 functions, and 53 instruction-cache misses.
        if (ReadsAndCallsNothing(queryDesc) && !Worf.InOwnSql)
        {
            // The run, finish and end hooks leave their chains for it too, unless a statement the guard follows runs,
            // whose end they wait for, as they do for a statement the guard leaves alone. Its transaction counts
            // among those that needed nothing the session keeps, which the session lets go after 16 of them.
            if (s_runHooksOut != (RunOut | FinishOut | EndOut) && !SequenceRangeGuard.FollowsAny)
            {
                TakeRunHooksOut(RunOut | FinishOut | EndOut);
            }

            SequenceRangeGuard.CountUnfollowed();

            if (!s_nextExecutorStartHook.IsNull)
            {
                s_nextExecutorStartHook.Invoke(queryDesc, eflags);
            }
            else
            {
                NativeMethods.standard_ExecutorStart(queryDesc, eflags);
            }

            return;
        }

        // A statement the guard leaves alone, which starts while it follows no other, passes the run, finish and end
        // hooks by, which leave their chains for it where worf's leads each. In a database where worf manages no
        // sequence no statement can draw a managed value, so a statement there is left alone after one look at the
        // sequences the backend read, without a walk of its plan, which cost a read of a row by its key 470
        // instructions, and its writes are checked against the fences as any other's.
        if (!SequenceRangeGuard.FollowsAny && SequenceRangeGuard.ManagesNone(queryDesc, eflags))
        {
            SequenceRangeGuard.LeaveAlone();
            StartUnfollowed(queryDesc, eflags);
            return;
        }

        // A plan the guard kept an entry for, as a loop's statement's after its first runs, or one of the shape the last
        // statement was found by, goes to the guard without the walk that would follow it anyway.
        if (SequenceRangeGuard.FollowsAny)
        {
            SequenceRangeGuard.ForgetFoundBeforeWalk();
        }
        else if (!SequenceRangeGuard.KeptPlan(queryDesc) && SequenceRangeGuard.Unfollowed(queryDesc, eflags))
        {
            SequenceRangeGuard.NoteWalked();
            if (SequenceRangeGuard.MayStartAgain)
            {
                SequenceRangeGuard.KeepLeftAlone(queryDesc, eflags);
            }

            StartUnfollowed(queryDesc, eflags);
            return;
        }

        PutAccessBack();
        PutFmgrCheckBack();
        SequenceRangeGuard.Follow((nint)queryDesc);

        // worf's own statements are small and gain nothing from JIT, which a low jit_above_cost has PostgreSQL compile
        // them with. One that runs as a session ends, as worf's look at each temporary object PostgreSQL then drops,
        // would stop the server: LLVM leaves a context's release undone in a backend that exits, and PostgreSQL then
        // frees the context again as the subtransaction that owned it ends.
        if (Worf.InOwnSql && queryDesc->plannedstmt is not null)
        {
            queryDesc->plannedstmt->jitFlags = 0;
        }

        if (!s_singleUserStartNoted)
        {
            NoteSingleUserStart();
        }

        if (DdlLock.UnfencesPending)
        {
            DdlLock.UnfencePending();
        }

        // The list of the tables the statement writes is one of those the backend keeps to use again: one made for each
        // statement was the only thing a statement that goes by what the guard kept allocated on the .NET heap.
        List<uint> written = s_freeWritten.Count > 0 ? s_freeWritten.Pop() : [];
        try
        {
            DdlLock.WrittenTables(queryDesc, eflags, written);
            StartFollowed(queryDesc, eflags, written);
        }
        finally
        {
            written.Clear();
            s_freeWritten.Push(written);
        }
    }

    // Whether a statement is a SELECT whose plan is one Result node of constants and parameters, with no condition,
    // subquery or function, which reads no table and calls nothing.
    private static bool ReadsAndCallsNothing(QueryDesc* queryDesc)
    {
        PlannedStmt* planned = queryDesc->plannedstmt;
        if (planned is null || planned->commandType != CmdType.CMD_SELECT || planned->invalItems is not null || planned->subplans is not null)
        {
            return false;
        }

        Plan* top = planned->planTree;
        if (top is null || top->type != NodeTag.T_Result || top->lefttree is not null || top->initPlan is not null)
        {
            return false;
        }

        if (top->qual is not null || ((Result*)top)->resconstantqual is not null || planned->rowMarks is not null)
        {
            return false;
        }

        List* targets = top->targetlist;
        for (int i = 0; targets is not null && i < targets->length; i++)
        {
            Node* value = (Node*)((TargetEntry*)targets->elements[i].ptr_value)->expr;
            if (value is null || value->type is not (NodeTag.T_Const or NodeTag.T_Param))
            {
                return false;
            }
        }

        return true;
    }

    // The lists of written tables free to use again, as statements the guard follows start.
    private static readonly Stack<List<uint>> s_freeWritten = new();

    // Starts a statement the guard follows, which writes the tables given.
    private static void StartFollowed(QueryDesc* queryDesc, int eflags, List<uint> written)
    {
        if (written.Count > 0)
        {
            // A write to a guarded table holds off worf's drop before it reads worf's tables, which the drop waits for.
            SequenceRangeGuard.HoldOffWorfDrop(written);
            DdlLock.CheckWrite(written);
            LocalIndex.CheckWrites(written);
        }

        // An INSERT of one row that ran in full before goes by what the guard kept of it, which its run and finish
        // leave alone, so those hooks leave their chains for it, unless another statement the guard follows needs them.
        bool settled = SequenceRangeGuard.StartsSettled(queryDesc, (eflags & ExecFlagExplainOnly) != 0);
        if (settled)
        {
            SequenceRangeGuard.Settle((nint)queryDesc);
            if ((s_runHooksOut & (RunOut | FinishOut)) != (RunOut | FinishOut) && !SequenceRangeGuard.FollowsRunning)
            {
                TakeRunHooksOut(RunOut | FinishOut);
            }
        }
        else
        {
            SequenceRangeGuard.NoteFollowedInFull();
            PutRunHooksBack(RunOut | FinishOut | EndOut);
            SequenceRangeGuard.StartStatement(queryDesc, written);

            // A statement only explained draws nothing as its expressions start, unless it prunes partitions through a call.
            SequenceRangeGuard.StartingExpressions((nint)queryDesc->plannedstmt, (eflags & ExecFlagExplainOnly) != 0, (nint)queryDesc->sourceText,
                queryDesc->@params is not null && queryDesc->@params->numParams > 0);
        }

        bool started = false;
        bool hidden = settled && SequenceRangeGuard.HideGuards(queryDesc);
        if (settled)
        {
            SequenceRangeGuard.NoteSettled(hidden);
        }

        try
        {
            if (settled && SequenceRangeGuard.CallsNoUserFunction(queryDesc))
            {
                StartPassingAccess(queryDesc, eflags);
            }
            else if (!s_nextExecutorStartHook.IsNull)
            {
                s_nextExecutorStartHook.Invoke(queryDesc, eflags);
            }
            else
            {
                NativeMethods.standard_ExecutorStart(queryDesc, eflags);
            }

            started = true;
        }
        finally
        {
            if (hidden)
            {
                SequenceRangeGuard.ShowGuards();
            }

            if (settled)
            {
                // It forgets itself as its executor state goes, and needs the end hook no more than the run and finish,
                // unless the memory for that wasn't there, when it keeps the hooks in, as any other statement followed.
                if (!SequenceRangeGuard.StartedSettled((nint)queryDesc, started))
                {
                    SequenceRangeGuard.Unsettle((nint)queryDesc);
                    PutRunHooksBack(RunOut | FinishOut | EndOut);
                }
                else if ((s_runHooksOut & EndOut) == 0 && !SequenceRangeGuard.FollowsRunning)
                {
                    TakeRunHooksOut(EndOut);
                }
            }
            else
            {
                SequenceRangeGuard.StartedPlan((nint)queryDesc, started);
            }
        }
    }

#if ANKUS_PG15 || ANKUS_PG16 || ANKUS_PG17
    private static void WorfExecutorRun(QueryDesc* queryDesc, ScanDirection direction, ulong count, bool executeOnce)
#else
    private static void WorfExecutorRun(QueryDesc* queryDesc, ScanDirection direction, ulong count)
#endif
    {
        if (s_standingAside || !SequenceRangeGuard.Follows((nint)queryDesc))
        {
            bool passing = !s_standingAside && (nint)queryDesc == s_drawsAsItRuns && TakeAccessOut();
            try
            {
                if (!s_nextExecutorRunHook.IsNull)
                {
#if ANKUS_PG15 || ANKUS_PG16 || ANKUS_PG17
                    s_nextExecutorRunHook.Invoke(queryDesc, direction, count, executeOnce);
#else
                    s_nextExecutorRunHook.Invoke(queryDesc, direction, count);
#endif
                }
                else
                {
#if ANKUS_PG15 || ANKUS_PG16 || ANKUS_PG17
                    NativeMethods.standard_ExecutorRun(queryDesc, direction, count, executeOnce);
#else
                    NativeMethods.standard_ExecutorRun(queryDesc, direction, count);
#endif
                }
            }
            finally
            {
                if (passing)
                {
                    PutAccessBack();
                }
            }

            return;
        }

        // A statement starts expressions as it runs, as a VALUES row's, a CHECK's or those of a partition taking a row,
        // but for an INSERT of one row that goes by what the guard kept of it, which starts none the guard reads.
        bool settled = SequenceRangeGuard.RunsSettled((nint)queryDesc);
        bool starting = !settled && SequenceRangeGuard.StartingRun(queryDesc);

        // Rows that go to the client as they're produced wait on it, as those a query's own consumer takes don't.
        bool toClient = queryDesc->dest is not null && queryDesc->dest->mydest is CommandDest.DestRemote or CommandDest.DestRemoteExecute or
            CommandDest.DestRemoteSimple or CommandDest.DestCopyOut or CommandDest.DestDebug;
        bool noted = !settled && SequenceRangeGuard.EnterRun((nint)queryDesc, toClient);
        bool failed = true;
        try
        {
            if (!s_nextExecutorRunHook.IsNull)
            {
#if ANKUS_PG15 || ANKUS_PG16 || ANKUS_PG17
                s_nextExecutorRunHook.Invoke(queryDesc, direction, count, executeOnce);
#else
                s_nextExecutorRunHook.Invoke(queryDesc, direction, count);
#endif
            }
            else
            {
#if ANKUS_PG15 || ANKUS_PG16 || ANKUS_PG17
                NativeMethods.standard_ExecutorRun(queryDesc, direction, count, executeOnce);
#else
                NativeMethods.standard_ExecutorRun(queryDesc, direction, count);
#endif
            }

            failed = false;
        }
        finally
        {
            if (starting)
            {
                SequenceRangeGuard.StartedExpressions();
            }

            // A SELECT run to its end draws no more, though its portal stays open until the client's next command.
            if (!settled)
            {
                SequenceRangeGuard.LeaveRun((nint)queryDesc, toClient, noted, failed, count == 0 && queryDesc->operation == CmdType.CMD_SELECT &&
                    queryDesc->plannedstmt is not null && !queryDesc->plannedstmt->hasModifyingCTE);
            }
        }
    }

    private static void WorfExecutorFinish(QueryDesc* queryDesc)
    {
        if (s_standingAside || !SequenceRangeGuard.Follows((nint)queryDesc))
        {
            if (!s_nextExecutorFinishHook.IsNull)
            {
                s_nextExecutorFinishHook.Invoke(queryDesc);
            }
            else
            {
                NativeMethods.standard_ExecutorFinish(queryDesc);
            }

            return;
        }

        // A data-modifying WITH that the statement didn't read to its end writes the rest of its rows as it finishes.
        bool settled = SequenceRangeGuard.RunsSettled((nint)queryDesc);
        bool starting = !settled && SequenceRangeGuard.StartingRun(queryDesc);
        bool noted = !settled && SequenceRangeGuard.EnterRun((nint)queryDesc, false);
        bool failed = true;
        try
        {
            if (!s_nextExecutorFinishHook.IsNull)
            {
                s_nextExecutorFinishHook.Invoke(queryDesc);
            }
            else
            {
                NativeMethods.standard_ExecutorFinish(queryDesc);
            }

            failed = false;
        }
        finally
        {
            if (starting)
            {
                SequenceRangeGuard.StartedExpressions();
            }

            if (!settled)
            {
                SequenceRangeGuard.LeaveRun((nint)queryDesc, false, noted, failed, false);
            }
        }
    }

    private static void WorfExecutorEnd(QueryDesc* queryDesc)
    {
        if (!s_standingAside && SequenceRangeGuard.Unfollow((nint)queryDesc))
        {
            SequenceRangeGuard.EndStatement(queryDesc);
            TakeFmgrCheckOut();
        }

        if (!s_nextExecutorEndHook.IsNull)
        {
            s_nextExecutorEndHook.Invoke(queryDesc);
        }
        else
        {
            NativeMethods.standard_ExecutorEnd(queryDesc);
        }
    }

    /// <summary>
    /// Notes the start of a single-user server, where worf's supervisor doesn't run, as its first statement runs, past
    /// recovery and before the statement writes, so that a restore that starts in single-user mode, writes, and starts
    /// again past the positions its neighbors heard of shows in the starts its messages report.
    /// </summary>
    private static void NoteSingleUserStart()
    {
        if (s_singleUserStartNoted)
        {
            return;
        }

        // A backend under a postmaster notes nothing, which it asks once: each read of PostgreSQL's globals through
        // Ankus costs 145 instructions.
        s_singleUserStartNoted = true;
        if (!NativeGlobals.IsUnderPostmaster)
        {
            _ = SequenceRangeHeard.NoteStart();
        }
    }

    /// <summary>
    /// Notes a function about to run or be inlined, asking for the fmgr hook only as the next hook does.
    /// </summary>
    private static bool WorfNeedsFmgrHook(uint fnOid)
    {
        if (s_standingAside)
        {
            return !s_nextNeedsFmgrHook.IsNull && s_nextNeedsFmgrHook.Invoke(fnOid);
        }

        if (SequenceRangeGuard.ReadingHookedCall)
        {
            return true;
        }

        // PostgreSQL asks about a built-in function only as it compiles a call of it with JIT.
        if (fnOid == NextvalOid && SequenceRangeGuard.HooksCompiledCall())
        {
            return true;
        }

        TemporaryObjectUse.NoteFunctionUse(fnOid);
        bool hooked = SequenceRangeGuard.HooksGuard(fnOid) || SequenceRangeGuard.HooksTrigger(fnOid);
        return (!s_nextNeedsFmgrHook.IsNull && s_nextNeedsFmgrHook.Invoke(fnOid)) || hooked;
    }

    /// <summary>
    /// Runs as a function the fmgr hook check asked for the hook for starts, ends or fails, passing it on to the next
    /// hook, which asked for it for its own functions.
    /// </summary>
    private static void WorfFmgrHook(FmgrHookEventType @event, FmgrInfo* flinfo, ulong* @private)
    {
        if (!s_nextFmgrHook.IsNull)
        {
            s_nextFmgrHook.Invoke(@event, flinfo, @private);
        }

        // The guard's trigger function runs through HookedTrigger, which checks the row itself.
        if (SequenceRangeGuard.IsGuardFunction(flinfo->fn_oid))
        {
            if (@event == FmgrHookEventType.FHET_START)
            {
                s_hookedTrigger = ((nint)flinfo, (nint)flinfo->fn_addr.DangerousGetAddress());
                flinfo->fn_addr = new PGFunction((void*)s_hookedTriggerAddress);
            }
            else if (s_hookedTrigger.Function == (nint)flinfo)
            {
                flinfo->fn_addr = new PGFunction((void*)s_hookedTrigger.Address);
                s_hookedTrigger = default;
            }
        }
        else if (@event == FmgrHookEventType.FHET_START)
        {
            SequenceRangeGuard.StartingTrigger(flinfo->fn_oid);
        }
    }

    /// <summary>
    /// Gets whether the fmgr hook counts the draws of the calls of nextval that go through it.
    /// </summary>
    internal static bool CountsDraws { get; private set; }

    // The fmgr hook where no other library has one. PostgreSQL calls it straight, not through Ankus, which costs a
    // call far more than a draw takes, so it may call nothing of PostgreSQL's and let no exception out: an error
    // PostgreSQL raised would leave this frame behind. A call of nextval is the guard's. Any other function the hook
    // check asked for is a trigger function, which runs through HookedTrigger in its place, where worf may call
    // PostgreSQL; a function that goes through the hook for its own settings or owner goes on as it is.
    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static void WorfDrawHook(FmgrHookEventType @event, FmgrInfo* flinfo, ulong* @private)
    {
        try
        {
            if (flinfo->fn_oid == NextvalOid)
            {
                if (@event == FmgrHookEventType.FHET_START)
                {
                    SequenceRangeGuard.DrawStarting(flinfo, @private);
                }
                else
                {
                    SequenceRangeGuard.DrawEnded(flinfo);
                }
            }
            else if (@event == FmgrHookEventType.FHET_START)
            {
                if (SequenceRangeGuard.WatchesTrigger(flinfo->fn_oid))
                {
                    s_hookedTrigger = ((nint)flinfo, (nint)flinfo->fn_addr.DangerousGetAddress());
                    flinfo->fn_addr = new PGFunction((void*)s_hookedTriggerAddress);
                }
            }
            else if (s_hookedTrigger.Function == (nint)flinfo)
            {
                flinfo->fn_addr = new PGFunction((void*)s_hookedTrigger.Address);
                s_hookedTrigger = default;
            }
        }
        catch (Exception failure) when (failure is NullReferenceException or InvalidOperationException or ArgumentException or
            IndexOutOfRangeException or KeyNotFoundException)
        {
            // Nothing above throws unless worf's own state is wrong. The next statement that starts reports it.
            s_hookFailure ??= failure;
        }
    }

    private static (nint Function, nint Address) s_hookedTrigger;
    private static nint s_hookedTriggerAddress;
    private static Exception? s_hookFailure;

    /// <summary>
    /// Notes a failure of worf's own in code PostgreSQL calls straight, which lets no exception out, for the next
    /// statement that starts to report.
    /// </summary>
    /// <param name="failure">The failure.</param>
    internal static void NoteHookFailure(Exception failure) => s_hookFailure ??= failure;

    [PgNativeCallback(nameof(HookedTrigger))]
    private static partial PGFunction HookedTriggerCallback { get; }

    // Runs a trigger function the fmgr hook watches, in its place, after the guard's check as it starts.
    private static ulong HookedTrigger(FunctionCallInfoBaseData* fcinfo)
    {
        (nint function, nint address) = s_hookedTrigger;
        if (function != (nint)fcinfo->flinfo)
        {
            throw new InvalidOperationException("worf's fmgr hook lost the function it replaced.");
        }

        s_hookedTrigger = default;
        fcinfo->flinfo->fn_addr = new PGFunction((void*)address);

        // The guard's own trigger function checks the row here, as PostgreSQL holds it, and returns no row, as a
        // trigger that fires after the write does, or the row as it is, as one that fires before the write and
        // leaves it does.
        if (SequenceRangeGuard.IsGuardFunction(fcinfo->flinfo->fn_oid))
        {
            return SequenceRangeGuard.GuardRow(fcinfo);
        }

        SequenceRangeGuard.StartingTrigger(fcinfo->flinfo->fn_oid);
        return new PGFunction((void*)address).Invoke(fcinfo);
    }

    // Whether a DROP statement drops worf itself, as DROP EXTENSION worf does, or its schema, which takes worf with it,
    // and whether the role running it owns what it drops of those, as PostgreSQL requires.
    private static bool DropsWorf(DropStmt* drop, out bool owner)
    {
        owner = false;
        if (drop->removeType is not (ObjectType.OBJECT_EXTENSION or ObjectType.OBJECT_SCHEMA) || drop->objects is null)
        {
            return false;
        }

        bool extension = drop->removeType == ObjectType.OBJECT_EXTENSION;
        uint worf = extension ? NativeMethods.get_extension_oid(Worf.PStrDup(Worf.ExtensionName), true)
            : NativeMethods.get_namespace_oid(Worf.PStrDup(Worf.ExtensionName), true);
        for (int i = 0; worf != 0 && i < drop->objects->length; i++)
        {
            RelationData* rel = null;
            if (NativeMethods.get_object_address(drop->removeType, (Node*)drop->objects->elements[i].ptr_value, &rel,
                (int)PgLockMode.AccessShare, true).objectId == worf)
            {
                owner = Worf.ReadScalar<bool>(extension
                    ? "SELECT pg_catalog.pg_has_role(extowner, 'USAGE') FROM pg_catalog.pg_extension WHERE oid = $1"
                    : "SELECT pg_catalog.pg_has_role(nspowner, 'USAGE') FROM pg_catalog.pg_namespace WHERE oid = $1", SpiParameter.Create(worf));
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Gets the key of the lock worf's drop holds for its transaction, 'Worf' as an integer, with its id.
    /// </summary>
    internal const int WorfDropLockKey = 1466921574;

    /// <summary>
    /// Gets the id of the lock worf's drop holds for its transaction.
    /// </summary>
    internal const int WorfDropLockId = 1;

    // Takes the locks worf's drop needs, on worf's tables and, with the guard's triggers, the tables whose triggers it
    // drops, all at once or none: it takes each it can at once, and while one is held, lets those it took go, waits for
    // that one as for a lock, and tries again, so that it never holds some while it waits for another, which a
    // transaction that holds that one may then wait for, whatever order the transaction took its own in.
    private static void LockForWorfDrop(bool triggers)
    {
        // The drop says it's under way first, so that statements waiting for a block, which hold the tables it waits for,
        // stop waiting rather than hold it up.
        SequenceRangeGuard.TakeWorfDropLock(triggers);
        List<uint> relids = [.. Elevated.Run(() => Worf.Read("""
            SELECT c.oid FROM pg_catalog.pg_depend d JOIN pg_catalog.pg_class c ON c.oid = d.objid
                JOIN pg_catalog.pg_extension e ON e.oid = d.refobjid AND e.extname = 'worf'
            WHERE d.classid = 'pg_catalog.pg_class'::pg_catalog.regclass AND d.refclassid = 'pg_catalog.pg_extension'::pg_catalog.regclass
                AND d.deptype = 'e'
            UNION
            SELECT t.tgrelid FROM pg_catalog.pg_trigger t
                JOIN pg_catalog.pg_depend d ON d.classid = 'pg_catalog.pg_proc'::pg_catalog.regclass AND d.objid = t.tgfoid
                    AND d.refclassid = 'pg_catalog.pg_extension'::pg_catalog.regclass AND d.deptype = 'e'
                JOIN pg_catalog.pg_extension e ON e.oid = d.refobjid AND e.extname = 'worf'
            WHERE $1
            ORDER BY 1
            """, 0, SpiParameter.Create(triggers))).Select(static row => row.Get<uint>(0))];
        while (true)
        {
            uint busy = 0;
            try
            {
                PgTransaction.RunInSubtransaction(() =>
                {
                    foreach (uint relid in relids)
                    {
                        if (!NativeMethods.ConditionalLockRelationOid(relid, (int)PgLockMode.AccessExclusive))
                        {
                            busy = relid;
                            throw new PgException(LockWaited, "a table is held");
                        }
                    }
                });
                return;
            }
            catch (PgException held) when (held.SqlState == LockWaited)
            {
                WaitForTable(busy);
            }
        }
    }

    // Waits for a table worf's drop needs, held by another transaction, as for a lock, and lets it go again. It waits a
    // tenth of a second at a time, so that a worker that queues behind it for the table, as one that holds another table
    // the drop needs may, waits no longer than that, and the drop tries all the tables again.
    private static void WaitForTable(uint relid)
    {
        int nestLevel = NativeMethods.NewGUCNestLevel();
        WorfLocks.SetAtNestLevel("lock_timeout", "100");
        try
        {
            PgTransaction.RunInSubtransaction(() =>
            {
                NativeMethods.LockRelationOid(relid, (int)PgLockMode.AccessExclusive);
                throw new PgException(LockWaited, "the table is free");
            });
        }
        catch (PgException free) when (free.SqlState is LockWaited or LockNotAvailable)
        {
            PgInterrupts.Check();
        }
        finally
        {
            NativeMethods.AtEOXact_GUC(true, nestLevel);
        }
    }

    private const string LockNotAvailable = "55P03";

    // Widens, as worf is dropped, the bounds of each sequence it manages whose values no other node was ever given, out
    // to the end of the values the sequence's range spanned, as past its position they are this node's own; and warns
    // of each other one, which keeps the bounds of the block this node draws from, so that it issues no value another
    // node may hold.
    private static void KeepOrWidenBounds()
    {
        foreach (WorfRow row in Elevated.Run(() => Worf.Read("""
            SELECT r.seqoid::pg_catalog.oid, r.seqoid::pg_catalog.regclass::pg_catalog.text, s.seqmin, s.seqmax, s.seqincrement > 0, r.root_end,
                r.owner_node = l.node_id
                    AND NOT EXISTS (SELECT 1 FROM worf.sequence_range_grant g WHERE g.seqoid = r.seqoid AND g.grantee_id <> l.node_id AND g.kind <> 'x')
                    AND NOT EXISTS (SELECT 1 FROM worf.sequence_range_node n WHERE n.seqoid = r.seqoid AND n.node_id <> l.node_id)
            FROM worf.sequence_range r JOIN pg_catalog.pg_sequence s ON s.seqrelid = r.seqoid CROSS JOIN worf.local_node l
            ORDER BY 2
            """, 0)))
        {
            string name = row.Get<string>(1);
            long min = row.Get<long>(2);
            long max = row.Get<long>(3);
            if (row.Get<bool>(6))
            {
                bool ascending = row.Get<bool>(4);
                long end = row.Get<long>(5);
                _ = Elevated.Run(() => Worf.Execute(
                    ascending ? "UPDATE pg_catalog.pg_sequence SET seqmax = greatest(seqmax, $2) WHERE seqrelid = $1"
                        : "UPDATE pg_catalog.pg_sequence SET seqmin = least(seqmin, $2) WHERE seqrelid = $1",
                    SpiParameter.Create(row.Get<uint>(0)), SpiParameter.Create(end)));
                WorfLog.Log($"sequence {name} goes on to {end}, as no other node was given any of its values");
                continue;
            }

            WorfLog.Warning(new PgDiagnostic($"sequence {name} keeps its bounds, {min} to {max}, those of this node's block")
            {
                Detail = "worf's sequence ranges gave this node's block of the sequence's values to it alone; past it, the sequence would issue values other nodes may hold.",
                Hint = "Once no other node draws from the sequence's values, widen its bounds with ALTER SEQUENCE.",
            });
        }

        unsafe
        {
            NativeMethods.CommandCounterIncrement();
        }
    }

    // Refuses worf's drop on a node that provides subscriptions: the walsenders that serve them read worf's tables as they
    // decode changes, those made before the drop too, and can't once the drop has removed them, nor serve the
    // subscriptions after it, whose slots would then keep WAL for nothing.
    private static void RefuseDropWhileProviding()
    {
        if (!NativeGlobals.IsBinaryUpgrade &&
            Elevated.Run(() => Worf.ReadScalar<string?>("""
                SELECT pg_catalog.string_agg(pg_catalog.quote_ident(slot_name::pg_catalog.text), ', ' ORDER BY slot_name)
                FROM pg_catalog.pg_replication_slots WHERE plugin = 'worf' AND database = pg_catalog.current_database()
                """)) is string slots)
        {
            throw new PgException("55006", "worf can't be dropped while this node provides subscriptions",
                detail: $"Replication slots {slots} stream this database's changes to worf's subscribers.",
                hint: "Drop those subscriptions on their subscribers, which drops their slots, or drop the slots with pg_drop_replication_slot, which gives up the changes their subscribers haven't received.");
        }
    }

    private static void CheckWrite(RangeVar* relation, PgLockMode lockmode, RangeVarGetRelidCallback callback)
    {
        uint relid = relation is null ? 0 : NativeMethods.RangeVarGetRelidExtended(relation, (int)lockmode, RangeVarMissingOk, callback, null);
        if (relid == 0)
        {
            return;
        }

        // TRUNCATE without ONLY empties the tables under the table too, which it locks as PostgreSQL will.
        List<uint> tables = [relid];
        if (lockmode == PgLockMode.AccessExclusive && relation->inh)
        {
            List* inheritors = NativeMethods.find_all_inheritors(relid, (int)lockmode, null);
            for (int i = 0; inheritors is not null && i < inheritors->length; i++)
            {
                tables.Add(inheritors->elements[i].oid_value);
            }
        }

        DdlLock.CheckWrite(tables);
    }

    /// <summary>
    /// Fails a TRUNCATE of a table the user may not truncate before the table is locked, as PostgreSQL does, so that
    /// it doesn't queue for the lock ahead of others.
    /// </summary>
    private static void CheckTruncatePrivilege(RangeVar* relation, uint relId, uint oldRelId, void* arg)
    {
        if (relId != 0 && NativeMethods.pg_class_aclcheck(relId, NativeMethods.GetUserId(), AclTruncate) != AclResult.ACLCHECK_OK)
        {
            NativeMethods.aclcheck_error(AclResult.ACLCHECK_NO_PRIV, NativeMethods.get_relkind_objtype(NativeMethods.get_rel_relkind(relId)),
                relation->relname);
        }
    }

    /// <summary>
    /// Records a column dropped from a table, so that apply ignores it in rows from nodes that drop it later, and
    /// forgets a dropped table's columns.
    /// </summary>
    /// <param name="relid">The table.</param>
    /// <param name="attnum">The column's number, or zero for the whole table.</param>
    private static void RecordDroppedColumn(uint relid, int attnum)
    {
        // Only tables replicate rows, and a temporary table's columns are its session's.
        sbyte relkind = NativeMethods.get_rel_relkind(relid);
        if (relkind is not ((sbyte)'r' or (sbyte)'p') || NativeMethods.get_rel_persistence(relid) == (sbyte)'t' || !HasDroppedColumnTable())
        {
            return;
        }

        if (attnum == 0)
        {
            ForgetDroppedColumns(relid);
            return;
        }

        sbyte* attname = NativeMethods.get_attname(relid, (short)attnum, true);
        if (attnum > 0 && attname is not null)
        {
            string column = Worf.FromServer(attname);
            // worf's catalog is its own, whoever drops the column.
            Elevated.Run(() => _ = Worf.Execute("""
                INSERT INTO worf.dropped_column VALUES ($1, $2::name, $3) ON CONFLICT (relid, attname) DO UPDATE SET attnum = excluded.attnum
                """, SpiParameter.Create(relid), SpiParameter.Create(column), SpiParameter.Create((short)attnum)));
        }
    }

    /// <summary>
    /// Forgets the dropped columns recorded for a table.
    /// </summary>
    private static void ForgetDroppedColumns(uint relid)
        => Elevated.Run(() => _ = Worf.Execute("DELETE FROM worf.dropped_column WHERE relid = $1", SpiParameter.Create(relid)));

    /// <summary>
    /// Checks whether this database has worf's table of dropped columns, as it doesn't before worf is installed.
    /// </summary>
    private static bool HasDroppedColumnTable()
    {
        uint nspoid = NativeMethods.get_namespace_oid(Worf.PStrDup(Worf.ExtensionName), true);
        return nspoid != 0 && NativeMethods.get_relname_relid(Worf.PStrDup("dropped_column"), nspoid) != 0;
    }

    /// <summary>
    /// Appends a string as a JSON string, as <c>escape_json</c> does.
    /// </summary>
    /// <param name="buf">The JSON being built.</param>
    /// <param name="str">The string.</param>
    internal static void EscapeJson(StringBuilder buf, string str)
    {
        buf.Append('"');
        foreach (char c in str)
        {
            switch (c)
            {
                case '\b':
                    buf.Append("\\b");
                    break;
                case '\f':
                    buf.Append("\\f");
                    break;
                case '\n':
                    buf.Append("\\n");
                    break;
                case '\r':
                    buf.Append("\\r");
                    break;
                case '\t':
                    buf.Append("\\t");
                    break;
                case '"':
                    buf.Append("\\\"");
                    break;
                case '\\':
                    buf.Append("\\\\");
                    break;
                default:
                    if (c < ' ')
                    {
                        buf.Append(CultureInfo.InvariantCulture, $"\\u{(int)c:x4}");
                    }
                    else
                    {
                        buf.Append(c);
                    }

                    break;
            }
        }

        buf.Append('"');
    }
}
