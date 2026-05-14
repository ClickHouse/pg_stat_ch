// pg_stat_ch executor hooks implementation

#include <sys/resource.h>

#include "postgres.h"

#include "access/parallel.h"
#include "common/ip.h"
#include "common/pg_prng.h"
#include "executor/executor.h"
#include "executor/instrument.h"
#include "jit/jit.h"
#include "libpq/auth.h"
#include "libpq/libpq-be.h"
#include "miscadmin.h"
#include "nodes/queryjumble.h"
#include "parser/analyze.h"
#include "postmaster/bgworker.h"
#include "storage/proc.h"
#include "tcop/utility.h"
#include "utils/elog.h"
#include "utils/guc.h"
#include "utils/timestamp.h"

#include "compat.h"
#include "config/guc.h"
#include "hooks/hooks.h"
#include "hooks/query_normalize.h"
#include "hooks/query_normalize_state.h"
#include "hooks/string_utils.h"
#include "queue/event.h"
#include "queue/local_batch.h"
#include "queue/psch_dsa.h"
#include "queue/shmem.h"

// Previous hook values for chaining
static post_parse_analyze_hook_type prev_post_parse_analyze = NULL;
static ExecutorStart_hook_type prev_executor_start = NULL;
static ExecutorRun_hook_type prev_executor_run = NULL;
static ExecutorFinish_hook_type prev_executor_finish = NULL;
static ExecutorEnd_hook_type prev_executor_end = NULL;
static ProcessUtility_hook_type prev_process_utility = NULL;
static emit_log_hook_type prev_emit_log_hook = NULL;
static ClientAuthentication_hook_type prev_client_authentication = NULL;

// nesting_level is the slot index of the currently-active frame: it moves
// only where frames move (PschExecutorStart++ / PschExecutorEnd--, and the
// same pair inside PschProcessUtility around its body).  Run/Finish do not
// touch it.  Tying push to the same point as the increment means every
// reader knows exactly what each slot represents — no offset
// reinterpretation by phase.
//
// nesting_level == -1 is the resting state (no query active).  Push
// increments before writing; pop reads before decrementing.  A negative
// nesting_level doubles as the "no active query" check used by
// TopQueryFrame/PopQueryFrame.
//
// parent_query_id is captured into the frame at push time, so any reader
// fetches frame->parent_query_id directly regardless of whether it's at an
// emit hook or inside the body via CaptureLogEvent.  The top of the stack
// is uniformly slot[nesting_level].
//
// PSCH_MAX_NESTING_DEPTH is a small fixed cap.  Frames at greater depth are
// not written; the corresponding emit at that depth falls back to zero CPU
// and parent_query_id 0.  PL/pgSQL recursion is capped well below 16 by
// PostgreSQL's max_stack_depth, so the cap is defensive against runaway
// recursion rather than a normal-case constraint.
#define PSCH_MAX_NESTING_DEPTH 16
typedef struct PschQueryFrame {
  uint64 queryid;
  uint64 parent_query_id;  // captured from the previous top at push time
  struct rusage rusage_start;
  TimestampTz query_start_ts;
} PschQueryFrame;
static PschQueryFrame query_stack[PSCH_MAX_NESTING_DEPTH];
static int nesting_level = -1;

// Deadlock prevention for emit_log_hook
static bool disable_error_capture = false;

// System initialization flag - set after hooks are installed and shmem is ready
static bool system_init = false;

// Session-local registry of parse-time query text looked up later by
// ExecutorEnd or ProcessUtility, plus client address, which never changes
// within a session. Bgworker resolves database and user names from oids
typedef struct PschBackendState {
  bool client_addr_cached;
  char client_addr[PSCH_MAX_CLIENT_ADDR_LEN];
  uint8 client_addr_len;
  PschNormalizedQueryCache normalize_cache;
} PschBackendState;
static PschBackendState backend_state = {0};

static PschCmdType ConvertCmdType(CmdType cmd) {
  switch (cmd) {
    case CMD_SELECT:
      return PSCH_CMD_SELECT;
    case CMD_UPDATE:
      return PSCH_CMD_UPDATE;
    case CMD_INSERT:
      return PSCH_CMD_INSERT;
    case CMD_DELETE:
      return PSCH_CMD_DELETE;
    case CMD_MERGE:
      return PSCH_CMD_MERGE;
    case CMD_UTILITY:
      return PSCH_CMD_UTILITY;
    case CMD_NOTHING:
      return PSCH_CMD_NOTHING;
    default:
      return PSCH_CMD_UNKNOWN;
  }
}

static int64 TimeDiffMicrosec(struct timeval end, struct timeval start) {
  return ((int64)(end.tv_sec - start.tv_sec) * 1000000LL) + (int64)(end.tv_usec - start.tv_usec);
}

// Unpack SQLSTATE code from PostgreSQL's packed format to 5 unterminated chars
static void UnpackSqlState(int sql_state, char* buf) {
  for (int i = 0; i < 5; i++) {
    buf[i] = PGUNSIXBIT(sql_state);
    sql_state >>= 6;
  }
}

// The application_name GUC is the authoritative live value (the beentry's
// st_appname is populated from it, never the other way around).
static int GetApplicationName(char* buf) {
  return (int)(PschCopyTrimmed(buf, PSCH_MAX_APP_NAME_LEN, application_name));
}

static int GetClientAddress(char* buf, int buf_size) {
  // MyProcPort->raddr is what pgstat_bestart copies into the beentry's
  // st_clientaddr; it is immutable for the life of the session. NULL in
  // background/aux processes, which have no client connection.
  if (MyProcPort == NULL) {
    return 0;
  }

  char remote_host[NI_MAXHOST] = {0};

  int ret = pg_getnameinfo_all(&MyProcPort->raddr.addr, MyProcPort->raddr.salen, remote_host,
                               sizeof(remote_host), NULL, 0, NI_NUMERICHOST | NI_NUMERICSERV);

  if (ret != 0 || remote_host[0] == '\0') {
    return 0;
  }

  // Handle local connections
  if (strcmp(remote_host, "[local]") == 0) {
    return PschCopyName(buf, buf_size, "127.0.0.1");
  }

  return PschCopyName(buf, buf_size, remote_host);
}

// Check whether an event should be captured based on duration thresholds
// and sampling rate. Queries at or above min_duration_us are always captured;
// faster queries are randomly sampled at the configured rate.
static bool ShouldSampleEvent(uint64 duration_us) {
  if (psch_min_duration_us == 0 && psch_sample_rate >= 1.0) {
    return true;
  }
  if (duration_us >= (uint64)(psch_min_duration_us)) {
    return true;
  }
  if (psch_sample_rate <= 0.0) {
    return false;
  }
  if (psch_sample_rate >= 1.0) {
    return true;
  }
  return pg_prng_double(&pg_global_prng_state) < psch_sample_rate;
}

static void CopyBufferUsage(PschEvent* event, const BufferUsage* buf) {
  event->shared_blks_hit = buf->shared_blks_hit;
  event->shared_blks_read = buf->shared_blks_read;
  event->shared_blks_dirtied = buf->shared_blks_dirtied;
  event->shared_blks_written = buf->shared_blks_written;
  event->local_blks_hit = buf->local_blks_hit;
  event->local_blks_read = buf->local_blks_read;
  event->local_blks_dirtied = buf->local_blks_dirtied;
  event->local_blks_written = buf->local_blks_written;
  event->temp_blks_read = buf->temp_blks_read;
  event->temp_blks_written = buf->temp_blks_written;
}

// Copy I/O timing to event (version-aware)
static void CopyIoTiming(PschEvent* event, const BufferUsage* buf) {
#if PG_VERSION_NUM >= 170000
  event->shared_blk_read_time_us = INSTR_TIME_GET_MICROSEC(buf->shared_blk_read_time);
  event->shared_blk_write_time_us = INSTR_TIME_GET_MICROSEC(buf->shared_blk_write_time);
  event->local_blk_read_time_us = INSTR_TIME_GET_MICROSEC(buf->local_blk_read_time);
  event->local_blk_write_time_us = INSTR_TIME_GET_MICROSEC(buf->local_blk_write_time);
#else
  // PG16 and earlier: blk_read_time/blk_write_time (no local block timing)
  event->shared_blk_read_time_us = INSTR_TIME_GET_MICROSEC(buf->blk_read_time);
  event->shared_blk_write_time_us = INSTR_TIME_GET_MICROSEC(buf->blk_write_time);
#endif
  event->temp_blk_read_time_us = INSTR_TIME_GET_MICROSEC(buf->temp_blk_read_time);
  event->temp_blk_write_time_us = INSTR_TIME_GET_MICROSEC(buf->temp_blk_write_time);
}

static void CopyWalUsage(PschEvent* event, const WalUsage* wal) {
  event->wal_records = wal->wal_records;
  event->wal_fpi = wal->wal_fpi;
  event->wal_bytes = wal->wal_bytes;
}

// Initialize PschEvent by zeroing only the fixed-size prefix instead of the full
// struct (~4.5KB).  After the field reorder in event.h, everything before
// err_message is fixed-size, so one memset covers the numeric fields, names,
// client context, and stored lengths. Text buffers are read by length alone.
static void InitEventPartial(PschEvent* event) {
  const size_t fixed_prefix_size = offsetof(PschEvent, err_message);
  memset(event, 0, fixed_prefix_size);
}

// No catalog access or allocation, so safe inside emit_log_hook
static void CopySessionContext(PschEvent* event) {
  if (!backend_state.client_addr_cached) {
    backend_state.client_addr_len =
        (uint8)(GetClientAddress(backend_state.client_addr, sizeof(backend_state.client_addr)));
    backend_state.client_addr_cached = true;
  }
  memcpy(event->client_addr, backend_state.client_addr, backend_state.client_addr_len);
  event->client_addr_len = backend_state.client_addr_len;
  event->application_name_len = (uint8)(GetApplicationName(event->application_name));
}

static void InitBaseEvent(PschEvent* event, TimestampTz ts_start, uint64 parent_query_id,
                          PschCmdType cmd_type) {
  InitEventPartial(event);
  event->ts_start = ts_start;
  event->dbid = MyDatabaseId;
  event->userid = GetUserId();
  event->pid = MyProcPid;
  event->parent_query_id = parent_query_id;
  event->cmd_type = cmd_type;
  CopySessionContext(event);
}

// Push a frame for the about-to-execute query, returning the frame pointer
// (NULL if depth has exceeded the cap — we still bump nesting_level so the
// matching pop balances).  parent_query_id is captured here from the
// previous top, so every later reader fetches it directly from the frame
// without reinterpreting slot offsets.
static PschQueryFrame* PushQueryFrame(uint64 queryid) {
  nesting_level++;
  if (nesting_level >= PSCH_MAX_NESTING_DEPTH) {
    // Runaway nesting — log once per overflowing push so it's visible if it
    // happens in practice, but stay non-fatal so the query itself still
    // runs.  The pop on this push is still balanced (nesting_level keeps
    // incrementing past the cap).
    elog(WARNING,
         "pg_stat_ch: query nesting depth %d exceeds cap %d; CPU and "
         "parent_query_id telemetry will be missing for this frame",
         nesting_level, PSCH_MAX_NESTING_DEPTH);
    return NULL;
  }
  PschQueryFrame* frame = &query_stack[nesting_level];
  frame->queryid = queryid;
  frame->parent_query_id = (nesting_level > 0) ? query_stack[nesting_level - 1].queryid : 0;
  frame->query_start_ts = GetCurrentTimestamp();
  getrusage(RUSAGE_SELF, &frame->rusage_start);
  return frame;
}

// Return a pointer to the top frame (the currently-active query) without
// changing depth.  NULL if the stack is empty or depth is past the cap.
static const PschQueryFrame* TopQueryFrame(void) {
  if (nesting_level < 0 || nesting_level >= PSCH_MAX_NESTING_DEPTH) {
    return NULL;
  }
  return &query_stack[nesting_level];
}

// Pop the top frame and return its still-valid data (slots are never zeroed
// — next push at the same depth overwrites).  NULL if the stack was empty
// or its matching push had been past the cap.
static const PschQueryFrame* PopQueryFrame(void) {
  if (nesting_level < 0) {
    return NULL;
  }
  int top = nesting_level;
  nesting_level--;
  if (top >= PSCH_MAX_NESTING_DEPTH) {
    return NULL;
  }
  return &query_stack[top];
}

// Copy query text into the event buffer from the parse-time LRU cache.
//
// We only export text that was stashed during post_parse_analyze_hook:
// - constant-bearing statements export normalized text
// - constant-free statements export the unchanged statement slice
// - on a cache miss, query text is left empty instead of falling back to
//   raw SQL at execution time
static void CopyQueryText(PschEvent* event, uint64 query_id) {
  PschLookupNormalizedQuery(&backend_state.normalize_cache, query_id, event->query,
                            sizeof(event->query), &event->query_len);
}

// Copy JIT instrumentation to event
static void CopyJitInstrumentation(PschEvent* event, QueryDesc* query_desc) {
  if (query_desc->estate->es_jit != NULL) {
    JitInstrumentation* jit = &query_desc->estate->es_jit->instr;
    event->jit_functions = (int32)(jit->created_functions);
    event->jit_generation_time_us = (int32)(INSTR_TIME_GET_MICROSEC(jit->generation_counter));
    event->jit_inlining_time_us = (int32)(INSTR_TIME_GET_MICROSEC(jit->inlining_counter));
    event->jit_optimization_time_us = (int32)(INSTR_TIME_GET_MICROSEC(jit->optimization_counter));
    event->jit_emission_time_us = (int32)(INSTR_TIME_GET_MICROSEC(jit->emission_counter));
#if PG_VERSION_NUM >= 170000
    event->jit_deform_time_us = (int32)(INSTR_TIME_GET_MICROSEC(jit->deform_counter));
#endif
  }
}

// Copy parallel worker info to event (PG18+)
static void CopyParallelWorkerInfo(PschEvent* event pg_attribute_unused(),
                                   QueryDesc* query_desc pg_attribute_unused()) {
#if PG_VERSION_NUM >= 180000
  if (query_desc->estate != NULL) {
    event->parallel_workers_planned = (int16)(query_desc->estate->es_parallel_workers_to_launch);
    event->parallel_workers_launched = (int16)(query_desc->estate->es_parallel_workers_launched);
  }
#endif
}

static uint64 QueryDurationUs(QueryDesc* query_desc, TimestampTz start_ts) {
  Instrumentation* instr = PschQueryInstr(query_desc);
  if (instr == NULL) {
    return (uint64)(GetCurrentTimestamp() - start_ts);
  }
#if PG_VERSION_NUM >= 190000
  return (uint64)(INSTR_TIME_GET_MICROSEC(instr->total));
#else
  return (uint64)(instr->total * 1000000.0);
#endif
}

static void BuildEventFromQueryDesc(QueryDesc* query_desc, PschEvent* event, TimestampTz start_ts,
                                    uint64 parent_query_id, int64 cpu_user_us, int64 cpu_sys_us) {
  InitBaseEvent(event, start_ts, parent_query_id, ConvertCmdType(query_desc->operation));
  event->queryid = query_desc->plannedstmt->queryId;
  // Match pg_stat_statements row counts across cursor fetches.
  event->rows = query_desc->estate->es_total_processed;
  event->cpu_user_time_us = cpu_user_us;
  event->cpu_sys_time_us = cpu_sys_us;

  // Instrumentation data (duration, buffer, WAL)
  event->duration_us = QueryDurationUs(query_desc, start_ts);
  Instrumentation* instr = PschQueryInstr(query_desc);
  if (instr != NULL) {
    CopyBufferUsage(event, &instr->bufusage);
    CopyIoTiming(event, &instr->bufusage);
    CopyWalUsage(event, &instr->walusage);
  }

  CopyJitInstrumentation(event, query_desc);
  CopyParallelWorkerInfo(event, query_desc);
  CopyQueryText(event, query_desc->plannedstmt->queryId);
}

// Work that may allocate or throw, so must stay out of emit_log_hook. Also
// clears capture guard left set by an error escaping capture
static void AtSafePoint(void) {
  disable_error_capture = false;
  PschDsaAttach();
  PschLocalBatchInit();
}

// Gives errors from a session's first statement strings, since emit_log_hook
// can't attach DSA itself
static void PschClientAuthentication(Port* port, int status) {
  if (prev_client_authentication != NULL) {
    prev_client_authentication(port, status);
  }
  // Ignore pg_stat_ch.enabled, which may be turned on by reload before first statement
  if (status != STATUS_OK) {
    return;
  }
  PschDsaAttach();
  PschLocalBatchInit();
}

// post_parse_analyze_hook — decide query text at parse time.
// The JumbleState (with constant locations) is only available here, so we
// must generate any normalized form now and stash the final exported text for
// ExecutorEnd.
static void PschPostParseAnalyze(ParseState* pstate, Query* query, PschJumbleState* jstate) {
  if (prev_post_parse_analyze != NULL) {
    prev_post_parse_analyze(pstate, query, jstate);
  }

  if (!psch_enabled || IsParallelWorker()) {
    return;
  }
  AtSafePoint();

  // Nothing to cache without a queryId (the executor/utility paths also skip
  // queryId == 0, so there is no consumer for this text).
  if (query->queryId == UINT64CONST(0)) {
    return;
  }

  const char* query_text = pstate->p_sourcetext;
  int query_loc = query->stmt_location;
  int query_len = query->stmt_len;

  // CleanQuerytext slices a multi-statement source string down to the current
  // statement before we either normalize literals or store the unchanged text.
  query_text = CleanQuerytext(query_text, &query_loc, &query_len);

  // PschRememberNormalizedQuery copies into the cache's own long-lived context,
  // so normalized text can be allocated in the short-lived query context
  if (jstate != NULL && jstate->clocations_count > 0) {
    char* normalized = PschNormalizeQuery(query_text, query_loc, &query_len, jstate);
    if (normalized != NULL) {
      PschRememberNormalizedQuery(&backend_state.normalize_cache, query->queryId, normalized,
                                  query_len);
      pfree(normalized);
    }
  } else if (query_text != NULL && query_len > 0) {
    PschTrimStatement(&query_text, &query_len);
    PschRememberNormalizedQuery(&backend_state.normalize_cache, query->queryId, query_text,
                                query_len);
  }
}

static void PschExecutorStart(QueryDesc* query_desc, int eflags) {
  if (IsParallelWorker()) {
    if (prev_executor_start != NULL) {
      prev_executor_start(query_desc, eflags);
    } else {
      standard_ExecutorStart(query_desc, eflags);
    }
    return;
  }

  if (psch_enabled) {
    AtSafePoint();
  }

  bool track = psch_enabled && query_desc->plannedstmt->queryId != UINT64CONST(0);
#if PG_VERSION_NUM >= 190000
  if (track) {
    query_desc->query_instr_options |= INSTRUMENT_ALL;
  }
#endif

  // Push our frame.  The matching pop is in PschExecutorEnd.  The PG_TRY
  // wraps everything between push and function-return so any longjmp
  // before End fires — including from InstrAlloc OOM — pops the frame on
  // the unwind.  Run/Finish use the same shape for the body.
  PushQueryFrame(query_desc->plannedstmt->queryId);

  PG_TRY();
  {
    if (prev_executor_start != NULL) {
      prev_executor_start(query_desc, eflags);
    } else {
      standard_ExecutorStart(query_desc, eflags);
    }

#if PG_VERSION_NUM < 190000
    if (track && query_desc->totaltime == NULL) {
      MemoryContext oldcxt = MemoryContextSwitchTo(query_desc->estate->es_query_cxt);
      query_desc->totaltime = InstrAlloc(1, INSTRUMENT_ALL, false);
      MemoryContextSwitchTo(oldcxt);
    }
#endif
  }
  PG_CATCH();
  {
    PopQueryFrame();
    PG_RE_THROW();
  }
  PG_END_TRY();
}

// Run does no nesting_level bookkeeping of its own — the frame was pushed
// in Start and will be popped in End on success.  We only wrap the chain
// in PG_TRY/PG_CATCH so that if the body longjmps (the common error path),
// we pop nesting_level on the unwind and stay balanced.
#if PG_VERSION_NUM >= 180000
static void PschExecutorRun(QueryDesc* query_desc, ScanDirection direction, uint64 count) {
#else
static void PschExecutorRun(QueryDesc* query_desc, ScanDirection direction, uint64 count,
                            bool execute_once) {
#endif
  if (IsParallelWorker()) {
    // Parallel workers never pushed, so they don't pop and don't need PG_CATCH.
#if PG_VERSION_NUM >= 180000
    if (prev_executor_run != NULL) {
      prev_executor_run(query_desc, direction, count);
    } else {
      standard_ExecutorRun(query_desc, direction, count);
    }
#else
    if (prev_executor_run != NULL) {
      prev_executor_run(query_desc, direction, count, execute_once);
    } else {
      standard_ExecutorRun(query_desc, direction, count, execute_once);
    }
#endif
    return;
  }

  PG_TRY();
  {
#if PG_VERSION_NUM >= 180000
    if (prev_executor_run != NULL) {
      prev_executor_run(query_desc, direction, count);
    } else {
      standard_ExecutorRun(query_desc, direction, count);
    }
#else
    if (prev_executor_run != NULL) {
      prev_executor_run(query_desc, direction, count, execute_once);
    } else {
      standard_ExecutorRun(query_desc, direction, count, execute_once);
    }
#endif
  }
  PG_CATCH();
  {
    PopQueryFrame();
    PG_RE_THROW();
  }
  PG_END_TRY();
}

static void PschExecutorFinish(QueryDesc* query_desc) {
  if (IsParallelWorker()) {
    if (prev_executor_finish != NULL) {
      prev_executor_finish(query_desc);
    } else {
      standard_ExecutorFinish(query_desc);
    }
    return;
  }

  // Finish does no nesting_level bookkeeping of its own; only PG_CATCH-pop
  // on error so the unwind stays balanced.
  PG_TRY();
  {
    if (prev_executor_finish != NULL) {
      prev_executor_finish(query_desc);
    } else {
      standard_ExecutorFinish(query_desc);
    }
  }
  PG_CATCH();
  {
    PopQueryFrame();
    PG_RE_THROW();
  }
  PG_END_TRY();
}

static void PschExecutorEnd(QueryDesc* query_desc) {
  if (IsParallelWorker()) {
    // Parallel workers never pushed in Start, so don't pop here.
    if (prev_executor_end != NULL) {
      prev_executor_end(query_desc);
    } else {
      standard_ExecutorEnd(query_desc);
    }
    return;
  }

  // Pop the frame Start pushed.  Slot data remains valid through the
  // returned pointer (slots are never zeroed), so we keep reading from it
  // through the rest of this function.  Null only if the matching push
  // had been past the cap.
  const PschQueryFrame* frame = PopQueryFrame();

  if (!psch_enabled || query_desc->plannedstmt->queryId == UINT64CONST(0)) {
    if (prev_executor_end != NULL) {
      prev_executor_end(query_desc);
    } else {
      standard_ExecutorEnd(query_desc);
    }
    return;
  }

#if PG_VERSION_NUM < 190000
  if (query_desc->totaltime != NULL) {
    InstrEndLoop(query_desc->totaltime);
  }
#endif

  // start_ts falls back to "now" so the duration computation below yields
  // ~0us if the frame is null, rather than ~25 years from subtracting the
  // PG epoch.  query_desc->totaltime almost always supplies a real
  // duration from instrumentation; the fallback subtraction is only used
  // when totaltime wasn't allocated.
  TimestampTz start_ts = frame ? frame->query_start_ts : GetCurrentTimestamp();
  uint64 parent_query_id = frame ? frame->parent_query_id : 0;

  uint64 duration_us = QueryDurationUs(query_desc, start_ts);

  if (!ShouldSampleEvent(duration_us)) {
    if (prev_executor_end != NULL) {
      prev_executor_end(query_desc);
    } else {
      standard_ExecutorEnd(query_desc);
    }
    return;
  }

  int64 cpu_user_us = 0;
  int64 cpu_sys_us = 0;
  struct rusage rusage_end;
  if (frame != NULL && getrusage(RUSAGE_SELF, &rusage_end) == 0) {
    cpu_user_us = TimeDiffMicrosec(rusage_end.ru_utime, frame->rusage_start.ru_utime);
    cpu_sys_us = TimeDiffMicrosec(rusage_end.ru_stime, frame->rusage_start.ru_stime);
  }

  PschEvent event;
  BuildEventFromQueryDesc(query_desc, &event, start_ts, parent_query_id, cpu_user_us, cpu_sys_us);
  PschEnqueueEvent(&event);

  if (prev_executor_end != NULL) {
    prev_executor_end(query_desc);
  } else {
    standard_ExecutorEnd(query_desc);
  }
}

// Build a PschEvent for utility statements (no QueryDesc available)
static void BuildEventForUtility(PschEvent* event, uint64 query_id, TimestampTz start_ts,
                                 uint64 duration_us, uint64 parent_query_id, uint64 rows,
                                 BufferUsage* bufusage, WalUsage* walusage, int64 cpu_user_us,
                                 int64 cpu_sys_us) {
  InitBaseEvent(event, start_ts, parent_query_id, PSCH_CMD_UTILITY);
  event->queryid = query_id;
  event->duration_us = duration_us;
  event->rows = rows;
  event->cpu_user_time_us = cpu_user_us;
  event->cpu_sys_time_us = cpu_sys_us;

  CopyBufferUsage(event, bufusage);
  CopyIoTiming(event, bufusage);
  CopyWalUsage(event, walusage);
  CopyQueryText(event, query_id);
}

// Helper macro to call ProcessUtility (previous hook or standard)
#define CALL_PROCESS_UTILITY()                                                                     \
  do {                                                                                             \
    if (prev_process_utility) {                                                                    \
      prev_process_utility(pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc); \
    } else {                                                                                       \
      standard_ProcessUtility(pstmt, queryString, readOnlyTree, context, params, queryEnv, dest,   \
                              qc);                                                                 \
    }                                                                                              \
  } while (0)

static bool ShouldTrackUtility(Node* parsetree) {
  if (!psch_enabled || IsParallelWorker()) {
    return false;
  }
  // Skip EXECUTE/PREPARE/DEALLOCATE to avoid double-counting
  if (IsA(parsetree, ExecuteStmt) || IsA(parsetree, PrepareStmt) ||
      IsA(parsetree, DeallocateStmt)) {
    return false;
  }
  // Skip transaction control statements (BEGIN, COMMIT, ROLLBACK, SAVEPOINT,
  // etc.).  They carry no meaningful telemetry — no query text, no buffer
  // stats, no duration — and at high TPS they consume a significant share of
  // queue capacity (2 out of 7 events per pgbench TPC-B transaction).
  if (IsA(parsetree, TransactionStmt)) {
    return false;
  }
  return true;
}

static uint64 GetUtilityRowCount(QueryCompletion* qc) {
  if (qc == NULL) {
    return 0;
  }
  switch (qc->commandTag) {
    case CMDTAG_COPY:
    case CMDTAG_FETCH:
    case CMDTAG_SELECT:
    case CMDTAG_REFRESH_MATERIALIZED_VIEW:
      return qc->nprocessed;
    default:
      return 0;
  }
}

// ProcessUtility hook - captures DDL and utility statements
static void PschProcessUtility(PlannedStmt* pstmt, const char* queryString, bool readOnlyTree,
                               ProcessUtilityContext context, ParamListInfo params,
                               QueryEnvironment* queryEnv, DestReceiver* dest,
                               QueryCompletion* qc) {
  if (!ShouldTrackUtility(pstmt->utilityStmt)) {
    CALL_PROCESS_UTILITY();
    return;
  }
  AtSafePoint();

  // Push our frame so any executor hooks fired from within this utility
  // (e.g. the SELECT inside CREATE TABLE AS) read us as their parent.
  // PushQueryFrame captures the rusage baseline and start timestamp into
  // the frame; we use those for the emit below.  The PG_TRY/PG_FINALLY
  // around the body guarantees the pop on both success and longjmp.
  const PschQueryFrame* frame = PushQueryFrame(pstmt->queryId);

  uint64 query_id = pstmt->queryId;
  BufferUsage bufusage_start = pgBufferUsage;
  WalUsage walusage_start = pgWalUsage;
  instr_time start_time;
  INSTR_TIME_SET_CURRENT(start_time);

  PG_TRY();
  { CALL_PROCESS_UTILITY(); }
  PG_FINALLY();
  { PopQueryFrame(); }
  PG_END_TRY();

  instr_time duration;
  INSTR_TIME_SET_CURRENT(duration);
  INSTR_TIME_SUBTRACT(duration, start_time);

  uint64 duration_us = INSTR_TIME_GET_MICROSEC(duration);
  if (!ShouldSampleEvent(duration_us)) {
    return;
  }

  BufferUsage bufusage_delta;
  WalUsage walusage_delta;
  MemSet(&bufusage_delta, 0, sizeof(BufferUsage));
  MemSet(&walusage_delta, 0, sizeof(WalUsage));
  BufferUsageAccumDiff(&bufusage_delta, &pgBufferUsage, &bufusage_start);
  WalUsageAccumDiff(&walusage_delta, &pgWalUsage, &walusage_start);

  int64 cpu_user_us = 0;
  int64 cpu_sys_us = 0;
  struct rusage rusage_end;
  if (frame != NULL && getrusage(RUSAGE_SELF, &rusage_end) == 0) {
    cpu_user_us = TimeDiffMicrosec(rusage_end.ru_utime, frame->rusage_start.ru_utime);
    cpu_sys_us = TimeDiffMicrosec(rusage_end.ru_stime, frame->rusage_start.ru_stime);
  }

  // start_ts falls back to "now" so ts_start in the emitted event is at
  // least approximately correct rather than the PG epoch.  Matches the
  // same fallback in PschExecutorEnd.
  TimestampTz start_ts = frame ? frame->query_start_ts : GetCurrentTimestamp();
  uint64 parent_query_id = frame ? frame->parent_query_id : 0;

  PschEvent event;
  BuildEventForUtility(&event, query_id, start_ts, duration_us, parent_query_id,
                       GetUtilityRowCount(qc), &bufusage_delta, &walusage_delta, cpu_user_us,
                       cpu_sys_us);
  PschEnqueueEvent(&event);
}

#undef CALL_PROCESS_UTILITY

// Check if log capture should occur for this error.
// Returns false during early initialization, in background workers, or when disabled.
static bool ShouldCaptureLog(ErrorData* edata) {
  // Basic preconditions
  if (edata == NULL || !system_init || !psch_enabled || disable_error_capture) {
    return false;
  }

  // Check error level threshold
  if (edata->elevel < psch_log_min_elevel) {
    return false;
  }

  // PostgreSQL bootstrapping checks - MyProc indicates PGPROC allocation complete
  if (MyProc == NULL || IsParallelWorker()) {
    return false;
  }

  // Session initialization checks (critical for debug5 safety):
  // - MyDatabaseId: database must be assigned
  // - IsUnderPostmaster: not single-user mode or bootstrap
  // - psch_shared_state: shared memory must be ready
  // - MyBgworkerEntry: skip background workers (not user queries)
  if (MyDatabaseId == InvalidOid || !IsUnderPostmaster || psch_shared_state == NULL ||
      MyBgworkerEntry != NULL) {
    return false;
  }

  return true;
}

// Build and enqueue an error event from ErrorData.
//
// We intentionally leave event.query empty here. emit_log_hook only exposes
// debug_query_string and cursor position, not the exact statement identity used
// by ExecutorEnd/ProcessUtility, so reconstructing normalized SQL required
// fuzzy matching and extra backend-local state. Error events still carry the
// message, SQLSTATE, and client/session metadata.
static void CaptureLogEvent(ErrorData* edata) {
  PschEvent event;

  // Top of the stack is whatever query is currently executing — Start
  // pushed it, End/ProcessUtility haven't popped yet because we're still
  // inside the body that fired this elog.  Attribute this log event to the
  // running query (queryid) and inherit its parent_query_id, captured at
  // push time.
  const PschQueryFrame* top = TopQueryFrame();
  uint64 running_query_id = top ? top->queryid : 0;
  uint64 parent_query_id = top ? top->parent_query_id : 0;

  InitBaseEvent(&event, GetCurrentTimestamp(), parent_query_id, PSCH_CMD_UNKNOWN);
  event.queryid = running_query_id;

  UnpackSqlState(edata->sqlerrcode, event.err_sqlstate);
  event.err_elevel = (uint8)(edata->elevel);

  if (edata->message != NULL) {
    event.err_message_len =
        (uint16)(PschCopyTrimmed(event.err_message, PSCH_MAX_ERR_MSG_LEN, edata->message));
  }

  PschEnqueueEvent(&event);
}

// emit_log_hook - captures log messages at configured level and above
//
// CHAINING ORDER: We chain to the previous hook FIRST to allow other extensions
// (e.g., log formatters, filters) to transform ErrorData before we capture it.
// This ensures we capture the final, potentially modified log message.
static void PschEmitLogHook(ErrorData* edata) {
  // Chain to previous hook first (allows log transformation by other extensions)
  if (prev_emit_log_hook != NULL) {
    prev_emit_log_hook(edata);
  }

  if (!ShouldCaptureLog(edata)) {
    return;
  }

  // Capture must not throw: a nested ERROR here resets ErrorContext, freeing
  // the report being emitted, so control can never return to errfinish.
  // Holding interrupts keeps a pending cancel from firing inside capture.
  // Should something throw anyway, let it propagate as Postgres does for an
  // error during error processing. Guard stays set so nested report skips
  // capture instead of recursing, AtSafePoint clears it
  disable_error_capture = true;
  HOLD_INTERRUPTS();
  CaptureLogEvent(edata);
  RESUME_INTERRUPTS();
  disable_error_capture = false;
}

// Set or clear the error-capture guard, returning the previous value so
// callers nest correctly (e.g. PschEnqueueEvent suppressing capture while
// already inside the emit_log_hook capture, which holds the guard).
bool PschSuppressErrorCapture(bool suppress) {
  bool prev = disable_error_capture;
  disable_error_capture = suppress;
  return prev;
}

void PschInstallHooks(void) {
  EnableQueryId();

  prev_post_parse_analyze = post_parse_analyze_hook;
  post_parse_analyze_hook = PschPostParseAnalyze;

  prev_executor_start = ExecutorStart_hook;
  ExecutorStart_hook = PschExecutorStart;

  prev_executor_run = ExecutorRun_hook;
  ExecutorRun_hook = PschExecutorRun;

  prev_executor_finish = ExecutorFinish_hook;
  ExecutorFinish_hook = PschExecutorFinish;

  prev_executor_end = ExecutorEnd_hook;
  ExecutorEnd_hook = PschExecutorEnd;

  prev_process_utility = ProcessUtility_hook;
  ProcessUtility_hook = PschProcessUtility;

  prev_emit_log_hook = emit_log_hook;
  emit_log_hook = PschEmitLogHook;

  prev_client_authentication = ClientAuthentication_hook;
  ClientAuthentication_hook = PschClientAuthentication;

  // Mark system as initialized - emit_log_hook will now capture messages
  system_init = true;
}
