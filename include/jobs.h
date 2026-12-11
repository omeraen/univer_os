// Otabek - Durability and Recovery.
// Declare job records, states, unique-ID generation, and the job-table interface.
// All job-state changes must go through the shared transition API.
//
// The job table is the authoritative owner of job IDs, states and outputs.
// Rules enforced by this module:
//   * a change is written to the journal (fsync'ed) BEFORE it is applied in memory
//     and before the caller may acknowledge it;
//   * job output is stored on disk BEFORE the final state is recorded;
//   * every state change goes through the functions below, under one mutex.
//
// Limits are taken from the scheduler/dispatcher headers so the three modules
// can never disagree: IDs are < SCHED_JOB_ID_BYTES, priorities are
// 0..SCHED_PRIORITY_MAX, timeouts are >= 1 second and commands are 1 ..
// DISPATCH_COMMAND_MAX bytes without line breaks.
//
// Typical server flow (see docs/jobs.md):
//
//     recovery_open("jobs.log", "out", "T12-", &jobs, &report);
//     recovery_repopulate(jobs, dispatcher, &n);            // queued work after restart
//     ...
//     jobs_submit(jobs, 10, 0, "echo hello", id);           // durable, then
//     dispatcher_enqueue(dispatcher, id, 10, 0, "echo hello");
//     ...dispatcher_next() hands the job to a worker...
//     jobs_mark_running(jobs, id);
//     ...worker sends FINISH...
//     jobs_finish(jobs, id, "DONE 0", out, out_len, false); // output saved, then state
//     dispatcher_finish(worker, id, ticket);
#ifndef OS_JOB_RUNNER_JOBS_H
#define OS_JOB_RUNNER_JOBS_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "dispatch.h"

#define JOBS_ID_BYTES SCHED_JOB_ID_BYTES   /* including the terminating NUL */
#define JOBS_COMMAND_MAX DISPATCH_COMMAND_MAX
#define JOBS_OUTCOME_BYTES 64              /* "KILLED SIGNAL 2147483647" fits */
#define JOBS_PREFIX_MAX 32

typedef struct jobs jobs_t; /* opaque job table */

typedef enum {
    JOB_QUEUED = 0,   /* accepted and durable, waiting for a worker */
    JOB_RUNNING,      /* handed to a worker */
    JOB_DONE,         /* finished normally; outcome is "DONE <exit code>" */
    JOB_KILLED,       /* "KILLED TIMEOUT" or "KILLED SIGNAL <n>" */
    JOB_CANCELLED,    /* "CANCELLED" */
    JOB_STATE_COUNT
} job_state_t;

typedef enum {
    JOBS_OK = 0,
    JOBS_NOT_FOUND,   /* unknown job ID */
    JOBS_BAD_STATE,   /* transition not allowed from the current state */
    JOBS_INVALID,     /* bad argument (ID, timeout, priority, command, outcome) */
    JOBS_DUPLICATE,   /* ID already exists (restore only) */
    JOBS_IO_ERROR,    /* journal or output file could not be written/read */
    JOBS_NO_MEMORY
} jobs_result_t;

/* A copy of one job record, safe to keep after the table changes. */
typedef struct {
    char id[JOBS_ID_BYTES];
    job_state_t state;
    unsigned timeout_s;
    unsigned priority;
    char command[JOBS_COMMAND_MAX + 1];
    char outcome[JOBS_OUTCOME_BYTES];  /* empty until the job is final */
    size_t output_len;                 /* bytes stored for this job */
    bool output_truncated;
} job_info_t;

const char *job_state_name(job_state_t state); /* "QUEUED", "RUNNING", ... */
bool job_state_is_final(job_state_t state);

/* Check a worker outcome string exactly as the server does ("DONE 0",
 * "KILLED TIMEOUT", "KILLED SIGNAL 9", "CANCELLED") and give the matching
 * final state. `state` may be NULL. */
bool jobs_parse_outcome(const char *outcome, job_state_t *state);

/* ---- life cycle ------------------------------------------------------- */

/* Create an empty table. Output files go to out_dir (created if missing).
 * IDs look like <id_prefix><number>, e.g. "T12-7"; the prefix uses only
 * letters, digits, '.', '_' and '-' (NULL selects "J-"). The table has no
 * journal yet; recovery_open() (recovery.h) normally does the whole setup. */
jobs_t *jobs_create(const char *out_dir, const char *id_prefix);
/* Journal file descriptor from journal_open(); the table closes it. */
void jobs_attach_journal(jobs_t *jobs, int journal_fd);
void jobs_close(jobs_t *jobs);

/* ---- durable transitions (journal first, then memory) ------------------ */

/* Admit a job and issue its unique ID into id_out (JOBS_ID_BYTES bytes).
 * Returns only after the SUBMIT record is on disk, so the ID may be given to
 * the client. State: QUEUED. */
jobs_result_t jobs_submit(jobs_t *jobs, unsigned timeout_s, unsigned priority,
                          const char *command, char id_out[JOBS_ID_BYTES]);
/* QUEUED -> RUNNING (a worker received the job). */
jobs_result_t jobs_mark_running(jobs_t *jobs, const char *id);
/* RUNNING -> QUEUED (worker disconnected, completion lost). */
jobs_result_t jobs_requeue(jobs_t *jobs, const char *id);
/* RUNNING -> final state chosen by `outcome`. The output is written to disk
 * and synced first; only then is the FINISH record persisted. A failure
 * leaves the job RUNNING. Output may contain NUL bytes (use output_len). */
jobs_result_t jobs_finish(jobs_t *jobs, const char *id, const char *outcome,
                          const void *output, size_t output_len, bool truncated);
/* Cancel a job. QUEUED: becomes CANCELLED immediately (the caller must also
 * remove it from the dispatcher) and *needs_worker is false. RUNNING: state is
 * unchanged, *needs_worker is true; tell the worker to stop it and record the
 * "CANCELLED" outcome with jobs_finish(). Final jobs give JOBS_BAD_STATE.
 * `needs_worker` may be NULL. */
jobs_result_t jobs_cancel(jobs_t *jobs, const char *id, bool *needs_worker);

/* ---- queries ----------------------------------------------------------- */

jobs_result_t jobs_get(jobs_t *jobs, const char *id, job_info_t *info);
size_t jobs_count(jobs_t *jobs, job_state_t state);
/* Visit every job in submission order. The callback runs with the table
 * locked and must not call jobs_* functions; a non-zero return stops. */
void jobs_foreach(jobs_t *jobs, int (*visit)(const job_info_t *info, void *context),
                  void *context);
/* Read the stored output of a final job into a malloc'ed buffer (free() it).
 * *length is its exact size; a job without output gives an empty buffer. */
jobs_result_t jobs_fetch_output(jobs_t *jobs, const char *id, char **data, size_t *length);

/* ---- restore interface, used only by recovery.c ------------------------ */
/* These change memory only and never write to the journal, so replaying the
 * journal cannot add duplicate records. */
jobs_result_t jobs_restore_submit(jobs_t *jobs, const char *id, unsigned timeout_s,
                                  unsigned priority, const char *command);
jobs_result_t jobs_restore_running(jobs_t *jobs, const char *id);
jobs_result_t jobs_restore_queued(jobs_t *jobs, const char *id);
jobs_result_t jobs_restore_final(jobs_t *jobs, const char *id, size_t output_len,
                                 bool truncated, const char *outcome);
/* End of replay: every job still RUNNING was interrupted by the crash and goes
 * back to QUEUED. Returns how many were requeued. */
size_t jobs_restore_done(jobs_t *jobs);

#endif
