// Otabek - Durability and Recovery.
// Declare persistence, journal replay and restart-recovery interfaces.
//
// Journal format (one line per record, written with the supplied journal.h):
//     SUBMIT <id> <timeout_s> <priority> <command...>
//     START <id>
//     REQUEUE <id>
//     FINISH <id> <output_bytes> <truncated 0|1> <outcome...>
// Outputs live in <out_dir>/<id>.out and are saved before their FINISH record.
#ifndef OS_JOB_RUNNER_RECOVERY_H
#define OS_JOB_RUNNER_RECOVERY_H

#include <stddef.h>

#include "dispatch.h"
#include "jobs.h"

typedef struct {
    size_t records;   /* journal lines read */
    size_t skipped;   /* lines that were unknown, malformed or not applicable */
    size_t jobs;      /* jobs in the table after replay */
    size_t queued;    /* of which waiting to run (incl. interrupted ones) */
    size_t finished;  /* of which in a final state */
    size_t requeued;  /* interrupted RUNNING jobs that went back to QUEUED */
} recovery_report_t;

/* Rebuild `jobs` from the journal at `journal_path`. Read-only: it never
 * writes to the journal. A missing journal is a first start, not an error.
 * `report` may be NULL. */
jobs_result_t recovery_replay(jobs_t *jobs, const char *journal_path,
                              recovery_report_t *report);

/* Server start-up in one call: create the table, replay the journal, then
 * open the journal for appending (a torn last line is cut off by
 * journal_open()). `id_prefix` as in jobs_create(). On success the caller owns
 * *jobs and releases it with jobs_close(). */
jobs_result_t recovery_open(const char *journal_path, const char *out_dir,
                            const char *id_prefix, jobs_t **jobs,
                            recovery_report_t *report);

/* Put every QUEUED job back into the dispatcher, oldest first, so queued work
 * survives a restart. *count (may be NULL) receives how many were added. Jobs
 * the dispatcher already holds are not an error. Returns JOBS_IO_ERROR if the
 * dispatcher refuses a job (for example when it is full). */
jobs_result_t recovery_repopulate(jobs_t *jobs, dispatcher_t *dispatcher, size_t *count);

#endif
