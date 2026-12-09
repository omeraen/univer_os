// Person 2 - Worker and Limits.
// Local job-execution, cancellation and cleanup interface.
//
// Typical use (one thread per running job):
//
//     exec_job_t *job = exec_job_new("echo hi | tr a-z A-Z", 10);
//     exec_result_t result;
//     if (exec_job_run(job, &result) == 0) {      // blocks until finished
//         ... use result.outcome / result.output ...
//         exec_result_free(&result);
//     }
//     exec_job_free(job);
//
// Another thread may call exec_job_cancel(job) at any time between
// exec_job_new() and exec_job_free(). The executor has no global state, so
// any number of jobs can run in parallel.
#ifndef OS_JOB_RUNNER_EXECUTOR_H
#define OS_JOB_RUNNER_EXECUTOR_H

#include <stdbool.h>
#include <stddef.h>
#include <sys/types.h>

/* Captured output above this many bytes is drained but discarded, and
 * exec_result_t.output_truncated is set. Change with exec_job_set_output_limit. */
#define EXEC_DEFAULT_MAX_OUTPUT ((size_t)64 * 1024 * 1024)

typedef struct exec_job exec_job_t; /* opaque handle */

typedef enum {
    EXEC_STATE_NEW,      /* created, exec_job_run() not called yet */
    EXEC_STATE_RUNNING,  /* exec_job_run() is executing */
    EXEC_STATE_FINISHED  /* exec_job_run() returned */
} exec_state_t;

typedef enum {
    EXEC_EXITED,     /* normal exit; see exit_code (0 is success) */
    EXEC_SIGNALED,   /* died from a signal not sent by us; see term_signal */
    EXEC_TIMED_OUT,  /* we killed it because the timeout expired */
    EXEC_CANCELLED   /* we killed it because exec_job_cancel() was called */
} exec_outcome_t;

typedef struct {
    exec_outcome_t outcome;
    int exit_code;        /* valid when outcome == EXEC_EXITED (0..255) */
    int term_signal;      /* valid when outcome == EXEC_SIGNALED */
    char *output;         /* combined stdout+stderr, always NUL-terminated;
                             may contain embedded NULs, so use output_len */
    size_t output_len;
    bool output_truncated;/* output exceeded the limit or memory ran out */
    long elapsed_ms;      /* wall-clock run time (monotonic) */
} exec_result_t;

/* Allocate a job for `command` (run as `/bin/sh -c command`). timeout_s == 0
 * means "no timeout". Nothing is started yet. Returns NULL with errno set. */
exec_job_t *exec_job_new(const char *command, unsigned timeout_s);

/* Optional; call before exec_job_run(). */
void exec_job_set_output_limit(exec_job_t *job, size_t max_bytes);

/* Start the command and block until it has been reaped.
 *
 * The child runs in its own process group. On normal exit, timeout and
 * cancellation the whole group is SIGKILLed, so no descendant survives, and the
 * child is always reaped with waitpid().
 *
 * Returns 0 and fills *result for EVERY outcome (including timeout/cancel).
 * Returns -1 with errno set if the command could not be run at all (pipe/fork
 * failure, job already used); in that case *result needs no freeing.
 * Call at most once per job. Thread-safe against exec_job_cancel(). */
int exec_job_run(exec_job_t *job, exec_result_t *result);

/* Ask a running (or not yet running) job to stop. Never blocks, safe from any
 * thread, safe to call repeatedly. If it is called before exec_job_run(), the
 * run returns EXEC_CANCELLED without starting a process. If the process had
 * already exited by itself, its real outcome is reported instead. */
void exec_job_cancel(exec_job_t *job);

exec_state_t exec_job_state(exec_job_t *job);
/* PID of the running child, or -1 when no child is running. */
pid_t exec_job_pid(exec_job_t *job);

/* Release result memory. Safe on a zeroed or already freed result. */
void exec_result_free(exec_result_t *result);
/* Release the job. Only call when exec_job_run() is not executing. */
void exec_job_free(exec_job_t *job);

#endif
