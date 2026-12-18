#ifndef OS_JOB_RUNNER_DISPATCH_H
#define OS_JOB_RUNNER_DISPATCH_H

#include "scheduler.h"

#include <stdbool.h>
#include <stddef.h>

typedef struct dispatcher dispatcher_t;
typedef struct dispatch_worker dispatch_worker_t;

typedef struct {
    sched_selection_t selection;
    unsigned timeout_s;
    const char *command; /* Borrowed until the assignment is finished. */
} dispatch_assignment_t;

typedef enum {
    DISPATCH_QUEUED,
    DISPATCH_RUNNING,
    DISPATCH_FINISHED
} dispatch_job_state_t;

typedef struct {
    dispatch_job_state_t state;
    dispatch_worker_t *owner;
    uint64_t ticket;
    bool cancel_requested;
    bool output_saved;
    char outcome[64];
} dispatch_job_info_t;

/* The caller keeps journal_fd open until dispatcher_destroy. */
dispatcher_t *dispatcher_create(int journal_fd);
void dispatcher_destroy(dispatcher_t *dispatcher);
sched_result_t dispatcher_enqueue(dispatcher_t *dispatcher, const char *id,
                                  unsigned timeout_s, unsigned priority,
                                  const char *command);
sched_result_t dispatcher_register(dispatcher_t *dispatcher, size_t capacity,
                                   dispatch_worker_t **worker);
sched_result_t dispatcher_next(dispatch_worker_t *worker, dispatch_assignment_t *assignment);
sched_result_t dispatcher_finish(dispatch_worker_t *worker, const char *id,
                                  uint64_t ticket, const char *outcome);
sched_result_t dispatcher_requeue(dispatch_worker_t *worker, const char *id,
                                   uint64_t ticket);
sched_result_t dispatcher_get(dispatcher_t *dispatcher, const char *id,
                               dispatch_job_info_t *info);
sched_result_t dispatcher_mark_output_saved(dispatch_worker_t *worker,
                                            const char *id, uint64_t ticket);
/* Returns SCHED_OK for a newly requested cancellation, SCHED_BUSY when an
 * identical cancellation is already in flight or the job is terminal. */
sched_result_t dispatcher_cancel(dispatcher_t *dispatcher, const char *id,
                                 dispatch_job_info_t *info);
bool dispatcher_owns(dispatch_worker_t *worker, const char *id, uint64_t ticket);
/* On failure the dispatcher retains ownership of the worker and its
 * outstanding assignments until a retry or dispatcher_destroy. */
sched_result_t dispatcher_disconnect(dispatch_worker_t *worker);

/* Startup only, on a fresh dispatcher. Apply validated records in order, then
 * call dispatcher_replay_next until SCHED_NO_WORK before accepting workers.
 * It returns the borrowed ID of each job it attempts to queue. */
sched_result_t dispatcher_replay_submit(dispatcher_t *dispatcher, const char *id,
                                        unsigned timeout_s, unsigned priority,
                                        const char *command);
void dispatcher_replay_state(dispatcher_t *dispatcher, const char *id, dispatch_job_state_t state);
void dispatcher_replay_finish(dispatcher_t *dispatcher, const char *id, const char *outcome);
void dispatcher_replay_drop(dispatcher_t *dispatcher, const char *id);
sched_result_t dispatcher_replay_next(dispatcher_t *dispatcher, const char **id);

#endif
