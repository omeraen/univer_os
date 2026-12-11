#ifndef OS_JOB_RUNNER_DISPATCH_H
#define OS_JOB_RUNNER_DISPATCH_H

#include "scheduler.h"

#define DISPATCH_COMMAND_MAX 3968U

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

dispatcher_t *dispatcher_create(void);
void dispatcher_destroy(dispatcher_t *dispatcher);
sched_result_t dispatcher_enqueue(dispatcher_t *dispatcher, const char *id,
                                  unsigned timeout_s, unsigned priority,
                                  const char *command);
sched_result_t dispatcher_register(dispatcher_t *dispatcher, size_t capacity,
                                   dispatch_worker_t **worker);
sched_result_t dispatcher_offer(dispatch_worker_t *worker, const char *command);
sched_result_t dispatcher_next(dispatch_worker_t *worker, dispatch_assignment_t *assignment);
sched_result_t dispatcher_finish(dispatch_worker_t *worker, const char *id,
                                  uint64_t ticket, const char *outcome);
sched_result_t dispatcher_requeue(dispatch_worker_t *worker, const char *id,
                                   uint64_t ticket);
sched_result_t dispatcher_get(dispatcher_t *dispatcher, const char *id,
                               dispatch_job_info_t *info);
sched_result_t dispatcher_restore_finished(dispatcher_t *dispatcher, const char *id,
                                           unsigned timeout_s, unsigned priority,
                                           const char *command, const char *outcome);
sched_result_t dispatcher_mark_output_saved(dispatch_worker_t *worker,
                                            const char *id, uint64_t ticket);
/* Returns SCHED_OK for a newly requested cancellation, SCHED_BUSY when an
 * identical cancellation is already in flight or the job is terminal. */
sched_result_t dispatcher_cancel(dispatcher_t *dispatcher, const char *id,
                                 dispatch_job_info_t *info);
bool dispatcher_owns(dispatch_worker_t *worker, const char *id, uint64_t ticket);
void dispatcher_disconnect(dispatch_worker_t *worker);

#endif
