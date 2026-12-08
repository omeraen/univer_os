#ifndef OS_JOB_RUNNER_DISPATCH_H
#define OS_JOB_RUNNER_DISPATCH_H

#include "scheduler.h"

/* Leave room for the ID, ticket and numeric fields in a 4 KiB wire frame. */
#define DISPATCH_COMMAND_MAX 3968U

typedef struct dispatcher dispatcher_t;
typedef struct dispatch_worker dispatch_worker_t;

typedef struct {
    sched_selection_t selection;
    unsigned timeout_s;
    const char *command; /* Borrowed until the assignment is finished. */
} dispatch_assignment_t;

/* The server event loop serializes these calls. The job table supplies the
 * permanent ID when a job is admitted or restored. */
dispatcher_t *dispatcher_create(void);
void dispatcher_destroy(dispatcher_t *dispatcher);
sched_result_t dispatcher_enqueue(dispatcher_t *dispatcher, const char *id,
                                  unsigned timeout_s, unsigned priority,
                                  const char *command);
sched_result_t dispatcher_register(dispatcher_t *dispatcher, size_t capacity,
                                   dispatch_worker_t **worker);
/* Each worker offers exact command lines on its own connection. */
sched_result_t dispatcher_offer(dispatch_worker_t *worker, const char *command);
sched_result_t dispatcher_next(dispatch_worker_t *worker, dispatch_assignment_t *assignment);
sched_result_t dispatcher_finish(dispatch_worker_t *worker, const char *id, uint64_t ticket);
/* Returns all outstanding tickets owned by this connection to the queue. */
void dispatcher_disconnect(dispatch_worker_t *worker);

#endif
