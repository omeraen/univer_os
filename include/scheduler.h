// Ulugbek - Priority with Aging queue owned by the server's poll loop.
#ifndef OS_JOB_RUNNER_SCHEDULER_H
#define OS_JOB_RUNNER_SCHEDULER_H

#include <stdint.h>

#define SCHED_JOB_ID_BYTES 64
#define SCHED_PRIORITY_MAX 9U
#define SCHED_DEFAULT_AGING_MS 5000U

typedef struct scheduler scheduler_t;

typedef enum {
    SCHED_OK = 0,
    SCHED_NO_WORK,
    SCHED_NOT_FOUND,
    SCHED_DUPLICATE,
    SCHED_BUSY,
    SCHED_INVALID,
    SCHED_NO_MEMORY,
    SCHED_ID_EXHAUSTED,
    SCHED_SYSTEM_ERROR,
    SCHED_JOURNAL_ERROR
} sched_result_t;

typedef struct {
    /* Zero selects SCHED_DEFAULT_AGING_MS. */
    uint64_t aging_interval_ms;

    /* Optional monotonic clock for deterministic tests. */
    uint64_t (*clock_ms)(void *context);
    void *clock_context;

    /* Runs after selection, before removing the job or issuing its ticket.
     * An error leaves the queue untouched. Must not mutate the scheduler. */
    sched_result_t (*before_take)(void *context, const char *job_id);
    void *take_context;
} scheduler_config_t;

/* Opaque local metadata, not a command or an execution request. */
typedef struct {
    char job_id[SCHED_JOB_ID_BYTES];
    uint64_t ticket;
    unsigned base_priority;
    unsigned effective_priority;
} sched_selection_t;

scheduler_t *scheduler_create(const scheduler_config_t *config);
void scheduler_destroy(scheduler_t *scheduler);

/* The caller guarantees that the ID is absent from both the queued and
 * active lists. The dispatcher checks this in its job table. */
sched_result_t scheduler_enqueue_unique(scheduler_t *scheduler, const char *job_id,
                                        unsigned priority);
/* Only pending labels can be removed. SCHED_BUSY means already selected. */
sched_result_t scheduler_cancel_queued(scheduler_t *scheduler,
                                       const char *job_id);

/* The dispatcher checks worker capacity before calling. Returns SCHED_NO_WORK
 * immediately if the queue is empty. */
sched_result_t scheduler_try_take(scheduler_t *scheduler,
                                  sched_selection_t *selection);

/* Complete an attempt and discard its scheduling metadata. */
sched_result_t scheduler_finish(scheduler_t *scheduler, uint64_t ticket);
/* Invalidate the ticket and restore the original enqueue time and FIFO order. */
sched_result_t scheduler_requeue(scheduler_t *scheduler, uint64_t ticket);

#endif
