// Ulugbek - local, thread-safe Priority with Aging scheduler.
#ifndef OS_JOB_RUNNER_SCHEDULER_H
#define OS_JOB_RUNNER_SCHEDULER_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#define SCHED_JOB_ID_BYTES 64
#define SCHED_PRIORITY_MAX 9U
#define SCHED_DEFAULT_AGING_MS 5000U
#define SCHED_DEFAULT_CAPACITY 1U

typedef struct scheduler scheduler_t;

typedef enum {
    SCHED_OK = 0,
    SCHED_NO_WORK,
    SCHED_NOT_FOUND,
    SCHED_DUPLICATE,
    SCHED_BUSY,
    SCHED_INVALID,
    SCHED_STOPPED,
    SCHED_NO_MEMORY,
    SCHED_ID_EXHAUSTED,
    SCHED_SYSTEM_ERROR
} sched_result_t;

typedef struct {
    /* Zero selects the corresponding default. */
    uint64_t aging_interval_ms;
    size_t capacity;

    /* Optional monotonic clock for deterministic tests; must not block. */
    uint64_t (*clock_ms)(void *context);
    void *clock_context;
} scheduler_config_t;

/* Opaque local metadata, not a command or an execution request. */
typedef struct {
    char job_id[SCHED_JOB_ID_BYTES];
    uint64_t ticket;
    unsigned base_priority;
    unsigned effective_priority;
} sched_selection_t;

typedef struct {
    size_t queued;
    size_t active;
    size_t capacity;
    size_t free_slots;
    bool stopped;
} sched_stats_t;

scheduler_t *scheduler_create(const scheduler_config_t *config);
/* Call after all threads using this object have exited. */
void scheduler_destroy(scheduler_t *scheduler);
/* Call from normal thread context, not from a signal handler. */
void scheduler_stop(scheduler_t *scheduler);

/* Set the process-local slot limit; zero pauses new selections.
 * Shrinking does not revoke existing tickets. New selections wait until
 * active < capacity. Zero here is explicit, unlike a zero create-config value.
 * Returns SCHED_STOPPED if the scheduler has already been stopped. */
sched_result_t scheduler_set_capacity(scheduler_t *scheduler, size_t capacity);

/* Queue a bounded label and a priority from 0 through 9. */
sched_result_t scheduler_enqueue(scheduler_t *scheduler, const char *job_id,
                                 unsigned priority);
/* Only pending labels can be removed. SCHED_BUSY means already selected. */
sched_result_t scheduler_cancel_queued(scheduler_t *scheduler,
                                       const char *job_id);

/* Select the best pending label and reserve a local slot atomically.
 * The waiting variant sleeps until a label and local capacity are available. */
sched_result_t scheduler_try_take(scheduler_t *scheduler,
                                  sched_selection_t *selection);
/* Pick the highest-ranked eligible job for a particular free slot. The
 * predicate runs under the queue mutex and must not block or reenter it. */
typedef bool (*sched_eligible_fn)(const char *job_id, void *context);
sched_result_t scheduler_try_take_matching(scheduler_t *scheduler,
                                          sched_eligible_fn eligible,
                                          void *context,
                                          sched_selection_t *selection);
sched_result_t scheduler_wait_take(scheduler_t *scheduler,
                                   sched_selection_t *selection);

/* Release exactly one previously selected local ticket. */
sched_result_t scheduler_finish(scheduler_t *scheduler, uint64_t ticket);
/* Undo a local reservation, preserving the original enqueue time and FIFO
 * order. The returned ticket becomes stale. Like finish, this is allowed
 * after stop for local cleanup. */
sched_result_t scheduler_requeue(scheduler_t *scheduler, uint64_t ticket);
void scheduler_get_stats(scheduler_t *scheduler, sched_stats_t *stats);

#endif
