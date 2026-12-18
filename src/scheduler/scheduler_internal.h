#ifndef OS_JOB_RUNNER_SCHEDULER_INTERNAL_H
#define OS_JOB_RUNNER_SCHEDULER_INTERNAL_H

#include "scheduler.h"

/* Only the dispatcher may skip the list search. Its job table guarantees
 * that the ID is absent from both the pending and active lists. */
sched_result_t scheduler_enqueue_unique(scheduler_t *scheduler, const char *id,
                                        unsigned priority);

#endif
