// Person 2: Manage the job queue and assign jobs to available worker slots.

#include "scheduler.h"

const char *scheduler_policy_name(scheduler_policy_t policy)
{
    return policy == POLICY_FIFO ? "fifo" : "priority-aging";
}

int scheduler_effective_priority(const job_t *job, long long now)
{
    long long age = now > job->queued_at ? (now - job->queued_at) / SCHEDULER_AGING_MS : 0;
    return age >= 9 - job->priority ? 9 : job->priority + (int)age;
}

job_t *scheduler_next(job_table_t *table, scheduler_policy_t policy, long long now)
{
    job_t *best = NULL;
    for (size_t i = 0; i < table->count; ++i) {
        job_t *job = &table->items[i];
        if (job->state != JOB_QUEUED)
            continue;
        if (!best ||
            (policy == POLICY_PRIORITY_AGING &&
             scheduler_effective_priority(job, now) > scheduler_effective_priority(best, now)) ||
            ((policy == POLICY_FIFO ||
              scheduler_effective_priority(job, now) == scheduler_effective_priority(best, now)) &&
             job->sequence < best->sequence))
            best = job;
    }
    return best;
}
