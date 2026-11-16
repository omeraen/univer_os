// Person 2: Declare queue and scheduling interfaces.

#ifndef UNIVER_SCHEDULER_H
#define UNIVER_SCHEDULER_H

#include "jobs.h"

#define SCHEDULER_AGING_MS 5000LL

typedef enum { POLICY_PRIORITY_AGING, POLICY_FIFO } scheduler_policy_t;

const char *scheduler_policy_name(scheduler_policy_t policy);
int scheduler_effective_priority(const job_t *job, long long now);
job_t *scheduler_next(job_table_t *table, scheduler_policy_t policy, long long now);

#endif
