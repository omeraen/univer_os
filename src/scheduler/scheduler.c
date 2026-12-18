#define _POSIX_C_SOURCE 200809L

// Ulugbek - Server & Scheduler.
// Process-local queue: non-preemptive Priority with Aging, FIFO ties.
#include "scheduler_internal.h"

#include <stdbool.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

typedef struct queued_job {
    char id[SCHED_JOB_ID_BYTES];
    unsigned priority;
    uint64_t enqueued_ms;
    uint64_t order;
    uint64_t ticket;
    struct queued_job *next;
} queued_job_t;

struct scheduler {
    queued_job_t *queued;
    /* Preserve the original age and FIFO order until finish or retry. */
    queued_job_t *active;

    uint64_t next_order;
    uint64_t next_ticket;
    uint64_t aging_interval_ms;
    uint64_t (*clock_ms)(void *);
    void *clock_context;
};

static uint64_t monotonic_ms(void *context)
{
    (void)context;
    struct timespec now;
    if (clock_gettime(CLOCK_MONOTONIC, &now) != 0)
        return 0;
    return (uint64_t)now.tv_sec * UINT64_C(1000) +
           (uint64_t)now.tv_nsec / UINT64_C(1000000);
}

static bool valid_job_id(const char *id)
{
    if (id == NULL)
        return false;

    size_t n = strnlen(id, SCHED_JOB_ID_BYTES);
    if (n == 0 || n == SCHED_JOB_ID_BYTES)
        return false;

    /* IDs are short opaque labels, never command text. */
    for (size_t i = 0; i < n; ++i) {
        unsigned char c = (unsigned char)id[i];
        if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
              (c >= '0' && c <= '9') || c == '-' || c == '_'))
            return false;
    }
    return true;
}

/* Return the link to a node, which also makes removal straightforward. */
static queued_job_t **find_job(queued_job_t **list, const char *id)
{
    while (*list != NULL && strcmp((*list)->id, id) != 0)
        list = &(*list)->next;
    return list;
}

static queued_job_t *detach_active(scheduler_t *s, uint64_t ticket)
{
    queued_job_t **link = &s->active;
    while (*link != NULL && (*link)->ticket != ticket)
        link = &(*link)->next;
    if (*link == NULL)
        return NULL;

    queued_job_t *job = *link;
    *link = job->next;
    return job;
}

static unsigned aged_priority(const scheduler_t *s, const queued_job_t *job,
                              uint64_t now)
{
    uint64_t elapsed = now >= job->enqueued_ms ? now - job->enqueued_ms : 0;
    uint64_t bonus = elapsed / s->aging_interval_ms;
    unsigned room = SCHED_PRIORITY_MAX - job->priority;

    /* Cap at 9 before converting, avoiding arithmetic overflow. */
    return bonus >= room ? SCHED_PRIORITY_MAX : job->priority + (unsigned)bonus;
}

static void free_list(queued_job_t *job)
{
    while (job != NULL) {
        queued_job_t *next = job->next;
        free(job);
        job = next;
    }
}

scheduler_t *scheduler_create(const scheduler_config_t *config)
{
    scheduler_t *s = calloc(1, sizeof *s);
    if (s == NULL)
        return NULL;

    s->aging_interval_ms = config != NULL && config->aging_interval_ms != 0
        ? config->aging_interval_ms : SCHED_DEFAULT_AGING_MS;
    s->clock_ms = config != NULL && config->clock_ms != NULL
        ? config->clock_ms : monotonic_ms;
    s->clock_context = config != NULL ? config->clock_context : NULL;
    s->next_order = s->next_ticket = 1;

    return s;
}

void scheduler_destroy(scheduler_t *s)
{
    if (s == NULL)
        return;
    free_list(s->queued);
    free_list(s->active);
    free(s);
}

static sched_result_t enqueue(scheduler_t *s, const char *job_id,
                              unsigned priority, bool check_duplicate)
{
    if (s == NULL || !valid_job_id(job_id) || priority > SCHED_PRIORITY_MAX)
        return SCHED_INVALID;

    if (check_duplicate && (*find_job(&s->queued, job_id) != NULL ||
                            *find_job(&s->active, job_id) != NULL))
        return SCHED_DUPLICATE;
    if (s->next_order == 0)
        return SCHED_ID_EXHAUSTED;

    queued_job_t *job = calloc(1, sizeof *job);
    if (job == NULL)
        return SCHED_NO_MEMORY;
    memcpy(job->id, job_id, strlen(job_id) + 1);
    job->priority = priority;
    job->enqueued_ms = s->clock_ms(s->clock_context);
    job->order = s->next_order++;
    job->next = s->queued;
    s->queued = job;
    return SCHED_OK;
}

sched_result_t scheduler_enqueue(scheduler_t *s, const char *job_id,
                                 unsigned priority)
{
    return enqueue(s, job_id, priority, true);
}

sched_result_t scheduler_enqueue_unique(scheduler_t *s, const char *job_id,
                                        unsigned priority)
{
    return enqueue(s, job_id, priority, false);
}

sched_result_t scheduler_cancel_queued(scheduler_t *s, const char *job_id)
{
    if (s == NULL || !valid_job_id(job_id))
        return SCHED_INVALID;

    queued_job_t **link = find_job(&s->queued, job_id);
    if (*link == NULL)
        return *find_job(&s->active, job_id) != NULL ? SCHED_BUSY : SCHED_NOT_FOUND;

    queued_job_t *job = *link;
    *link = job->next;
    free(job);
    return SCHED_OK;
}

sched_result_t scheduler_try_take(scheduler_t *s, sched_selection_t *out)
{
    if (s == NULL || out == NULL)
        return SCHED_INVALID;
    if (s->queued == NULL)
        return SCHED_NO_WORK;
    if (s->next_ticket == 0)
        return SCHED_ID_EXHAUSTED;

    /* Compare all pending jobs at the same instant. */
    uint64_t now = s->clock_ms(s->clock_context);
    queued_job_t **best = &s->queued;
    unsigned best_priority = aged_priority(s, *best, now);

    for (queued_job_t **link = &s->queued->next; *link != NULL;
         link = &(*link)->next) {
        unsigned priority = aged_priority(s, *link, now);
        if (priority > best_priority ||
            (priority == best_priority && (*link)->order < (*best)->order)) {
            best = link;
            best_priority = priority;
        }
    }

    queued_job_t *job = *best;
    *best = job->next;
    job->ticket = s->next_ticket++;
    job->next = s->active;
    s->active = job;

    memset(out, 0, sizeof *out);
    memcpy(out->job_id, job->id, sizeof out->job_id);
    out->ticket = job->ticket;
    out->base_priority = job->priority;
    out->effective_priority = best_priority;
    return SCHED_OK;
}

sched_result_t scheduler_finish(scheduler_t *s, uint64_t ticket)
{
    if (s == NULL || ticket == 0)
        return SCHED_INVALID;

    queued_job_t *job = detach_active(s, ticket);
    if (job == NULL)
        return SCHED_NOT_FOUND;

    free(job);
    return SCHED_OK;
}

sched_result_t scheduler_requeue(scheduler_t *s, uint64_t ticket)
{
    if (s == NULL || ticket == 0)
        return SCHED_INVALID;

    queued_job_t *job = detach_active(s, ticket);
    if (job == NULL)
        return SCHED_NOT_FOUND;

    job->ticket = 0;
    job->next = s->queued;
    s->queued = job;
    return SCHED_OK;
}
