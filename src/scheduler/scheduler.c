#define _POSIX_C_SOURCE 200809L

// Ulugbek - Server & Scheduler.
// Process-local queue: non-preemptive Priority with Aging, FIFO ties.
#include "scheduler.h"

#include <errno.h>
#include <pthread.h>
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
    pthread_mutex_t mutex;
    pthread_cond_t changed;
    bool stopped;

    queued_job_t *queued;
    queued_job_t *active;
    size_t queued_count;
    size_t active_count;
    size_t capacity;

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

/* Detach exactly one active ticket while the scheduler mutex is held. */
static queued_job_t *detach_active_locked(scheduler_t *s, uint64_t ticket)
{
    queued_job_t **link = &s->active;
    while (*link != NULL && (*link)->ticket != ticket)
        link = &(*link)->next;
    if (*link == NULL)
        return NULL;

    queued_job_t *job = *link;
    *link = job->next;
    --s->active_count;
    job->next = NULL;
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

static sched_result_t take_locked(scheduler_t *s, sched_selection_t *out,
                                  sched_eligible_fn eligible, void *context)
{
    if (s->stopped)
        return SCHED_STOPPED;
    if (s->queued == NULL || s->active_count >= s->capacity)
        return SCHED_NO_WORK;
    if (s->next_ticket == 0)
        return SCHED_ID_EXHAUSTED;

    /*
     * Recompute effective priorities when selecting a job. The queue does
     * not need a background polling thread that updates priorities.
     */
    uint64_t now = s->clock_ms(s->clock_context);
    queued_job_t **best = NULL;
    unsigned best_priority = 0;

    for (queued_job_t **link = &s->queued; *link != NULL;
         link = &(*link)->next) {
        if (eligible != NULL && !eligible((*link)->id, context))
            continue;
        unsigned priority = aged_priority(s, *link, now);
        if (best == NULL || priority > best_priority ||
            (priority == best_priority && (*link)->order < (*best)->order)) {
            best = link;
            best_priority = priority;
        }
    }

    if (best == NULL)
        return SCHED_NO_WORK;
    queued_job_t *job = *best;
    *best = job->next;
    --s->queued_count;

    /* Selection and local slot reservation use the same mutex. */
    job->ticket = s->next_ticket++;
    job->next = s->active;
    s->active = job;
    ++s->active_count;

    memset(out, 0, sizeof *out);
    memcpy(out->job_id, job->id, sizeof out->job_id);
    out->ticket = job->ticket;
    out->base_priority = job->priority;
    out->effective_priority = best_priority;
    return SCHED_OK;
}

scheduler_t *scheduler_create(const scheduler_config_t *config)
{
    scheduler_t *s = calloc(1, sizeof *s);
    if (s == NULL)
        return NULL;

    int error = pthread_mutex_init(&s->mutex, NULL);
    if (error != 0) {
        free(s);
        errno = error;
        return NULL;
    }
    error = pthread_cond_init(&s->changed, NULL);
    if (error != 0) {
        pthread_mutex_destroy(&s->mutex);
        free(s);
        errno = error;
        return NULL;
    }

    s->capacity = config != NULL && config->capacity != 0
        ? config->capacity : SCHED_DEFAULT_CAPACITY;
    s->aging_interval_ms = config != NULL && config->aging_interval_ms != 0
        ? config->aging_interval_ms : SCHED_DEFAULT_AGING_MS;
    s->clock_ms = config != NULL && config->clock_ms != NULL
        ? config->clock_ms : monotonic_ms;
    s->clock_context = config != NULL ? config->clock_context : NULL;
    s->next_order = s->next_ticket = 1;

    return s;
}

void scheduler_stop(scheduler_t *s)
{
    if (s == NULL)
        return;
    pthread_mutex_lock(&s->mutex);
    s->stopped = true;
    pthread_cond_broadcast(&s->changed);
    pthread_mutex_unlock(&s->mutex);
}

void scheduler_destroy(scheduler_t *s)
{
    if (s == NULL)
        return;
    free_list(s->queued);
    free_list(s->active);
    pthread_cond_destroy(&s->changed);
    pthread_mutex_destroy(&s->mutex);
    free(s);
}

sched_result_t scheduler_set_capacity(scheduler_t *s, size_t capacity)
{
    if (s == NULL)
        return SCHED_INVALID;

    pthread_mutex_lock(&s->mutex);
    sched_result_t result = SCHED_OK;
    if (s->stopped) {
        result = SCHED_STOPPED;
    } else if (s->capacity != capacity) {
        s->capacity = capacity;
        pthread_cond_broadcast(&s->changed);
    }
    pthread_mutex_unlock(&s->mutex);
    return result;
}

sched_result_t scheduler_enqueue(scheduler_t *s, const char *job_id,
                                 unsigned priority)
{
    if (s == NULL || !valid_job_id(job_id) || priority > SCHED_PRIORITY_MAX)
        return SCHED_INVALID;

    queued_job_t *job = calloc(1, sizeof *job);
    if (job == NULL)
        return SCHED_NO_MEMORY;
    memcpy(job->id, job_id, strlen(job_id) + 1);
    job->priority = priority;

    pthread_mutex_lock(&s->mutex);
    sched_result_t result = SCHED_OK;
    if (s->stopped) {
        result = SCHED_STOPPED;
    } else if (*find_job(&s->queued, job_id) != NULL ||
               *find_job(&s->active, job_id) != NULL) {
        result = SCHED_DUPLICATE;
    } else if (s->next_order == 0) {
        result = SCHED_ID_EXHAUSTED;
    } else {
        job->enqueued_ms = s->clock_ms(s->clock_context);
        job->order = s->next_order++;
        job->next = s->queued;
        s->queued = job;
        ++s->queued_count;
        pthread_cond_broadcast(&s->changed);
    }
    pthread_mutex_unlock(&s->mutex);

    if (result != SCHED_OK)
        free(job);
    return result;
}

sched_result_t scheduler_cancel_queued(scheduler_t *s, const char *job_id)
{
    if (s == NULL || !valid_job_id(job_id))
        return SCHED_INVALID;

    pthread_mutex_lock(&s->mutex);
    queued_job_t **link = find_job(&s->queued, job_id);
    sched_result_t result;
    if (*link != NULL) {
        queued_job_t *job = *link;
        *link = job->next;
        --s->queued_count;
        free(job);
        result = SCHED_OK;
    } else {
        result = *find_job(&s->active, job_id) != NULL
            ? SCHED_BUSY : SCHED_NOT_FOUND;
    }
    pthread_mutex_unlock(&s->mutex);

    return result;
}

sched_result_t scheduler_try_take(scheduler_t *s, sched_selection_t *out)
{
    return scheduler_try_take_matching(s, NULL, NULL, out);
}

sched_result_t scheduler_try_take_matching(scheduler_t *s,
                                          sched_eligible_fn eligible,
                                          void *context, sched_selection_t *out)
{
    if (s == NULL || out == NULL)
        return SCHED_INVALID;

    pthread_mutex_lock(&s->mutex);
    sched_result_t result = take_locked(s, out, eligible, context);
    pthread_mutex_unlock(&s->mutex);
    return result;
}

sched_result_t scheduler_wait_take(scheduler_t *s, sched_selection_t *out)
{
    if (s == NULL || out == NULL)
        return SCHED_INVALID;

    pthread_mutex_lock(&s->mutex);
    sched_result_t result;

    /* A wakeup is not a guarantee of work: always recheck the predicate. */
    while ((result = take_locked(s, out, NULL, NULL)) == SCHED_NO_WORK) {
        if (pthread_cond_wait(&s->changed, &s->mutex) != 0) {
            result = SCHED_SYSTEM_ERROR;
            break;
        }
    }

    pthread_mutex_unlock(&s->mutex);
    return result;
}

sched_result_t scheduler_finish(scheduler_t *s, uint64_t ticket)
{
    if (s == NULL || ticket == 0)
        return SCHED_INVALID;

    pthread_mutex_lock(&s->mutex);
    queued_job_t *job = detach_active_locked(s, ticket);
    if (job == NULL) {
        pthread_mutex_unlock(&s->mutex);
        return SCHED_NOT_FOUND;
    }

    free(job);
    pthread_cond_broadcast(&s->changed);
    pthread_mutex_unlock(&s->mutex);
    return SCHED_OK;
}

sched_result_t scheduler_requeue(scheduler_t *s, uint64_t ticket)
{
    if (s == NULL || ticket == 0)
        return SCHED_INVALID;

    pthread_mutex_lock(&s->mutex);
    queued_job_t *job = detach_active_locked(s, ticket);
    if (job == NULL) {
        pthread_mutex_unlock(&s->mutex);
        return SCHED_NOT_FOUND;
    }

    /* Keep enqueued_ms, order and priority: this is not a new enqueue. */
    job->ticket = 0;
    job->next = s->queued;
    s->queued = job;
    ++s->queued_count;

    pthread_cond_broadcast(&s->changed);
    pthread_mutex_unlock(&s->mutex);
    return SCHED_OK;
}

void scheduler_get_stats(scheduler_t *s, sched_stats_t *stats)
{
    if (stats == NULL)
        return;
    memset(stats, 0, sizeof *stats);
    if (s == NULL)
        return;

    pthread_mutex_lock(&s->mutex);
    stats->queued = s->queued_count;
    stats->active = s->active_count;
    stats->capacity = s->capacity;
    /* A reduced capacity may temporarily be smaller than active_count. */
    stats->free_slots = s->active_count < s->capacity
        ? s->capacity - s->active_count : 0;
    stats->stopped = s->stopped;
    pthread_mutex_unlock(&s->mutex);
}
