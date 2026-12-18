#include "dispatch.h"
#include "../journal.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

enum { INITIAL_BUCKETS = 257 };

struct dispatch_worker {
    dispatcher_t *dispatcher;
    struct dispatch_worker *next;
    size_t capacity, active;
};
struct job {
    struct job *next;
    /* The submission-order link is needed only until replay is complete,
     * before any worker can own the job. */
    union {
        struct {
            dispatch_worker_t *owner;
            uint64_t ticket;
        };
        struct {
            struct job *next;
            unsigned priority;
            bool dropped;
        } replay;
    };
    unsigned timeout_s;
    dispatch_job_state_t state;
    bool cancel_requested;
    bool output_saved;
    char outcome[64];
    char id[SCHED_JOB_ID_BYTES];
    char command[];
};
struct dispatcher {
    int journal_fd;
    scheduler_t *queue;
    dispatch_worker_t *workers;
    struct job **buckets;
    size_t bucket_count, job_count;
    struct job *replay_head, *replay_tail;
};

static size_t bucket_index(const char *id, size_t count)
{
    unsigned hash = 0;
    for (const unsigned char *p = (const unsigned char *)id; *p; ++p)
        hash = hash * 31U + *p;
    return hash % count;
}

static struct job **job_link(dispatcher_t *d, const char *id)
{
    struct job **link = &d->buckets[bucket_index(id, d->bucket_count)];
    while (*link && strcmp((*link)->id, id) != 0)
        link = &(*link)->next;
    return link;
}

/* Rehash links only. Jobs and borrowed command pointers stay in place. */
static bool grow_table(dispatcher_t *d)
{
    size_t count = d->bucket_count ? 2 * d->bucket_count + 1 : INITIAL_BUCKETS;
    if (count <= d->bucket_count) return false;
    struct job **buckets = calloc(count, sizeof *buckets);
    if (!buckets) return false;
    for (size_t i = 0; i < d->bucket_count; ++i) {
        struct job *job = d->buckets[i];
        while (job) {
            struct job *next = job->next;
            size_t index = bucket_index(job->id, count);
            job->next = buckets[index];
            buckets[index] = job;
            job = next;
        }
    }
    free(d->buckets);
    d->buckets = buckets;
    d->bucket_count = count;
    return true;
}

static bool valid_command(const char *command)
{
    return command && *command && strpbrk(command, "\r\n") == NULL;
}

static bool valid_outcome(const char *outcome)
{
    return outcome && *outcome && strlen(outcome) < sizeof(((struct job *)0)->outcome) &&
           strpbrk(outcome, "\r\n") == NULL;
}

static void fill_info(const struct job *job, dispatch_job_info_t *info)
{
    memset(info, 0, sizeof *info);
    info->state = job->state;
    info->owner = job->owner;
    info->ticket = job->ticket;
    info->cancel_requested = job->cancel_requested;
    info->output_saved = job->output_saved;
    memcpy(info->outcome, job->outcome, sizeof info->outcome);
}

static sched_result_t journal_state(dispatcher_t *d, const char *id, const char *state)
{
    char line[JOURNAL_LINE];
    snprintf(line, sizeof line, "STATE %s %s", id, state);
    return journal_append(d->journal_fd, line) == 0 ? SCHED_OK : SCHED_JOURNAL_ERROR;
}

static sched_result_t before_take(void *context, const char *id)
{
    dispatcher_t *d = context;
    struct job *job = *job_link(d, id);
    if (!job || job->state != DISPATCH_QUEUED) return SCHED_SYSTEM_ERROR;
    return journal_state(d, id, "RUNNING");
}

dispatcher_t *dispatcher_create(int journal_fd)
{
    dispatcher_t *d = calloc(1, sizeof *d);
    if (!d) return NULL;
    if (!grow_table(d)) { free(d); return NULL; }
    d->journal_fd = journal_fd;
    scheduler_config_t config = { .before_take = before_take, .take_context = d };
    d->queue = scheduler_create(&config);
    if (!d->queue) { free(d->buckets); free(d); return NULL; }
    return d;
}

static sched_result_t add_job(dispatcher_t *d, const char *id,
                              unsigned timeout_s, unsigned priority,
                              const char *command, struct job **out)
{
    if (!d || !id || strlen(id) >= SCHED_JOB_ID_BYTES || timeout_s == 0 ||
        priority > SCHED_PRIORITY_MAX || !valid_command(command))
        return SCHED_INVALID;
    struct job **link = job_link(d, id);
    if (*link) return SCHED_DUPLICATE;
    if (d->job_count == d->bucket_count) {
        if (!grow_table(d)) return SCHED_NO_MEMORY;
        link = job_link(d, id);
    }
    struct job *job = calloc(1, sizeof *job + strlen(command) + 1);
    if (!job) return SCHED_NO_MEMORY;
    strcpy(job->id, id);
    strcpy(job->command, command);
    job->timeout_s = timeout_s;
    job->state = DISPATCH_QUEUED;
    *link = job;
    ++d->job_count;
    *out = job;
    return SCHED_OK;
}

static void remove_job(dispatcher_t *d, struct job *job)
{
    struct job **link = job_link(d, job->id);
    *link = job->next;
    --d->job_count;
    free(job);
}

sched_result_t dispatcher_enqueue(dispatcher_t *d, const char *id,
                                  unsigned timeout_s, unsigned priority,
                                  const char *command)
{
    struct job *job;
    sched_result_t result = add_job(d, id, timeout_s, priority, command, &job);
    if (result != SCHED_OK) return result;
    result = scheduler_enqueue_unique(d->queue, id, priority);
    if (result != SCHED_OK) remove_job(d, job);
    return result;
}

sched_result_t dispatcher_register(dispatcher_t *d, size_t capacity,
                                   dispatch_worker_t **out)
{
    if (!d || !out || !capacity)
        return SCHED_INVALID;
    dispatch_worker_t *w = calloc(1, sizeof *w);
    if (!w) return SCHED_NO_MEMORY;
    w->capacity = capacity;
    w->dispatcher = d;
    w->next = d->workers;
    d->workers = w;
    *out = w;
    return SCHED_OK;
}

sched_result_t dispatcher_next(dispatch_worker_t *w, dispatch_assignment_t *assignment)
{
    if (!w || !assignment) return SCHED_INVALID;
    if (w->active >= w->capacity) return SCHED_NO_WORK;
    sched_selection_t selection;
    sched_result_t result = scheduler_try_take(w->dispatcher->queue, &selection);
    if (result != SCHED_OK) return result;
    struct job *job = *job_link(w->dispatcher, selection.job_id);
    job->owner = w;
    job->ticket = selection.ticket;
    job->state = DISPATCH_RUNNING;
    job->cancel_requested = false;
    ++w->active;
    assignment->selection = selection;
    assignment->timeout_s = job->timeout_s;
    assignment->command = job->command;
    return SCHED_OK;
}

static void release_assignment(struct job *job, dispatch_job_state_t state)
{
    --job->owner->active;
    job->owner = NULL;
    job->ticket = 0;
    job->state = state;
    job->cancel_requested = false;
    if (state == DISPATCH_QUEUED) job->output_saved = false;
}

sched_result_t dispatcher_finish(dispatch_worker_t *w, const char *id,
                                  uint64_t ticket, const char *outcome)
{
    if (!w || !id || !ticket || !valid_outcome(outcome)) return SCHED_INVALID;
    dispatcher_t *d = w->dispatcher;
    struct job *job = *job_link(d, id);
    if (!job || job->owner != w || job->ticket != ticket || job->state != DISPATCH_RUNNING)
        return SCHED_NOT_FOUND;
    if (!job->output_saved) return SCHED_BUSY;
    sched_result_t result = scheduler_finish(d->queue, ticket);
    if (result == SCHED_OK) {
        release_assignment(job, DISPATCH_FINISHED);
        snprintf(job->outcome, sizeof job->outcome, "%s", outcome);
    }
    return result;
}

sched_result_t dispatcher_requeue(dispatch_worker_t *w, const char *id,
                                  uint64_t ticket)
{
    if (!w || !id || !ticket) return SCHED_INVALID;
    struct job *job = *job_link(w->dispatcher, id);
    if (!job || job->owner != w || job->ticket != ticket || job->state != DISPATCH_RUNNING)
        return SCHED_NOT_FOUND;
    sched_result_t result = journal_state(w->dispatcher, id, "QUEUED");
    if (result != SCHED_OK) return result;
    result = scheduler_requeue(w->dispatcher->queue, ticket);
    if (result == SCHED_OK) release_assignment(job, DISPATCH_QUEUED);
    return result;
}

sched_result_t dispatcher_replay_submit(dispatcher_t *d, const char *id,
                                        unsigned timeout_s, unsigned priority,
                                        const char *command)
{
    struct job *job;
    sched_result_t result = add_job(d, id, timeout_s, priority, command, &job);
    if (result != SCHED_OK) return result;
    job->replay.priority = priority;
    if (d->replay_tail) d->replay_tail->replay.next = job;
    else d->replay_head = job;
    d->replay_tail = job;
    return SCHED_OK;
}

void dispatcher_replay_state(dispatcher_t *d, const char *id, dispatch_job_state_t state)
{
    struct job *job = *job_link(d, id);
    if (job && !job->replay.dropped && job->state != DISPATCH_FINISHED)
        job->state = state;
}

void dispatcher_replay_finish(dispatcher_t *d, const char *id, const char *outcome)
{
    if (!d || !id || !outcome) return;
    struct job *job = *job_link(d, id);
    if (!job) return;
    job->state = DISPATCH_FINISHED;
    job->output_saved = true;
    snprintf(job->outcome, sizeof job->outcome, "%s", outcome);
}

void dispatcher_replay_drop(dispatcher_t *d, const char *id)
{
    if (!d || !id) return;
    /* Keep the ID reserved until EOF so another SUBMIT cannot revive it. */
    struct job *job = *job_link(d, id);
    if (job) job->replay.dropped = true;
}

sched_result_t dispatcher_replay_next(dispatcher_t *d, const char **id)
{
    if (!d || !id) return SCHED_INVALID;
    while (d->replay_head) {
        struct job *job = d->replay_head;
        d->replay_head = job->replay.next;
        if (!d->replay_head) d->replay_tail = NULL;
        if (job->replay.dropped) {
            remove_job(d, job);
            continue;
        }
        unsigned priority = job->replay.priority;
        job->owner = NULL;
        job->ticket = 0;
        if (job->state == DISPATCH_FINISHED) continue;
        *id = job->id;
        /* Only an interrupted attempt needs a new transition after replay. */
        if (job->state == DISPATCH_RUNNING) {
            sched_result_t r = journal_state(d, job->id, "QUEUED");
            if (r != SCHED_OK) return r;
            job->state = DISPATCH_QUEUED;
        }
        return scheduler_enqueue_unique(d->queue, job->id, priority);
    }
    return SCHED_NO_WORK;
}

sched_result_t dispatcher_mark_output_saved(dispatch_worker_t *w,
                                            const char *id, uint64_t ticket)
{
    if (!w || !id || !ticket) return SCHED_INVALID;
    struct job *job = *job_link(w->dispatcher, id);
    if (!job || job->owner != w || job->ticket != ticket || job->state != DISPATCH_RUNNING)
        return SCHED_NOT_FOUND;
    job->output_saved = true;
    return SCHED_OK;
}

sched_result_t dispatcher_get(dispatcher_t *d, const char *id,
                              dispatch_job_info_t *info)
{
    if (!d || !id || !info) return SCHED_INVALID;
    struct job *job = *job_link(d, id);
    if (!job) return SCHED_NOT_FOUND;
    fill_info(job, info);
    return SCHED_OK;
}

sched_result_t dispatcher_cancel(dispatcher_t *d, const char *id,
                                 dispatch_job_info_t *info)
{
    if (!d || !id || !info) return SCHED_INVALID;
    struct job *job = *job_link(d, id);
    if (!job) return SCHED_NOT_FOUND;
    if (job->state == DISPATCH_FINISHED) { fill_info(job, info); return SCHED_BUSY; }
    if (job->state == DISPATCH_QUEUED) {
        sched_result_t r = scheduler_cancel_queued(d->queue, id);
        if (r != SCHED_OK) return r;
        job->state = DISPATCH_FINISHED;
        strcpy(job->outcome, "CANCELLED");
        fill_info(job, info);
        return SCHED_OK;
    }
    if (job->cancel_requested) { fill_info(job, info); return SCHED_BUSY; }
    job->cancel_requested = true;
    fill_info(job, info);
    return SCHED_OK;
}

bool dispatcher_owns(dispatch_worker_t *w, const char *id, uint64_t ticket)
{
    if (!w || !id || !ticket) return false;
    struct job *job = *job_link(w->dispatcher, id);
    return job && job->owner == w && job->ticket == ticket && job->state == DISPATCH_RUNNING;
}

sched_result_t dispatcher_disconnect(dispatch_worker_t *w)
{
    if (!w) return SCHED_INVALID;
    dispatcher_t *d = w->dispatcher;
    for (size_t i = 0; i < d->bucket_count; ++i) {
        for (struct job *job = d->buckets[i]; job; job = job->next) {
            if (job->owner == w && job->state == DISPATCH_RUNNING) {
                sched_result_t r = dispatcher_requeue(w, job->id, job->ticket);
                if (r != SCHED_OK) return r;
            }
        }
    }
    dispatch_worker_t **link = &d->workers;
    while (*link && *link != w) link = &(*link)->next;
    if (*link) *link = w->next;
    free(w);
    return SCHED_OK;
}

void dispatcher_destroy(dispatcher_t *d)
{
    if (!d) return;
    while (d->workers) {
        dispatch_worker_t *w = d->workers;
        d->workers = w->next;
        free(w);
    }
    for (size_t i = 0; i < d->bucket_count; ++i) {
        while (d->buckets[i]) { struct job *n = d->buckets[i]->next; free(d->buckets[i]); d->buckets[i] = n; }
    }
    free(d->buckets);
    scheduler_destroy(d->queue);
    free(d);
}
