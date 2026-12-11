#include "dispatch.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

enum { BUCKETS = 257, MAX_PENDING_AND_ACTIVE = 4096, MAX_OFFERS = 128 };

struct offer { struct offer *next; char command[]; };
struct dispatch_worker {
    dispatcher_t *dispatcher;
    struct dispatch_worker *next;
    size_t capacity, active, offer_count;
    struct offer *offers;
};
struct job {
    struct job *next;
    dispatch_worker_t *owner;
    uint64_t ticket;
    unsigned timeout_s;
    dispatch_job_state_t state;
    bool cancel_requested;
    bool output_saved;
    char outcome[64];
    char id[SCHED_JOB_ID_BYTES];
    char command[];
};
struct dispatcher {
    scheduler_t *queue;
    dispatch_worker_t *workers;
    size_t total_capacity, active_jobs;
    struct job *buckets[BUCKETS];
};

static struct job **job_link(dispatcher_t *d, const char *id)
{
    unsigned hash = 0;
    for (const unsigned char *p = (const unsigned char *)id; *p; ++p)
        hash = hash * 31U + *p;
    struct job **link = &d->buckets[hash % BUCKETS];
    while (*link && strcmp((*link)->id, id) != 0)
        link = &(*link)->next;
    return link;
}

static bool valid_command(const char *command)
{
    return command && *command && strlen(command) <= DISPATCH_COMMAND_MAX &&
           strpbrk(command, "\r\n") == NULL;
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

dispatcher_t *dispatcher_create(void)
{
    dispatcher_t *d = calloc(1, sizeof *d);
    if (!d) return NULL;
    d->queue = scheduler_create(NULL);
    if (!d->queue) { free(d); return NULL; }
    (void)scheduler_set_capacity(d->queue, 0);
    return d;
}

sched_result_t dispatcher_enqueue(dispatcher_t *d, const char *id,
                                  unsigned timeout_s, unsigned priority,
                                  const char *command)
{
    if (!d || !id || strlen(id) >= SCHED_JOB_ID_BYTES || timeout_s == 0 ||
        priority > SCHED_PRIORITY_MAX || !valid_command(command))
        return SCHED_INVALID;
    struct job **link = job_link(d, id);
    if (*link) return SCHED_DUPLICATE;
    if (d->active_jobs == MAX_PENDING_AND_ACTIVE) return SCHED_BUSY;
    struct job *job = calloc(1, sizeof *job + strlen(command) + 1);
    if (!job) return SCHED_NO_MEMORY;
    sched_result_t result = scheduler_enqueue(d->queue, id, priority);
    if (result != SCHED_OK) { free(job); return result; }
    strcpy(job->id, id);
    strcpy(job->command, command);
    job->timeout_s = timeout_s;
    job->state = DISPATCH_QUEUED;
    *link = job;
    ++d->active_jobs;
    return SCHED_OK;
}

sched_result_t dispatcher_register(dispatcher_t *d, size_t capacity,
                                   dispatch_worker_t **out)
{
    if (!d || !out || !capacity || capacity > SIZE_MAX - d->total_capacity)
        return SCHED_INVALID;
    dispatch_worker_t *w = calloc(1, sizeof *w);
    if (!w) return SCHED_NO_MEMORY;
    w->capacity = capacity;
    w->dispatcher = d;
    w->next = d->workers;
    d->workers = w;
    d->total_capacity += capacity;
    (void)scheduler_set_capacity(d->queue, d->total_capacity);
    *out = w;
    return SCHED_OK;
}

static bool offers(const dispatch_worker_t *w, const char *command)
{
    for (const struct offer *o = w->offers; o; o = o->next)
        if (strcmp(o->command, command) == 0) return true;
    return false;
}

sched_result_t dispatcher_offer(dispatch_worker_t *w, const char *command)
{
    if (!w || !valid_command(command)) return SCHED_INVALID;
    if (offers(w, command)) return SCHED_OK;
    if (w->offer_count == MAX_OFFERS) return SCHED_BUSY;
    struct offer *o = malloc(sizeof *o + strlen(command) + 1);
    if (!o) return SCHED_NO_MEMORY;
    strcpy(o->command, command);
    o->next = w->offers;
    w->offers = o;
    ++w->offer_count;
    return SCHED_OK;
}

static bool eligible(const char *id, void *context)
{
    dispatch_worker_t *w = context;
    struct job *job = *job_link(w->dispatcher, id);
    return job && job->state == DISPATCH_QUEUED && offers(w, job->command);
}

sched_result_t dispatcher_next(dispatch_worker_t *w, dispatch_assignment_t *assignment)
{
    if (!w || !assignment) return SCHED_INVALID;
    if (w->active >= w->capacity || !w->offers) return SCHED_NO_WORK;
    sched_selection_t selection;
    sched_result_t result = scheduler_try_take_matching(w->dispatcher->queue,
                                                         eligible, w, &selection);
    if (result != SCHED_OK) return result;
    struct job *job = *job_link(w->dispatcher, selection.job_id);
    if (!job) { (void)scheduler_requeue(w->dispatcher->queue, selection.ticket); return SCHED_SYSTEM_ERROR; }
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
        job->owner = NULL;
        job->ticket = 0;
        job->state = DISPATCH_FINISHED;
        job->cancel_requested = false;
        snprintf(job->outcome, sizeof job->outcome, "%s", outcome);
        if (w->active) --w->active;
        if (d->active_jobs) --d->active_jobs;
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
    sched_result_t result = scheduler_requeue(w->dispatcher->queue, ticket);
    if (result == SCHED_OK) {
        job->owner = NULL;
        job->ticket = 0;
        job->state = DISPATCH_QUEUED;
        job->cancel_requested = false;
        job->output_saved = false;
        if (w->active) --w->active;
    }
    return result;
}

sched_result_t dispatcher_restore_finished(dispatcher_t *d, const char *id,
                                           unsigned timeout_s, unsigned priority,
                                           const char *command, const char *outcome)
{
    if (!d || !id || strlen(id) >= SCHED_JOB_ID_BYTES || !timeout_s ||
        priority > SCHED_PRIORITY_MAX || !valid_command(command) || !valid_outcome(outcome))
        return SCHED_INVALID;
    struct job **link = job_link(d, id);
    if (*link) return SCHED_DUPLICATE;
    struct job *job = calloc(1, sizeof *job + strlen(command) + 1);
    if (!job) return SCHED_NO_MEMORY;
    strcpy(job->id, id);
    strcpy(job->command, command);
    job->timeout_s = timeout_s;
    job->state = DISPATCH_FINISHED;
    job->output_saved = true;
    strcpy(job->outcome, outcome);
    *link = job;
    return SCHED_OK;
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
        if (d->active_jobs) --d->active_jobs;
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

void dispatcher_disconnect(dispatch_worker_t *w)
{
    if (!w) return;
    dispatcher_t *d = w->dispatcher;
    d->total_capacity -= w->capacity;
    (void)scheduler_set_capacity(d->queue, d->total_capacity);
    for (size_t i = 0; i < BUCKETS; ++i) {
        for (struct job *job = d->buckets[i]; job; job = job->next) {
            if (job->owner == w && job->state == DISPATCH_RUNNING) {
                (void)scheduler_requeue(d->queue, job->ticket);
                job->owner = NULL;
                job->ticket = 0;
                job->state = DISPATCH_QUEUED;
                job->cancel_requested = false;
                job->output_saved = false;
                if (w->active) --w->active;
            }
        }
    }
    dispatch_worker_t **link = &d->workers;
    while (*link && *link != w) link = &(*link)->next;
    if (*link) *link = w->next;
    while (w->offers) { struct offer *n = w->offers->next; free(w->offers); w->offers = n; }
    free(w);
}

void dispatcher_destroy(dispatcher_t *d)
{
    if (!d) return;
    while (d->workers) dispatcher_disconnect(d->workers);
    for (size_t i = 0; i < BUCKETS; ++i) {
        while (d->buckets[i]) { struct job *n = d->buckets[i]->next; free(d->buckets[i]); d->buckets[i] = n; }
    }
    scheduler_destroy(d->queue);
    free(d);
}
