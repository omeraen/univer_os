#include "dispatch.h"

#include <stdlib.h>
#include <string.h>

enum { BUCKETS = 257, MAX_PENDING_AND_ACTIVE = 4096, MAX_OFFERS = 128 };

struct offer {
    struct offer *next;
    char command[];
};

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
    char id[SCHED_JOB_ID_BYTES];
    char command[];
};

struct dispatcher {
    scheduler_t *queue;
    dispatch_worker_t *workers;
    size_t total_capacity, jobs;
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

dispatcher_t *dispatcher_create(void)
{
    dispatcher_t *d = calloc(1, sizeof *d);
    if (!d)
        return NULL;
    d->queue = scheduler_create(NULL);
    if (!d->queue) {
        free(d);
        return NULL;
    }
    /* Capacity counts slots belonging to connected workers, from first use. */
    scheduler_set_capacity(d->queue, 0);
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
    if (*link)
        return SCHED_DUPLICATE;
    if (d->jobs == MAX_PENDING_AND_ACTIVE)
        return SCHED_BUSY;
    size_t bytes = strlen(command) + 1;
    struct job *job = calloc(1, sizeof *job + bytes);
    if (!job)
        return SCHED_NO_MEMORY;
    sched_result_t result = scheduler_enqueue(d->queue, id, priority);
    if (result != SCHED_OK) {
        free(job);
        return result;
    }
    memcpy(job->id, id, strlen(id) + 1);
    memcpy(job->command, command, bytes);
    job->timeout_s = timeout_s;
    *link = job;
    ++d->jobs;
    return SCHED_OK;
}

sched_result_t dispatcher_register(dispatcher_t *d, size_t capacity, dispatch_worker_t **out)
{
    if (!d || !out || !capacity || capacity > SIZE_MAX - d->total_capacity)
        return SCHED_INVALID;
    dispatch_worker_t *w = calloc(1, sizeof *w);
    if (!w)
        return SCHED_NO_MEMORY;
    w->capacity = capacity;
    w->dispatcher = d;
    w->next = d->workers;
    d->workers = w;
    d->total_capacity += capacity;
    scheduler_set_capacity(d->queue, d->total_capacity);
    *out = w;
    return SCHED_OK;
}

static bool offers(const dispatch_worker_t *w, const char *command)
{
    for (const struct offer *o = w->offers; o; o = o->next) {
        if (strcmp(o->command, command) == 0)
            return true;
    }
    return false;
}

sched_result_t dispatcher_offer(dispatch_worker_t *w, const char *command)
{
    if (!w || !valid_command(command))
        return SCHED_INVALID;
    if (offers(w, command))
        return SCHED_OK;
    if (w->offer_count == MAX_OFFERS)
        return SCHED_BUSY;
    size_t bytes = strlen(command) + 1;
    struct offer *o = malloc(sizeof *o + bytes);
    if (!o)
        return SCHED_NO_MEMORY;
    memcpy(o->command, command, bytes);
    o->next = w->offers;
    w->offers = o;
    ++w->offer_count;
    return SCHED_OK;
}

static bool eligible(const char *id, void *context)
{
    dispatch_worker_t *w = context;
    struct job *job = *job_link(w->dispatcher, id);
    return job && offers(w, job->command);
}

sched_result_t dispatcher_next(dispatch_worker_t *w, dispatch_assignment_t *assignment)
{
    if (!w || !assignment)
        return SCHED_INVALID;
    if (w->active >= w->capacity || !w->offers)
        return SCHED_NO_WORK;
    sched_selection_t selection;
    sched_result_t result = scheduler_try_take_matching(w->dispatcher->queue,
                                                         eligible, w, &selection);
    if (result != SCHED_OK)
        return result;
    struct job *job = *job_link(w->dispatcher, selection.job_id);
    job->owner = w;
    job->ticket = selection.ticket;
    ++w->active;
    assignment->selection = selection;
    assignment->timeout_s = job->timeout_s;
    assignment->command = job->command;
    return SCHED_OK;
}

sched_result_t dispatcher_finish(dispatch_worker_t *w, const char *id, uint64_t ticket)
{
    if (!w || !id || !ticket)
        return SCHED_INVALID;
    dispatcher_t *d = w->dispatcher;
    struct job **link = job_link(d, id);
    struct job *job = *link;
    if (!job || job->owner != w || job->ticket != ticket)
        return SCHED_NOT_FOUND;
    sched_result_t result = scheduler_finish(d->queue, ticket);
    if (result == SCHED_OK) {
        *link = job->next;
        --w->active;
        --d->jobs;
        free(job);
    }
    return result;
}

void dispatcher_disconnect(dispatch_worker_t *w)
{
    if (!w)
        return;
    dispatcher_t *d = w->dispatcher;
    d->total_capacity -= w->capacity;
    scheduler_set_capacity(d->queue, d->total_capacity);
    for (size_t i = 0; w->active && i < BUCKETS; ++i) {
        for (struct job *job = d->buckets[i]; job; job = job->next) {
            if (job->owner == w) {
                scheduler_requeue(d->queue, job->ticket);
                job->owner = NULL;
                job->ticket = 0;
                --w->active;
            }
        }
    }
    dispatch_worker_t **link = &d->workers;
    while (*link != w)
        link = &(*link)->next;
    *link = w->next;
    while (w->offers) {
        struct offer *next = w->offers->next;
        free(w->offers);
        w->offers = next;
    }
    free(w);
}

void dispatcher_destroy(dispatcher_t *d)
{
    if (!d)
        return;
    while (d->workers)
        dispatcher_disconnect(d->workers);
    for (size_t i = 0; i < BUCKETS; ++i) {
        while (d->buckets[i]) {
            struct job *next = d->buckets[i]->next;
            free(d->buckets[i]);
            d->buckets[i] = next;
        }
    }
    scheduler_destroy(d->queue);
    free(d);
}
