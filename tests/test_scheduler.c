#define _POSIX_C_SOURCE 200809L

// Ulugbek - independent, process-local scheduler checks with mock labels.
#include "scheduler.h"

#include <assert.h>
#include <inttypes.h>
#include <pthread.h>
#include <sched.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

static uint64_t fake_clock(void *context)
{
    return *(uint64_t *)context;
}

static scheduler_t *new_scheduler(uint64_t *clock, size_t capacity)
{
    scheduler_config_t config = {
        .aging_interval_ms = 1000,
        .capacity = capacity,
        .clock_ms = fake_clock,
        .clock_context = clock
    };
    scheduler_t *s = scheduler_create(&config);
    assert(s != NULL);
    return s;
}

static sched_selection_t take(scheduler_t *s, const char *expected)
{
    sched_selection_t selection;
    assert(scheduler_try_take(s, &selection) == SCHED_OK);
    assert(strcmp(selection.job_id, expected) == 0);
    return selection;
}

static void finish(scheduler_t *s, sched_selection_t selection)
{
    assert(scheduler_finish(s, selection.ticket) == SCHED_OK);
}

static void test_priority_and_aging(void)
{
    uint64_t now = 0;
    scheduler_t *s = new_scheduler(&now, 1);

    assert(scheduler_enqueue(s, "A", 2) == SCHED_OK);
    assert(scheduler_enqueue(s, "B", 9) == SCHED_OK);
    assert(scheduler_enqueue(s, "C", 5) == SCHED_OK);
    assert(scheduler_enqueue(s, "D", 5) == SCHED_OK);

    sched_selection_t a = take(s, "B");
    assert(a.effective_priority == 9);
    finish(s, a);
    finish(s, take(s, "C")); /* FIFO for equal priorities */
    finish(s, take(s, "D"));
    finish(s, take(s, "A"));

    assert(scheduler_enqueue(s, "old-low", 1) == SCHED_OK);
    now = 8000;
    assert(scheduler_enqueue(s, "new-high", 9) == SCHED_OK);
    a = take(s, "old-low");
    assert(a.base_priority == 1 && a.effective_priority == 9);
    printf("aging trace: at %" PRIu64 " ms, %s base=%u effective=%u "
           "selected before the newer priority-9 label\n",
           now, a.job_id, a.base_priority, a.effective_priority);
    finish(s, a);
    finish(s, take(s, "new-high"));

    now = 9000;
    assert(scheduler_enqueue(s, "long-wait", 0) == SCHED_OK);
    now = UINT64_MAX;
    a = take(s, "long-wait");
    assert(a.effective_priority == 9);
    finish(s, a);

    assert(scheduler_try_take(s, &a) == SCHED_NO_WORK);
    scheduler_destroy(s);
    puts("PASS priority order, FIFO ties, aging and saturation");
}

static void test_capacity_and_cancellation(void)
{
    uint64_t now = 0;
    scheduler_t *s = new_scheduler(&now, 2);

    assert(scheduler_enqueue(s, "A", 4) == SCHED_OK);
    assert(scheduler_enqueue(s, "B", 4) == SCHED_OK);
    assert(scheduler_enqueue(s, "C", 4) == SCHED_OK);
    assert(scheduler_enqueue(s, "D", 4) == SCHED_OK);

    sched_selection_t a = take(s, "A");
    sched_selection_t b = take(s, "B");
    assert(a.ticket != b.ticket);

    sched_selection_t unused;
    assert(scheduler_try_take(s, &unused) == SCHED_NO_WORK);
    assert(scheduler_cancel_queued(s, "A") == SCHED_BUSY);
    assert(scheduler_enqueue(s, "A", 9) == SCHED_DUPLICATE);
    assert(scheduler_cancel_queued(s, "D") == SCHED_OK);
    assert(scheduler_cancel_queued(s, "D") == SCHED_NOT_FOUND);

    sched_stats_t stats;
    scheduler_get_stats(s, &stats);
    assert(stats.queued == 1 && stats.active == 2 && stats.free_slots == 0);

    finish(s, a);
    sched_selection_t c = take(s, "C");
    assert(c.ticket != a.ticket);
    assert(scheduler_finish(s, a.ticket) == SCHED_NOT_FOUND);

    scheduler_get_stats(s, &stats);
    assert(stats.queued == 0 && stats.active == 2 && stats.free_slots == 0);

    finish(s, b);
    finish(s, c);
    scheduler_get_stats(s, &stats);
    assert(stats.queued == 0 && stats.active == 0 &&
           stats.capacity == 2 && stats.free_slots == 2);

    scheduler_destroy(s);
    puts("PASS local capacity, queued cancellation, and stale-ticket rejection");
}

static void test_dynamic_local_capacity(void)
{
    uint64_t now = 0;
    scheduler_t *s = new_scheduler(&now, 2);
    assert(scheduler_set_capacity(NULL, 0) == SCHED_INVALID);

    assert(scheduler_enqueue(s, "A", 4) == SCHED_OK);
    assert(scheduler_enqueue(s, "B", 4) == SCHED_OK);
    assert(scheduler_enqueue(s, "C", 4) == SCHED_OK);
    assert(scheduler_enqueue(s, "D", 4) == SCHED_OK);
    sched_selection_t a = take(s, "A");
    sched_selection_t b = take(s, "B");
    sched_selection_t unused;
    sched_stats_t stats;

    /* Reducing a limit never discards already selected local labels. */
    assert(scheduler_set_capacity(s, 1) == SCHED_OK);
    scheduler_get_stats(s, &stats);
    assert(stats.capacity == 1 && stats.active == 2 && stats.free_slots == 0);
    assert(scheduler_try_take(s, &unused) == SCHED_NO_WORK);

    assert(scheduler_set_capacity(s, 0) == SCHED_OK);
    finish(s, a);
    finish(s, b);
    scheduler_get_stats(s, &stats);
    assert(stats.capacity == 0 && stats.active == 0 &&
           stats.queued == 2 && stats.free_slots == 0);
    assert(scheduler_try_take(s, &unused) == SCHED_NO_WORK);

    assert(scheduler_set_capacity(s, 1) == SCHED_OK);
    sched_selection_t c = take(s, "C");
    assert(scheduler_try_take(s, &unused) == SCHED_NO_WORK);
    assert(scheduler_set_capacity(s, 3) == SCHED_OK);
    sched_selection_t d = take(s, "D");
    scheduler_get_stats(s, &stats);
    assert(stats.capacity == 3 && stats.active == 2 && stats.free_slots == 1);

    finish(s, c);
    finish(s, d);
    scheduler_stop(s);
    assert(scheduler_set_capacity(s, 2) == SCHED_STOPPED);
    scheduler_destroy(s);
    puts("PASS dynamic local capacity, pause, shrink and resume");
}

static void test_requeue_preserves_order_and_age(void)
{
    uint64_t now = 100;
    scheduler_t *s = new_scheduler(&now, 1);
    assert(scheduler_enqueue(s, "old", 1) == SCHED_OK);
    sched_selection_t original = take(s, "old");

    now = 8100;
    assert(scheduler_enqueue(s, "new-high", 9) == SCHED_OK);
    assert(scheduler_requeue(s, original.ticket) == SCHED_OK);
    assert(scheduler_requeue(s, original.ticket) == SCHED_NOT_FOUND);
    assert(scheduler_finish(s, original.ticket) == SCHED_NOT_FOUND);
    assert(scheduler_requeue(s, 0) == SCHED_INVALID);

    sched_stats_t stats;
    scheduler_get_stats(s, &stats);
    assert(stats.queued == 2 && stats.active == 0 && stats.free_slots == 1);

    /* The original enqueue time and order win the priority-9 tie. */
    sched_selection_t returned = take(s, "old");
    assert(returned.ticket != original.ticket);
    assert(returned.base_priority == 1 && returned.effective_priority == 9);
    finish(s, returned);
    finish(s, take(s, "new-high"));

    assert(scheduler_enqueue(s, "fifo-first", 4) == SCHED_OK);
    assert(scheduler_enqueue(s, "fifo-second", 4) == SCHED_OK);
    original = take(s, "fifo-first");
    assert(scheduler_requeue(s, original.ticket) == SCHED_OK);
    returned = take(s, "fifo-first");
    assert(returned.ticket != original.ticket);
    finish(s, returned);
    finish(s, take(s, "fifo-second"));

    scheduler_destroy(s);
    puts("PASS local rollback preserves aging and FIFO, invalidates old ticket");
}

static void test_validation_and_stop(void)
{
    uint64_t now = 0;
    scheduler_t *s = new_scheduler(&now, 1);

    assert(scheduler_enqueue(s, "T12-1", 3) == SCHED_OK);
    assert(scheduler_enqueue(s, "T12-1", 4) == SCHED_DUPLICATE);
    assert(scheduler_enqueue(s, "invalid id", 5) == SCHED_INVALID);
    assert(scheduler_enqueue(s, "", 5) == SCHED_INVALID);
    assert(scheduler_enqueue(s, "T12-2", 10) == SCHED_INVALID);
    char long_id[SCHED_JOB_ID_BYTES + 1];
    memset(long_id, 'x', sizeof long_id - 1);
    long_id[sizeof long_id - 1] = '\0';
    assert(scheduler_enqueue(s, long_id, 0) == SCHED_INVALID);
    assert(scheduler_finish(s, 0) == SCHED_INVALID);

    sched_selection_t a = take(s, "T12-1");
    scheduler_stop(s);
    assert(scheduler_enqueue(s, "T12-3", 5) == SCHED_STOPPED);
    sched_selection_t unused;
    assert(scheduler_try_take(s, &unused) == SCHED_STOPPED);
    /* Existing local selections can be released during cleanup. */
    finish(s, a);

    sched_stats_t stats;
    scheduler_get_stats(s, &stats);
    assert(stats.stopped && stats.active == 0);
    scheduler_destroy(s);
    puts("PASS invalid input, duplicate labels, and stop");
}

static void pause_briefly(void)
{
    struct timespec delay = { .tv_nsec = 10000000 };
    nanosleep(&delay, NULL);
}

typedef struct {
    scheduler_t *scheduler;
    atomic_bool entered;
    atomic_bool returned;
    sched_result_t result;
    sched_selection_t selection;
} waiter_t;

static void init_waiter(waiter_t *waiter, scheduler_t *s)
{
    waiter->scheduler = s;
    atomic_init(&waiter->entered, false);
    atomic_init(&waiter->returned, false);
}

static void *wait_for_work(void *context)
{
    waiter_t *waiter = context;
    atomic_store(&waiter->entered, true);
    waiter->result = scheduler_wait_take(waiter->scheduler, &waiter->selection);
    atomic_store(&waiter->returned, true);
    return NULL;
}

static void wait_until_entered(waiter_t *waiter)
{
    while (!atomic_load(&waiter->entered))
        pause_briefly();
    pause_briefly();
    assert(!atomic_load(&waiter->returned));
}

static void test_condition_variable(void)
{
    scheduler_t *s = scheduler_create(NULL);
    assert(s != NULL);

    waiter_t first = {0};
    init_waiter(&first, s);
    pthread_t thread;
    assert(pthread_create(&thread, NULL, wait_for_work, &first) == 0);
    wait_until_entered(&first);

    assert(scheduler_enqueue(s, "first", 0) == SCHED_OK);
    assert(pthread_join(thread, NULL) == 0);
    assert(first.result == SCHED_OK &&
           strcmp(first.selection.job_id, "first") == 0);

    assert(scheduler_enqueue(s, "second", 0) == SCHED_OK);
    waiter_t second = {0};
    init_waiter(&second, s);
    assert(pthread_create(&thread, NULL, wait_for_work, &second) == 0);
    wait_until_entered(&second); /* the only local slot is still occupied */

    finish(s, first.selection);
    assert(pthread_join(thread, NULL) == 0);
    assert(second.result == SCHED_OK &&
           strcmp(second.selection.job_id, "second") == 0);
    finish(s, second.selection);

    waiter_t stopped = {0};
    init_waiter(&stopped, s);
    assert(pthread_create(&thread, NULL, wait_for_work, &stopped) == 0);
    wait_until_entered(&stopped);
    scheduler_stop(s);
    assert(pthread_join(thread, NULL) == 0);
    assert(stopped.result == SCHED_STOPPED);

    scheduler_destroy(s);
    puts("PASS condition-variable wakeup on enqueue, free capacity, and stop");
}

static void test_capacity_and_requeue_wakeups(void)
{
    scheduler_t *s = scheduler_create(NULL);
    assert(s != NULL);
    assert(scheduler_set_capacity(s, 0) == SCHED_OK);
    assert(scheduler_enqueue(s, "paused", 0) == SCHED_OK);

    waiter_t first = {0};
    pthread_t thread;
    init_waiter(&first, s);
    assert(pthread_create(&thread, NULL, wait_for_work, &first) == 0);
    wait_until_entered(&first);

    assert(scheduler_set_capacity(s, 1) == SCHED_OK);
    assert(pthread_join(thread, NULL) == 0);
    assert(first.result == SCHED_OK &&
           strcmp(first.selection.job_id, "paused") == 0);

    /* Returning the active label creates both pending work and a free slot. */
    waiter_t second = {0};
    init_waiter(&second, s);
    assert(pthread_create(&thread, NULL, wait_for_work, &second) == 0);
    wait_until_entered(&second);
    assert(scheduler_requeue(s, first.selection.ticket) == SCHED_OK);
    assert(pthread_join(thread, NULL) == 0);
    assert(second.result == SCHED_OK &&
           strcmp(second.selection.job_id, "paused") == 0);
    assert(second.selection.ticket != first.selection.ticket);
    assert(scheduler_finish(s, first.selection.ticket) == SCHED_NOT_FOUND);

    /* Stop permits returning local tickets but prevents further selection. */
    scheduler_stop(s);
    assert(scheduler_requeue(s, second.selection.ticket) == SCHED_OK);
    sched_selection_t unused;
    assert(scheduler_try_take(s, &unused) == SCHED_STOPPED);
    scheduler_destroy(s);
    puts("PASS condition-variable wakeup on capacity change and local rollback");
}

enum { PRODUCERS = 8, PER_PRODUCER = 25, CONSUMERS = 4,
       LOCAL_CAPACITY = 3, TOTAL = PRODUCERS * PER_PRODUCER };

typedef struct {
    scheduler_t *scheduler;
    pthread_mutex_t mutex;
    bool seen[TOTAL];
    unsigned active;
} load_t;

typedef struct {
    load_t *load;
    unsigned index;
} producer_t;

static void *produce(void *context)
{
    producer_t *producer = context;
    for (unsigned i = 0; i < PER_PRODUCER; ++i) {
        char id[SCHED_JOB_ID_BYTES];
        unsigned index = producer->index * PER_PRODUCER + i;
        snprintf(id, sizeof id, "meta-%u", index);
        assert(scheduler_enqueue(producer->load->scheduler, id, index % 10)
               == SCHED_OK);
    }
    return NULL;
}

static void *consume(void *context)
{
    load_t *load = context;
    for (unsigned i = 0; i < TOTAL / CONSUMERS; ++i) {
        sched_selection_t a;
        assert(scheduler_wait_take(load->scheduler, &a) == SCHED_OK);
        assert(strncmp(a.job_id, "meta-", 5) == 0);
        unsigned index = (unsigned)strtoul(a.job_id + 5, NULL, 10);
        assert(index < TOTAL);

        pthread_mutex_lock(&load->mutex);
        assert(!load->seen[index]);
        load->seen[index] = true;
        assert(++load->active <= LOCAL_CAPACITY);
        pthread_mutex_unlock(&load->mutex);

        sched_yield();

        pthread_mutex_lock(&load->mutex);
        --load->active;
        pthread_mutex_unlock(&load->mutex);
        finish(load->scheduler, a);
    }
    return NULL;
}

static void test_concurrent_load(void)
{
    scheduler_config_t config = { .capacity = LOCAL_CAPACITY };
    load_t load = { .scheduler = scheduler_create(&config) };
    assert(load.scheduler != NULL);
    assert(pthread_mutex_init(&load.mutex, NULL) == 0);

    pthread_t producers[PRODUCERS], consumers[CONSUMERS];
    producer_t arguments[PRODUCERS];
    for (unsigned i = 0; i < CONSUMERS; ++i)
        assert(pthread_create(&consumers[i], NULL, consume, &load) == 0);
    for (unsigned i = 0; i < PRODUCERS; ++i) {
        arguments[i] = (producer_t){ .load = &load, .index = i };
        assert(pthread_create(&producers[i], NULL, produce, &arguments[i]) == 0);
    }
    for (unsigned i = 0; i < PRODUCERS; ++i)
        assert(pthread_join(producers[i], NULL) == 0);
    for (unsigned i = 0; i < CONSUMERS; ++i)
        assert(pthread_join(consumers[i], NULL) == 0);

    for (unsigned i = 0; i < TOTAL; ++i)
        assert(load.seen[i]);
    sched_stats_t stats;
    scheduler_get_stats(load.scheduler, &stats);
    assert(stats.queued == 0 && stats.active == 0 &&
           stats.free_slots == LOCAL_CAPACITY);

    pthread_mutex_destroy(&load.mutex);
    scheduler_destroy(load.scheduler);
    printf("PASS %u mock labels, %u producers, %u consumers, capacity %u; "
           "no duplicates or overbooking\n",
           (unsigned)TOTAL, (unsigned)PRODUCERS, (unsigned)CONSUMERS,
           (unsigned)LOCAL_CAPACITY);
}

int main(void)
{
    test_priority_and_aging();
    test_capacity_and_cancellation();
    test_dynamic_local_capacity();
    test_requeue_preserves_order_and_age();
    test_validation_and_stop();
    test_condition_variable();
    test_capacity_and_requeue_wakeups();
    test_concurrent_load();
    return 0;
}
