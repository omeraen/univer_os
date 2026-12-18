// Ulugbek - independent, process-local scheduler checks with mock labels.
#include "dispatch.h"

#include <assert.h>
#include <inttypes.h>
#include <stdio.h>
#include <string.h>

static uint64_t fake_clock(void *context)
{
    return *(uint64_t *)context;
}

static scheduler_t *new_scheduler(uint64_t *clock)
{
    scheduler_config_t config = {
        .aging_interval_ms = 1000,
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
    scheduler_t *s = new_scheduler(&now);

    assert(scheduler_enqueue_unique(s, "A", 2) == SCHED_OK);
    assert(scheduler_enqueue_unique(s, "B", 9) == SCHED_OK);
    assert(scheduler_enqueue_unique(s, "C", 5) == SCHED_OK);
    assert(scheduler_enqueue_unique(s, "D", 5) == SCHED_OK);

    sched_selection_t a = take(s, "B");
    assert(a.effective_priority == 9);
    finish(s, a);
    finish(s, take(s, "C")); /* FIFO for equal priorities */
    finish(s, take(s, "D"));
    finish(s, take(s, "A"));

    assert(scheduler_enqueue_unique(s, "old-low", 1) == SCHED_OK);
    now = 8000;
    assert(scheduler_enqueue_unique(s, "new-high", 9) == SCHED_OK);
    a = take(s, "old-low");
    assert(a.base_priority == 1 && a.effective_priority == 9);
    printf("aging trace: at %" PRIu64 " ms, %s base=%u effective=%u "
           "selected before the newer priority-9 label\n",
           now, a.job_id, a.base_priority, a.effective_priority);
    finish(s, a);
    finish(s, take(s, "new-high"));

    now = 9000;
    assert(scheduler_enqueue_unique(s, "long-wait", 0) == SCHED_OK);
    now = UINT64_MAX;
    a = take(s, "long-wait");
    assert(a.effective_priority == 9);
    finish(s, a);

    assert(scheduler_try_take(s, &a) == SCHED_NO_WORK);
    scheduler_destroy(s);
    puts("PASS priority order, FIFO ties, aging and saturation");
}

static void test_tickets_and_cancellation(void)
{
    uint64_t now = 0;
    scheduler_t *s = new_scheduler(&now);

    assert(scheduler_enqueue_unique(s, "A", 4) == SCHED_OK);
    assert(scheduler_enqueue_unique(s, "B", 4) == SCHED_OK);
    assert(scheduler_enqueue_unique(s, "C", 4) == SCHED_OK);
    assert(scheduler_enqueue_unique(s, "D", 4) == SCHED_OK);

    sched_selection_t a = take(s, "A");
    sched_selection_t b = take(s, "B");
    assert(scheduler_cancel_queued(s, "A") == SCHED_BUSY);
    assert(scheduler_cancel_queued(s, "D") == SCHED_OK);
    assert(scheduler_cancel_queued(s, "D") == SCHED_NOT_FOUND);

    /* Outstanding tickets do not limit selection from a nonempty queue. */
    sched_selection_t c = take(s, "C");
    assert(a.ticket != b.ticket && a.ticket != c.ticket && b.ticket != c.ticket);
    sched_selection_t unused;
    assert(scheduler_try_take(s, &unused) == SCHED_NO_WORK);

    finish(s, b);
    assert(scheduler_finish(s, b.ticket) == SCHED_NOT_FOUND);
    assert(scheduler_requeue(s, b.ticket) == SCHED_NOT_FOUND);
    finish(s, a);
    finish(s, c);
    scheduler_destroy(s);
    puts("PASS multiple outstanding tickets, queued cancellation and stale tickets");
}

static void test_requeue_preserves_order_and_age(void)
{
    uint64_t now = 100;
    scheduler_t *s = new_scheduler(&now);
    assert(scheduler_enqueue_unique(s, "old", 1) == SCHED_OK);
    sched_selection_t original = take(s, "old");

    now = 8100;
    assert(scheduler_enqueue_unique(s, "new-high", 9) == SCHED_OK);
    assert(scheduler_requeue(s, original.ticket) == SCHED_OK);
    assert(scheduler_requeue(s, original.ticket) == SCHED_NOT_FOUND);
    assert(scheduler_finish(s, original.ticket) == SCHED_NOT_FOUND);
    assert(scheduler_requeue(s, 0) == SCHED_INVALID);

    /* The original enqueue time and order win the priority-9 tie. */
    sched_selection_t returned = take(s, "old");
    assert(returned.ticket != original.ticket);
    assert(returned.base_priority == 1 && returned.effective_priority == 9);
    finish(s, returned);
    finish(s, take(s, "new-high"));

    assert(scheduler_enqueue_unique(s, "fifo-first", 4) == SCHED_OK);
    assert(scheduler_enqueue_unique(s, "fifo-second", 4) == SCHED_OK);
    original = take(s, "fifo-first");
    assert(scheduler_requeue(s, original.ticket) == SCHED_OK);
    returned = take(s, "fifo-first");
    assert(returned.ticket != original.ticket);
    finish(s, returned);
    finish(s, take(s, "fifo-second"));

    scheduler_destroy(s);
    puts("PASS requeue preserves aging and FIFO, invalidates old ticket");
}

static void test_validation(void)
{
    uint64_t now = 0;
    scheduler_t *s = new_scheduler(&now);

    assert(scheduler_enqueue_unique(s, "T12-1", 3) == SCHED_OK);
    assert(scheduler_enqueue_unique(s, "invalid id", 5) == SCHED_INVALID);
    assert(scheduler_enqueue_unique(s, "", 5) == SCHED_INVALID);
    assert(scheduler_enqueue_unique(s, "T12-2", 10) == SCHED_INVALID);
    char long_id[SCHED_JOB_ID_BYTES + 1];
    memset(long_id, 'x', sizeof long_id - 1);
    long_id[sizeof long_id - 1] = '\0';
    assert(scheduler_enqueue_unique(s, long_id, 0) == SCHED_INVALID);
    assert(scheduler_finish(s, 0) == SCHED_INVALID);

    assert(scheduler_try_take(s, NULL) == SCHED_INVALID);
    assert(scheduler_cancel_queued(s, "") == SCHED_INVALID);
    finish(s, take(s, "T12-1"));
    scheduler_destroy(s);
    puts("PASS invalid scheduler input");
}

static void test_duplicate_ids(void)
{
    FILE *journal = tmpfile();
    assert(journal != NULL);
    dispatcher_t *d = dispatcher_create(fileno(journal));
    dispatch_worker_t *worker;
    dispatch_assignment_t job;
    assert(d != NULL);
    assert(dispatcher_enqueue(d, "T1-1", 10, 3, "true") == SCHED_OK);
    assert(dispatcher_enqueue(d, "T1-1", 10, 9, "false") == SCHED_DUPLICATE);
    assert(dispatcher_register(d, 1, &worker) == SCHED_OK);
    assert(dispatcher_next(worker, &job) == SCHED_OK);
    assert(job.selection.base_priority == 3 && strcmp(job.command, "true") == 0);
    assert(dispatcher_enqueue(d, "T1-1", 10, 9, "false") == SCHED_DUPLICATE);
    dispatcher_destroy(d);
    fclose(journal);
    puts("PASS dispatcher rejects duplicate queued and running IDs");
}

static void test_batch(void)
{
    enum { PRIORITIES = SCHED_PRIORITY_MAX + 1, TOTAL = 200 };
    uint64_t now = 0;
    scheduler_t *s = new_scheduler(&now);
    char id[SCHED_JOB_ID_BYTES];
    uint64_t tickets[TOTAL];
    for (unsigned i = 0; i < TOTAL; ++i) {
        snprintf(id, sizeof id, "meta-%u", i);
        assert(scheduler_enqueue_unique(s, id, i % PRIORITIES) == SCHED_OK);
    }

    /* Each priority forms a FIFO group even with every attempt in flight. */
    for (int priority = SCHED_PRIORITY_MAX; priority >= 0; --priority) {
        for (int i = priority; i < TOTAL; i += PRIORITIES) {
            snprintf(id, sizeof id, "meta-%d", i);
            tickets[i] = take(s, id).ticket;
        }
    }
    sched_selection_t unused;
    assert(scheduler_try_take(s, &unused) == SCHED_NO_WORK);
    for (unsigned i = 0; i < TOTAL; ++i)
        assert(scheduler_finish(s, tickets[i]) == SCHED_OK);
    scheduler_destroy(s);
    puts("PASS 200 outstanding attempts in priority and FIFO order");
}

int main(void)
{
    test_priority_and_aging();
    test_tickets_and_cancellation();
    test_requeue_preserves_order_and_age();
    test_validation();
    test_duplicate_ids();
    test_batch();
    return 0;
}
