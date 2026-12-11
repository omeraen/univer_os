// Otabek - Durability and Recovery: independent checks for the job table and recovery.
#define _POSIX_C_SOURCE 200809L

#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include "jobs.h"
#include "recovery.h"

#define CHECK(cond)                                                              \
    do {                                                                         \
        if (!(cond)) {                                                           \
            fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond);      \
            exit(1);                                                             \
        }                                                                        \
    } while (0)

static char dir[256], journal[300], outdir[300];

static size_t lines_in(const char *path)
{
    FILE *f = fopen(path, "r");
    size_t n = 0;
    int c;
    if (!f)
        return 0;
    while ((c = fgetc(f)) != EOF)
        if (c == '\n')
            ++n;
    fclose(f);
    return n;
}

static jobs_t *open_table(recovery_report_t *report)
{
    jobs_t *jobs = NULL;
    CHECK(recovery_open(journal, outdir, "T12-", &jobs, report) == JOBS_OK);
    return jobs;
}

static job_state_t state_of(jobs_t *jobs, const char *id)
{
    job_info_t info;
    CHECK(jobs_get(jobs, id, &info) == JOBS_OK);
    return info.state;
}

static void fresh_dir(void)
{
    char cmd[400];
    snprintf(dir, sizeof dir, "/tmp/os-jobs-test.XXXXXX");
    CHECK(mkdtemp(dir) != NULL);
    snprintf(journal, sizeof journal, "%s/jobs.log", dir);
    snprintf(outdir, sizeof outdir, "%s/out", dir);
    (void)cmd;
}

static void remove_dir(void)
{
    char cmd[400];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    CHECK(system(cmd) == 0);
}

static void test_basic_and_validation(void)
{
    jobs_t *jobs = open_table(NULL);
    char id[JOBS_ID_BYTES], id2[JOBS_ID_BYTES];

    CHECK(jobs_submit(jobs, 10, 0, "echo hello", id) == JOBS_OK);
    CHECK(strcmp(id, "T12-1") == 0);
    CHECK(jobs_submit(jobs, 5, 9, "sleep 1", id2) == JOBS_OK);
    CHECK(strcmp(id2, "T12-2") == 0);
    CHECK(lines_in(journal) == 2);

    /* inputs the dispatcher would also refuse are never admitted */
    CHECK(jobs_submit(jobs, 0, 0, "echo", id) == JOBS_INVALID);
    CHECK(jobs_submit(jobs, 1, 10, "echo", id) == JOBS_INVALID);
    CHECK(jobs_submit(jobs, 1, 0, "", id) == JOBS_INVALID);
    CHECK(jobs_submit(jobs, 1, 0, "a\nb", id) == JOBS_INVALID);
    char big[JOBS_COMMAND_MAX + 2];
    memset(big, 'x', sizeof big - 1);
    big[sizeof big - 1] = '\0';
    CHECK(jobs_submit(jobs, 1, 0, big, id) == JOBS_INVALID);
    big[JOBS_COMMAND_MAX] = '\0';
    CHECK(jobs_submit(jobs, 1, 0, big, id) == JOBS_OK); /* exactly the maximum */
    CHECK(lines_in(journal) == 3);

    /* the transition API */
    CHECK(jobs_finish(jobs, "T12-1", "DONE 0", "x", 1, false) == JOBS_BAD_STATE);
    CHECK(jobs_requeue(jobs, "T12-1") == JOBS_BAD_STATE);
    CHECK(jobs_mark_running(jobs, "nope") == JOBS_NOT_FOUND);
    CHECK(jobs_mark_running(jobs, "T12-1") == JOBS_OK);
    CHECK(jobs_mark_running(jobs, "T12-1") == JOBS_BAD_STATE);
    CHECK(jobs_requeue(jobs, "T12-1") == JOBS_OK);
    CHECK(state_of(jobs, "T12-1") == JOB_QUEUED);
    CHECK(jobs_mark_running(jobs, "T12-1") == JOBS_OK);
    CHECK(jobs_finish(jobs, "T12-1", "DONE 256", "x", 1, false) == JOBS_INVALID);
    CHECK(jobs_finish(jobs, "T12-1", "oops", "x", 1, false) == JOBS_INVALID);
    CHECK(jobs_finish(jobs, "T12-1", "KILLED SIGNAL 0", "x", 1, false) == JOBS_INVALID);
    CHECK(jobs_finish(jobs, "T12-1", "DONE 3", "hi\n", 3, false) == JOBS_OK);
    CHECK(jobs_finish(jobs, "T12-1", "DONE 0", "again", 5, false) == JOBS_BAD_STATE);

    job_info_t info;
    CHECK(jobs_get(jobs, "T12-1", &info) == JOBS_OK);
    CHECK(info.state == JOB_DONE && strcmp(info.outcome, "DONE 3") == 0);
    CHECK(info.output_len == 3 && !info.output_truncated);
    CHECK(strcmp(info.command, "echo hello") == 0 && info.timeout_s == 10);
    char *data;
    size_t len;
    CHECK(jobs_fetch_output(jobs, "T12-1", &data, &len) == JOBS_OK);
    CHECK(len == 3 && memcmp(data, "hi\n", 3) == 0);
    free(data);
    CHECK(jobs_fetch_output(jobs, "T12-2", &data, &len) == JOBS_BAD_STATE);
    CHECK(jobs_count(jobs, JOB_QUEUED) == 2 && jobs_count(jobs, JOB_DONE) == 1);
    jobs_close(jobs);
    remove_dir();
}

static void test_output_and_cancel(void)
{
    fresh_dir();
    jobs_t *jobs = open_table(NULL);
    char id[JOBS_ID_BYTES], id2[JOBS_ID_BYTES];
    CHECK(jobs_submit(jobs, 10, 1, "cat big", id) == JOBS_OK);
    CHECK(jobs_submit(jobs, 10, 1, "sleep 100", id2) == JOBS_OK);

    /* binary output with NUL bytes, bigger than a pipe buffer */
    size_t n = 300000;
    unsigned char *blob = malloc(n);
    CHECK(blob != NULL);
    for (size_t i = 0; i < n; ++i)
        blob[i] = (unsigned char)(i * 7 + i / 251);
    CHECK(jobs_mark_running(jobs, id) == JOBS_OK);
    CHECK(jobs_finish(jobs, id, "KILLED TIMEOUT", blob, n, true) == JOBS_OK);
    char *data;
    size_t len;
    CHECK(jobs_fetch_output(jobs, id, &data, &len) == JOBS_OK);
    CHECK(len == n && memcmp(data, blob, n) == 0);
    free(data);
    job_info_t info;
    CHECK(jobs_get(jobs, id, &info) == JOBS_OK);
    CHECK(info.state == JOB_KILLED && info.output_truncated);

    /* cancel: queued jobs end at once, running jobs need the worker */
    bool needs_worker = true;
    CHECK(jobs_cancel(jobs, id2, &needs_worker) == JOBS_OK && !needs_worker);
    CHECK(state_of(jobs, id2) == JOB_CANCELLED);
    CHECK(jobs_cancel(jobs, id2, &needs_worker) == JOBS_BAD_STATE);
    CHECK(jobs_cancel(jobs, "missing", &needs_worker) == JOBS_NOT_FOUND);
    CHECK(jobs_fetch_output(jobs, id2, &data, &len) == JOBS_OK && len == 0);
    free(data);

    char id3[JOBS_ID_BYTES];
    CHECK(jobs_submit(jobs, 10, 1, "sleep 50", id3) == JOBS_OK);
    CHECK(jobs_mark_running(jobs, id3) == JOBS_OK);
    CHECK(jobs_cancel(jobs, id3, &needs_worker) == JOBS_OK && needs_worker);
    CHECK(state_of(jobs, id3) == JOB_RUNNING);
    CHECK(jobs_finish(jobs, id3, "CANCELLED", "partial", 7, false) == JOBS_OK);
    CHECK(state_of(jobs, id3) == JOB_CANCELLED);

    /* output must be stored before the final state: if it cannot be saved,
     * the job stays RUNNING and no FINISH record is written */
    char id4[JOBS_ID_BYTES], moved[320];
    CHECK(jobs_submit(jobs, 10, 1, "echo x", id4) == JOBS_OK);
    CHECK(jobs_mark_running(jobs, id4) == JOBS_OK);
    size_t before = lines_in(journal);
    snprintf(moved, sizeof moved, "%s.moved", outdir);
    CHECK(rename(outdir, moved) == 0);
    int fd = open(outdir, O_WRONLY | O_CREAT, 0644); /* a file where the directory was */
    CHECK(fd >= 0);
    close(fd);
    CHECK(jobs_finish(jobs, id4, "DONE 0", "data", 4, false) == JOBS_IO_ERROR);
    CHECK(state_of(jobs, id4) == JOB_RUNNING && lines_in(journal) == before);
    CHECK(unlink(outdir) == 0 && rename(moved, outdir) == 0);
    CHECK(jobs_finish(jobs, id4, "DONE 0", "data", 4, false) == JOBS_OK);

    free(blob);
    jobs_close(jobs);
    remove_dir();
}

static void child_work(void)
{
    jobs_t *jobs = open_table(NULL);
    char id[JOBS_ID_BYTES];
    for (int i = 0; i < 5; ++i)
        CHECK(jobs_submit(jobs, 10, (unsigned)i, i == 3 ? "echo d  spaced" : "echo job", id) == JOBS_OK);
    CHECK(jobs_mark_running(jobs, "T12-1") == JOBS_OK);
    CHECK(jobs_mark_running(jobs, "T12-2") == JOBS_OK);
    CHECK(jobs_finish(jobs, "T12-1", "DONE 0", "one\n", 4, false) == JOBS_OK);
    CHECK(jobs_cancel(jobs, "T12-3", NULL) == JOBS_OK);
    _exit(0); /* crash: no jobs_close(), no cleanup */
}

static void test_crash_recovery_and_dispatcher(void)
{
    fresh_dir();
    pid_t pid = fork();
    CHECK(pid >= 0);
    if (pid == 0)
        child_work();
    int status;
    CHECK(waitpid(pid, &status, 0) == pid && WIFEXITED(status) && WEXITSTATUS(status) == 0);
    size_t before = lines_in(journal);
    CHECK(before == 9);

    recovery_report_t report;
    jobs_t *jobs = open_table(&report);
    CHECK(lines_in(journal) == before);                 /* replay appended nothing */
    CHECK(report.records == 9 && report.skipped == 0);
    CHECK(report.jobs == 5 && report.requeued == 1 && report.finished == 2);
    CHECK(state_of(jobs, "T12-1") == JOB_DONE);
    CHECK(state_of(jobs, "T12-2") == JOB_QUEUED);       /* was RUNNING at the crash */
    CHECK(state_of(jobs, "T12-3") == JOB_CANCELLED);
    CHECK(state_of(jobs, "T12-4") == JOB_QUEUED && state_of(jobs, "T12-5") == JOB_QUEUED);
    job_info_t info;
    CHECK(jobs_get(jobs, "T12-4", &info) == JOBS_OK);
    CHECK(strcmp(info.command, "echo d  spaced") == 0 && info.priority == 3);
    char *data;
    size_t len;
    CHECK(jobs_fetch_output(jobs, "T12-1", &data, &len) == JOBS_OK && len == 4);
    CHECK(memcmp(data, "one\n", 4) == 0);
    free(data);

    /* issued IDs are never reused */
    char id[JOBS_ID_BYTES];
    CHECK(jobs_submit(jobs, 10, 0, "echo new", id) == JOBS_OK && strcmp(id, "T12-6") == 0);

    /* restore the queue into Ulugbek's dispatcher and run the jobs through it */
    dispatcher_t *d = dispatcher_create();
    CHECK(d != NULL);
    size_t count = 0;
    CHECK(recovery_repopulate(jobs, d, &count) == JOBS_OK && count == 4);
    CHECK(recovery_repopulate(jobs, d, &count) == JOBS_OK && count == 0); /* idempotent */
    dispatch_worker_t *w;
    CHECK(dispatcher_register(d, 4, &w) == SCHED_OK);
    CHECK(dispatcher_offer(w, "echo job") == SCHED_OK);
    CHECK(dispatcher_offer(w, "echo d  spaced") == SCHED_OK);
    CHECK(dispatcher_offer(w, "echo new") == SCHED_OK);
    for (int i = 0; i < 4; ++i) {
        dispatch_assignment_t a;
        CHECK(dispatcher_next(w, &a) == SCHED_OK);
        CHECK(jobs_get(jobs, a.selection.job_id, &info) == JOBS_OK);
        CHECK(strcmp(info.command, a.command) == 0 && info.timeout_s == a.timeout_s);
        CHECK(info.priority == a.selection.base_priority);
        CHECK(jobs_mark_running(jobs, info.id) == JOBS_OK);
        CHECK(jobs_finish(jobs, info.id, "DONE 0", "ok", 2, false) == JOBS_OK);
        CHECK(dispatcher_finish(w, info.id, a.selection.ticket) == SCHED_OK);
    }
    CHECK(jobs_count(jobs, JOB_QUEUED) == 0 && jobs_count(jobs, JOB_DONE) == 5);
    dispatcher_destroy(d);

    /* a second crash while a job runs: it must come back queued, once */
    char again[JOBS_ID_BYTES];
    CHECK(jobs_submit(jobs, 10, 0, "echo again", again) == JOBS_OK);
    CHECK(jobs_mark_running(jobs, again) == JOBS_OK);
    size_t mid = lines_in(journal);
    jobs_close(jobs);
    for (int round = 0; round < 3; ++round) {
        jobs = open_table(&report);
        CHECK(report.requeued == 1 && state_of(jobs, again) == JOB_QUEUED);
        CHECK(lines_in(journal) == mid);
        jobs_close(jobs);
    }
    remove_dir();
}

static void test_torn_tail(void)
{
    fresh_dir();
    jobs_t *jobs = open_table(NULL);
    char id[JOBS_ID_BYTES];
    CHECK(jobs_submit(jobs, 10, 0, "echo one", id) == JOBS_OK);
    jobs_close(jobs);

    int fd = open(journal, O_WRONLY | O_APPEND); /* the server died mid-write */
    CHECK(fd >= 0);
    CHECK(write(fd, "SUBMIT T12-2 10 0 ec", 20) == 20);
    close(fd);

    recovery_report_t report;
    jobs = open_table(&report);
    CHECK(report.jobs == 1 && report.records == 1);
    CHECK(jobs_submit(jobs, 10, 0, "echo two", id) == JOBS_OK);
    CHECK(strcmp(id, "T12-2") == 0); /* the torn line never counted as issued */
    jobs_close(jobs);

    jobs = open_table(&report);       /* garbage lines are skipped, not fatal */
    CHECK(report.jobs == 2 && report.skipped == 0);
    jobs_close(jobs);
    fd = open(journal, O_WRONLY | O_APPEND);
    CHECK(fd >= 0);
    const char junk[] = "HELLO\nSUBMIT x\nSTART T12-9\nFINISH T12-1 1 7 DONE 0\nSUBMIT T12-1 1 1 dup\n";
    CHECK(write(fd, junk, sizeof junk - 1) == (ssize_t)(sizeof junk - 1));
    close(fd);
    jobs = open_table(&report);
    CHECK(report.jobs == 2 && report.skipped == 5 && report.queued == 2);
    jobs_close(jobs);
    remove_dir();
}

struct producer {
    jobs_t *jobs;
    char ids[50][JOBS_ID_BYTES];
};

static void *produce(void *arg)
{
    struct producer *p = arg;
    for (int i = 0; i < 50; ++i)
        CHECK(jobs_submit(p->jobs, 10, (unsigned)(i % 10), "echo load", p->ids[i]) == JOBS_OK);
    return NULL;
}

static int cmp(const void *a, const void *b)
{
    return strcmp(a, b);
}

static void test_threads(void)
{
    fresh_dir();
    jobs_t *jobs = open_table(NULL);
    pthread_t threads[8];
    static struct producer producers[8];
    for (int i = 0; i < 8; ++i) {
        producers[i].jobs = jobs;
        CHECK(pthread_create(&threads[i], NULL, produce, &producers[i]) == 0);
    }
    for (int i = 0; i < 8; ++i)
        CHECK(pthread_join(threads[i], NULL) == 0);
    static char all[400][JOBS_ID_BYTES];
    for (int i = 0; i < 8; ++i)
        memcpy(all[i * 50], producers[i].ids, sizeof producers[i].ids);
    qsort(all, 400, JOBS_ID_BYTES, cmp);
    for (int i = 1; i < 400; ++i)
        CHECK(strcmp(all[i - 1], all[i]) != 0);
    CHECK(lines_in(journal) == 400 && jobs_count(jobs, JOB_QUEUED) == 400);
    jobs_close(jobs);
    jobs = open_table(NULL);
    CHECK(jobs_count(jobs, JOB_QUEUED) == 400);
    jobs_close(jobs);
    remove_dir();
}

int main(void)
{
    _Static_assert(JOBS_ID_BYTES == SCHED_JOB_ID_BYTES, "IDs must match the scheduler");
    fresh_dir();
    test_basic_and_validation();
    puts("PASS submit, unique IDs, validation, state transitions, outputs");
    test_output_and_cancel();
    puts("PASS binary output, cancel, output stored before final state");
    test_crash_recovery_and_dispatcher();
    puts("PASS crash recovery, no duplicate records, dispatcher repopulation");
    test_torn_tail();
    puts("PASS torn journal tail and malformed lines");
    test_threads();
    puts("PASS 8 threads, 400 unique durable IDs");
    return 0;
}
