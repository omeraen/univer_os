// Otabek - Durability and Recovery.
// Use the supplied journal.h unchanged to record and replay job changes.
// Restore issued IDs and completed/queued jobs; requeue interrupted running jobs.
// Replay must not append duplicate journal records.
#define _POSIX_C_SOURCE 200809L

#include "recovery.h"

#include <errno.h>
#include <limits.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include "../journal.h" /* supplied helper, used unchanged */

/* Split one header field; the text after the last separator stays whole. */
static char *field(char **cursor)
{
    char *start = *cursor;
    if (!start)
        return NULL;
    char *space = strchr(start, ' ');
    if (space)
        *space++ = '\0';
    *cursor = space;
    return start;
}

static bool number(const char *text, uint64_t limit, uint64_t *out)
{
    if (!text || !*text)
        return false;
    uint64_t value = 0;
    for (const char *p = text; *p; ++p) {
        if (*p < '0' || *p > '9')
            return false;
        unsigned digit = (unsigned)(*p - '0');
        if (value > limit / 10 || (value == limit / 10 && digit > limit % 10))
            return false;
        value = value * 10 + digit;
    }
    *out = value;
    return true;
}

/* Apply one journal line to memory only. Returns true if it changed the table. */
static bool apply(jobs_t *jobs, char *line)
{
    char *rest = line;
    char *verb = field(&rest);
    char *id = field(&rest);
    if (!verb || !id)
        return false;

    if (!strcmp(verb, "SUBMIT")) {
        char *timeout = field(&rest);
        char *priority = field(&rest);
        uint64_t t, p;
        if (!number(timeout, UINT_MAX, &t) || !number(priority, UINT_MAX, &p) || !rest)
            return false;
        return jobs_restore_submit(jobs, id, (unsigned)t, (unsigned)p, rest) == JOBS_OK;
    }
    if (!strcmp(verb, "START") && !rest)
        return jobs_restore_running(jobs, id) == JOBS_OK;
    if (!strcmp(verb, "REQUEUE") && !rest)
        return jobs_restore_queued(jobs, id) == JOBS_OK;
    if (!strcmp(verb, "FINISH")) {
        char *length = field(&rest);
        char *truncated = field(&rest);
        uint64_t n, cut;
        if (!number(length, SIZE_MAX, &n) || !number(truncated, 1, &cut) || !rest)
            return false;
        return jobs_restore_final(jobs, id, (size_t)n, cut == 1, rest) == JOBS_OK;
    }
    return false;
}

jobs_result_t recovery_replay(jobs_t *jobs, const char *journal_path,
                              recovery_report_t *report)
{
    recovery_report_t local = { 0 };
    if (!jobs || !journal_path)
        return JOBS_INVALID;
    int fd = journal_read_open(journal_path);
    if (fd < 0 && errno != ENOENT)
        return JOBS_IO_ERROR;
    /* fd < 0 with ENOENT: first start, nothing to replay. A torn last line is
     * never returned by journal_next(). */
    char line[JOURNAL_LINE];
    while (journal_next(fd, line, (int)sizeof line) == 1) {
        if (!*line)
            continue;
        ++local.records;
        if (!apply(jobs, line))
            ++local.skipped;
    }
    journal_read_close(fd);
    local.requeued = jobs_restore_done(jobs);
    local.queued = jobs_count(jobs, JOB_QUEUED);
    local.finished = jobs_count(jobs, JOB_DONE) + jobs_count(jobs, JOB_KILLED) +
                     jobs_count(jobs, JOB_CANCELLED);
    local.jobs = local.queued + jobs_count(jobs, JOB_RUNNING) + local.finished;
    if (report)
        *report = local;
    return JOBS_OK;
}

jobs_result_t recovery_open(const char *journal_path, const char *out_dir,
                            const char *id_prefix, jobs_t **out, recovery_report_t *report)
{
    if (!journal_path || !out_dir || !out)
        return JOBS_INVALID;
    *out = NULL;
    jobs_t *jobs = jobs_create(out_dir, id_prefix);
    if (!jobs)
        return errno == ENOMEM ? JOBS_NO_MEMORY : JOBS_INVALID;
    jobs_result_t result = recovery_replay(jobs, journal_path, report);
    if (result == JOBS_OK) {
        /* Open for writing only after the read: journal_open() cuts a torn
         * tail, which the reader has already ignored. Nothing is appended. */
        int fd = journal_open(journal_path);
        if (fd < 0)
            result = JOBS_IO_ERROR;
        else
            jobs_attach_journal(jobs, fd);
    }
    if (result != JOBS_OK) {
        jobs_close(jobs);
        return result;
    }
    *out = jobs;
    return JOBS_OK;
}

struct repopulate {
    dispatcher_t *dispatcher;
    size_t count;
    bool failed;
};

static int enqueue_queued(const job_info_t *info, void *context)
{
    struct repopulate *r = context;
    if (info->state != JOB_QUEUED)
        return 0;
    sched_result_t result = dispatcher_enqueue(r->dispatcher, info->id, info->timeout_s,
                                               info->priority, info->command);
    if (result == SCHED_OK) {
        ++r->count;
    } else if (result != SCHED_DUPLICATE) {
        r->failed = true;
        return 1;
    }
    return 0;
}

jobs_result_t recovery_repopulate(jobs_t *jobs, dispatcher_t *dispatcher, size_t *count)
{
    if (!jobs || !dispatcher)
        return JOBS_INVALID;
    struct repopulate r = { .dispatcher = dispatcher };
    jobs_foreach(jobs, enqueue_queued, &r);
    if (count)
        *count = r.count;
    return r.failed ? JOBS_IO_ERROR : JOBS_OK;
}
