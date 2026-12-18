#define _GNU_SOURCE
#include "jobs.h"
#include "../journal.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* Keep ordinary SUBMIT records unchanged. A longer record is durable only
 * once all its bytes have been written as consecutive PART lines. */
static int append_submission(int fd, const char *record, size_t length)
{
    if (length < JOURNAL_LINE) return journal_append(fd, record);
    char line[JOURNAL_LINE];
    snprintf(line, sizeof line, "BEGIN %zu", length);
    if (journal_append(fd, line) < 0) return -1;
    const size_t chunk = sizeof line - sizeof "PART ";
    while (length) {
        size_t n = length < chunk ? length : chunk;
        snprintf(line, sizeof line, "PART %.*s", (int)n, record);
        if (journal_append(fd, line) < 0) return -1;
        record += n;
        length -= n;
    }
    return 0;
}

int jobs_journal_submit(int fd, const char *id, unsigned timeout_s,
                        unsigned priority, const char *command)
{
    if (!id || !*id || !timeout_s || !command || !*command ||
        strpbrk(id, " \r\n") || strpbrk(command, "\r\n")) return -1;
    char *record;
    int n = asprintf(&record, "SUBMIT %s %u %u %s", id, timeout_s, priority, command);
    if (n < 0) return -1;
    int rc = append_submission(fd, record, (size_t)n);
    free(record);
    return rc;
}

int jobs_journal_finish(int fd, const char *id, const char *outcome)
{
    if (!id || !*id || !outcome || !*outcome || strpbrk(id, " \r\n") || strpbrk(outcome, "\r\n"))
        return -1;
    char line[JOURNAL_LINE];
    int n = snprintf(line, sizeof line, "FINISH %s %s", id, outcome);
    if (n < 0 || (size_t)n >= sizeof line) return -1;
    return journal_append(fd, line);
}

int jobs_journal_drop(int fd, const char *id)
{
    if (!id || !*id || strpbrk(id, " \r\n")) return -1;
    char line[JOURNAL_LINE];
    int n = snprintf(line, sizeof line, "DROP %s", id);
    if (n < 0 || (size_t)n >= sizeof line) return -1;
    return journal_append(fd, line);
}
