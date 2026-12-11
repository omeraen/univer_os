#define _POSIX_C_SOURCE 200809L
#include "jobs.h"
#include "../journal.h"

#include <stdio.h>
#include <string.h>


int jobs_journal_submit(int fd, const char *id, unsigned timeout_s,
                        unsigned priority, const char *command)
{
    if (!id || !*id || !timeout_s || !command || !*command ||
        strpbrk(id, " \r\n") || strpbrk(command, "\r\n")) return -1;
    char line[JOURNAL_LINE];
    int n = snprintf(line, sizeof line, "SUBMIT %s %u %u %s", id, timeout_s, priority, command);
    if (n < 0 || (size_t)n >= sizeof line) return -1;
    return journal_append(fd, line);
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
