#define _POSIX_C_SOURCE 200809L
#include "recovery.h"
#include "jobs.h"
#include "../journal.h"

#include <errno.h>
#include <dirent.h>
#include <fcntl.h>
#include <limits.h>
#include <stdint.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

struct replay_job {
    struct replay_job *next;
    char id[SCHED_JOB_ID_BYTES];
    unsigned timeout_s, priority;
    bool submitted, finished, dropped;
    char outcome[64];
    char command[];
};

static bool parse_number(const char *text, uint64_t max, uint64_t *out)
{
    if (!text || !*text) return false;
    uint64_t value = 0;
    for (const char *p = text; *p; ++p) {
        if (*p < '0' || *p > '9') return false;
        unsigned digit = (unsigned)(*p - '0');
        if (value > max / 10 || (value == max / 10 && digit > max % 10)) return false;
        value = value * 10 + digit;
    }
    *out = value;
    return true;
}

static bool valid_id(const char *id)
{
    if (!id || !*id || strlen(id) >= SCHED_JOB_ID_BYTES) return false;
    for (const unsigned char *p = (const unsigned char *)id; *p; ++p)
        if (!((*p >= 'a' && *p <= 'z') || (*p >= 'A' && *p <= 'Z') ||
              (*p >= '0' && *p <= '9') || *p == '-' || *p == '_')) return false;
    return true;
}

static bool valid_outcome(const char *text)
{
    uint64_t value;
    if (!text) return false;
    if (!strcmp(text, "CANCELLED") || !strcmp(text, "KILLED TIMEOUT")) return true;
    if (!strncmp(text, "DONE ", 5)) return parse_number(text + 5, 255, &value);
    if (!strncmp(text, "KILLED SIGNAL ", 14))
        return parse_number(text + 14, INT_MAX, &value) && value > 0;
    return false;
}

static char *field(char **cursor)
{
    char *start = *cursor;
    if (!start) return NULL;
    char *space = strchr(start, ' ');
    if (space) *space++ = '\0';
    *cursor = space;
    return start;
}

static struct replay_job *find_job(struct replay_job *head, const char *id)
{
    for (struct replay_job *j = head; j; j = j->next)
        if (!strcmp(j->id, id)) return j;
    return NULL;
}

static bool is_temporary_output_name(const char *name)
{
    size_t length = strlen(name);
    if (length < 6 || name[0] != '.' || strcmp(name + length - 4, ".tmp") != 0)
        return false;
    bool has_separator = false;
    for (const unsigned char *p = (const unsigned char *)name + 1;
         p < (const unsigned char *)name + length - 4; ++p) {
        if (*p == '-') has_separator = true;
        else if (!( (*p >= 'a' && *p <= 'z') || (*p >= 'A' && *p <= 'Z') ||
                    (*p >= '0' && *p <= '9') || *p == '_' )) return false;
    }
    return has_separator;
}

/* A server crash can leave a partially received OUTPUT in a ticket-specific
 * temporary file. No such file is committed, so remove these artifacts before
 * replaying jobs. unlinkat() operates on the directory entry itself and never
 * follows a symlink. */
static int clean_temporary_outputs(int output_dir_fd)
{
    int copy = dup(output_dir_fd);
    if (copy < 0) return -1;
    DIR *directory = fdopendir(copy);
    if (!directory) { int saved = errno; close(copy); errno = saved; return -1; }
    int result = 0;
    for (;;) {
        errno = 0;
        struct dirent *entry = readdir(directory);
        if (!entry) {
            if (errno != 0) result = -1;
            break;
        }
        if (is_temporary_output_name(entry->d_name) &&
            unlinkat(output_dir_fd, entry->d_name, 0) < 0 && errno != ENOENT) {
            result = -1;
            break;
        }
    }
    int saved = errno;
    closedir(directory);
    if (result < 0) errno = saved;
    return result;
}

int recovery_replay(const char *path, dispatcher_t *dispatcher, int output_dir_fd,
                    uint64_t *next_id)
{
    if (!path || !dispatcher || output_dir_fd < 0 || !next_id) { errno = EINVAL; return -1; }
    *next_id = 1;
    if (clean_temporary_outputs(output_dir_fd) < 0) return -1;
    int fd = journal_read_open(path);
    if (fd < 0) return errno == ENOENT ? 0 : -1;
    struct replay_job *head = NULL, **tail = &head;
    uint64_t highest_id = 0;
    char line[JOURNAL_LINE];
    char *record = NULL;
    size_t used = 0, remaining = 0;
    int result = 0;
    while (journal_next(fd, line, sizeof line)) {
        char *rest = line;
        /* A crash can leave a BEGIN with only some of its PART lines.
         * The next ordinary record or BEGIN starts afresh. */
        if (!strncmp(line, "PART ", 5)) {
            size_t n = strlen(line + 5);
            if (!n || n > remaining) { remaining = 0; continue; }
            memcpy(record + used, line + 5, n);
            used += n;
            remaining -= n;
            if (remaining) continue;
            record[used] = '\0';
            rest = record;
        } else {
            free(record);
            record = NULL;
            remaining = 0;
            if (!strncmp(line, "BEGIN ", 6)) {
                uint64_t length;
                if (!parse_number(line + 6, INT_MAX, &length) || !length) continue;
                record = malloc((size_t)length + 1);
                if (!record) { result = -1; break; }
                used = 0;
                remaining = (size_t)length;
                continue;
            }
        }
        char *verb = field(&rest);
        if (!verb || !rest) continue;
        if (!strcmp(verb, "SUBMIT")) {
            char *id = field(&rest), *timeout_text = field(&rest), *priority_text = field(&rest);
            uint64_t timeout, priority;
            if (!valid_id(id) || !parse_number(timeout_text, UINT_MAX, &timeout) || timeout == 0 ||
                !parse_number(priority_text, SCHED_PRIORITY_MAX, &priority) || !rest || !*rest ||
                find_job(head, id)) continue;
            struct replay_job *job = calloc(1, sizeof *job + strlen(rest) + 1);
            if (!job) { result = -1; break; }
            strcpy(job->id, id); strcpy(job->command, rest);
            job->timeout_s = (unsigned)timeout; job->priority = (unsigned)priority;
            job->submitted = true;
            *tail = job;
            tail = &job->next;
            /* Legacy IDs remain queryable but do not affect Team 1's counter. */
            uint64_t serial;
            const size_t prefix = sizeof JOB_ID_PREFIX - 1;
            if (!strncmp(id, JOB_ID_PREFIX, prefix) &&
                parse_number(id + prefix, UINT64_MAX, &serial) && serial > highest_id)
                highest_id = serial;
        } else if (!strcmp(verb, "FINISH")) {
            char *id = field(&rest);
            struct replay_job *job = id ? find_job(head, id) : NULL;
            if (job && valid_outcome(rest)) {
                job->finished = true;
                snprintf(job->outcome, sizeof job->outcome, "%s", rest);
            }
        } else if (!strcmp(verb, "DROP")) {
            struct replay_job *job = find_job(head, rest);
            if (job) job->dropped = true;
        }
    }
    free(record);
    journal_read_close(fd);
    if (result == 0) {
        for (struct replay_job *job = head; job; job = job->next) {
            if (!job->submitted || job->dropped) continue;
            sched_result_t r;
            if (job->finished) {
                r = dispatcher_restore_finished(dispatcher, job->id, job->timeout_s,
                    job->priority, job->command, job->outcome);
            } else {
                char output[80];
                snprintf(output, sizeof output, "%s.out", job->id);
                (void)unlinkat(output_dir_fd, output, 0);
                r = dispatcher_enqueue(dispatcher, job->id, job->timeout_s,
                    job->priority, job->command);
            }
            if (r != SCHED_OK) {
                fprintf(stderr, "server: recovery failed for %s (%d)\n", job->id, (int)r);
                result = -1;
            }
        }
    }
    while (head) { struct replay_job *next = head->next; free(head); head = next; }
    *next_id = highest_id == UINT64_MAX ? 0 : highest_id + 1;
    return result;
}
