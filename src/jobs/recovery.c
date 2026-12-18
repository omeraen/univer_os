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

static bool parse_job_id(const char *id, uint64_t *serial)
{
    const size_t prefix = sizeof JOB_ID_PREFIX - 1;
    return id && !strncmp(id, JOB_ID_PREFIX, prefix) && id[prefix] != '0' &&
           parse_number(id + prefix, UINT64_MAX, serial);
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
    uint64_t highest_id = 0;
    char line[JOURNAL_LINE];
    char *record = NULL;
    size_t used = 0, remaining = 0;
    int result = 0;
    /* A read error must not turn an incomplete replay into a new QUEUED record. */
    for (;;) {
        errno = 0;
        if (!journal_next(fd, line, sizeof line)) {
            if (errno) result = -1;
            break;
        }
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
        char *verb = field(&rest), *id = field(&rest);
        uint64_t serial;
        if (!parse_job_id(id, &serial)) continue;
        if (!strcmp(verb, "SUBMIT")) {
            char *timeout_text = field(&rest), *priority_text = field(&rest);
            uint64_t timeout, priority;
            if (!parse_number(timeout_text, UINT_MAX, &timeout) || timeout == 0 ||
                !parse_number(priority_text, SCHED_PRIORITY_MAX, &priority) || !rest || !*rest)
                continue;
            sched_result_t r = dispatcher_replay_submit(dispatcher, id, (unsigned)timeout,
                                                        (unsigned)priority, rest);
            if (r == SCHED_DUPLICATE) continue;
            if (r != SCHED_OK) {
                fprintf(stderr, "server: recovery failed for %s (%d)\n", id, (int)r);
                result = -1;
                break;
            }
            if (serial > highest_id) highest_id = serial;
        } else if (!strcmp(verb, "STATE") && rest) {
            if (!strcmp(rest, "RUNNING")) dispatcher_replay_state(dispatcher, id, DISPATCH_RUNNING);
            if (!strcmp(rest, "QUEUED")) dispatcher_replay_state(dispatcher, id, DISPATCH_QUEUED);
        } else if (!strcmp(verb, "FINISH")) {
            if (valid_outcome(rest)) dispatcher_replay_finish(dispatcher, id, rest);
        } else if (!strcmp(verb, "DROP") && !rest) {
            dispatcher_replay_drop(dispatcher, id);
        }
    }
    free(record);
    journal_read_close(fd);
    *next_id = highest_id == UINT64_MAX ? 0 : highest_id + 1;
    if (result < 0) return -1;

    /* Only now is it safe to discard output without a durable FINISH. */
    const char *id;
    sched_result_t r;
    while ((r = dispatcher_replay_next(dispatcher, &id)) == SCHED_OK) {
        char output[SCHED_JOB_ID_BYTES + sizeof ".out"];
        snprintf(output, sizeof output, "%s.out", id);
        (void)unlinkat(output_dir_fd, output, 0);
    }
    if (r == SCHED_NO_WORK) return 0;
    fprintf(stderr, "server: recovery failed for %s (%d)\n", id, (int)r);
    return -1;
}
