// Otabek - Durability and Recovery.
// Own the job table, unique IDs, synchronized state transitions and cancellation.
// Store job output before recording a final state; persist changes before applying them.
#define _POSIX_C_SOURCE 200809L

#include "jobs.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "../journal.h" /* supplied helper, used unchanged */

enum { BUCKETS = 1021, PATH_BYTES = 4096 };

struct entry {
    struct entry *hash_next;  /* bucket chain */
    struct entry *order_next; /* submission order */
    char id[JOBS_ID_BYTES];
    job_state_t state;
    unsigned timeout_s, priority;
    char *command;
    char outcome[JOBS_OUTCOME_BYTES];
    size_t output_len;
    bool output_truncated;
};

struct jobs {
    pthread_mutex_t lock;
    int journal_fd;
    char *out_dir;
    char prefix[JOBS_PREFIX_MAX + 1];
    uint64_t next_seq;
    struct entry *buckets[BUCKETS];
    struct entry *head, *tail;
    size_t counts[JOB_STATE_COUNT];
};

/* ---- small helpers ------------------------------------------------------ */

const char *job_state_name(job_state_t state)
{
    static const char *const names[JOB_STATE_COUNT] = {
        "QUEUED", "RUNNING", "DONE", "KILLED", "CANCELLED"
    };
    return (unsigned)state < JOB_STATE_COUNT ? names[state] : "UNKNOWN";
}

bool job_state_is_final(job_state_t state)
{
    return state == JOB_DONE || state == JOB_KILLED || state == JOB_CANCELLED;
}

static bool parse_u64(const char *text, uint64_t limit, uint64_t *out)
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

/* Same rules as the server's FINISH check, so both sides accept the same text. */
bool jobs_parse_outcome(const char *text, job_state_t *state)
{
    static const char signal_prefix[] = "KILLED SIGNAL ";
    uint64_t value;
    job_state_t result;
    if (!text || strlen(text) >= JOBS_OUTCOME_BYTES)
        return false;
    if (!strcmp(text, "CANCELLED"))
        result = JOB_CANCELLED;
    else if (!strcmp(text, "KILLED TIMEOUT"))
        result = JOB_KILLED;
    else if (!strncmp(text, "DONE ", 5) && parse_u64(text + 5, 255, &value))
        result = JOB_DONE;
    else if (!strncmp(text, signal_prefix, sizeof signal_prefix - 1) &&
             parse_u64(text + sizeof signal_prefix - 1, INT_MAX, &value) && value > 0)
        result = JOB_KILLED;
    else
        return false;
    if (state)
        *state = result;
    return true;
}

static bool valid_chars(const char *text)
{
    for (const char *p = text; *p; ++p) {
        char c = *p;
        if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
              c == '.' || c == '_' || c == '-'))
            return false;
    }
    return true;
}

static bool valid_id(const char *id)
{
    return id && *id && id[0] != '.' && strlen(id) < JOBS_ID_BYTES && valid_chars(id);
}

static bool valid_command(const char *command)
{
    return command && *command && strlen(command) <= JOBS_COMMAND_MAX &&
           strpbrk(command, "\r\n") == NULL;
}

static bool valid_fields(unsigned timeout_s, unsigned priority, const char *command)
{
    return timeout_s > 0 && priority <= SCHED_PRIORITY_MAX && valid_command(command);
}

static unsigned hash_id(const char *id)
{
    unsigned hash = 5381U;
    for (const unsigned char *p = (const unsigned char *)id; *p; ++p)
        hash = hash * 33U + *p;
    return hash % BUCKETS;
}

static struct entry *find(jobs_t *jobs, const char *id)
{
    if (!id)
        return NULL;
    for (struct entry *e = jobs->buckets[hash_id(id)]; e; e = e->hash_next)
        if (!strcmp(e->id, id))
            return e;
    return NULL;
}

static void set_state(jobs_t *jobs, struct entry *e, job_state_t state)
{
    --jobs->counts[e->state];
    e->state = state;
    ++jobs->counts[state];
}

/* Remember the highest issued number so an ID is never handed out twice. */
static void note_issued(jobs_t *jobs, const char *id)
{
    size_t prefix_len = strlen(jobs->prefix);
    uint64_t seq;
    if (strncmp(id, jobs->prefix, prefix_len) != 0)
        return;
    if (parse_u64(id + prefix_len, UINT64_MAX - 1, &seq) && seq >= jobs->next_seq)
        jobs->next_seq = seq + 1;
}

static jobs_result_t insert(jobs_t *jobs, const char *id, unsigned timeout_s,
                            unsigned priority, const char *command)
{
    struct entry *e = calloc(1, sizeof *e);
    if (!e)
        return JOBS_NO_MEMORY;
    e->command = strdup(command);
    if (!e->command) {
        free(e);
        return JOBS_NO_MEMORY;
    }
    memcpy(e->id, id, strlen(id) + 1);
    e->state = JOB_QUEUED;
    e->timeout_s = timeout_s;
    e->priority = priority;
    unsigned bucket = hash_id(id);
    e->hash_next = jobs->buckets[bucket];
    jobs->buckets[bucket] = e;
    if (jobs->tail)
        jobs->tail->order_next = e;
    else
        jobs->head = e;
    jobs->tail = e;
    ++jobs->counts[JOB_QUEUED];
    return JOBS_OK;
}

/* Write one record and wait until it is on disk. Nothing is applied in memory
 * unless this returns JOBS_OK. */
static jobs_result_t journal_record(jobs_t *jobs, const char *format, ...)
{
    char line[JOURNAL_LINE];
    if (jobs->journal_fd < 0)
        return JOBS_IO_ERROR;
    va_list args;
    va_start(args, format);
    int n = vsnprintf(line, sizeof line, format, args);
    va_end(args);
    if (n <= 0 || (size_t)n >= sizeof line)
        return JOBS_INVALID;
    return journal_append(jobs->journal_fd, line) == 0 ? JOBS_OK : JOBS_IO_ERROR;
}

static bool output_path(const jobs_t *jobs, const char *id, const char *suffix,
                        char *path, size_t size)
{
    int n = snprintf(path, size, "%s/%s%s", jobs->out_dir, id, suffix);
    return n > 0 && (size_t)n < size;
}

static bool sync_directory(const char *dir)
{
    int fd = open(dir, O_RDONLY | O_DIRECTORY);
    if (fd < 0)
        return false;
    bool ok = fsync(fd) == 0;
    close(fd);
    return ok;
}

/* Save the output so that it survives a crash: temp file, fsync, rename,
 * fsync of the directory. The final name only ever holds a complete file. */
static bool store_output(const jobs_t *jobs, const char *id, const char *data, size_t length)
{
    char tmp[PATH_BYTES], path[PATH_BYTES];
    if (!output_path(jobs, id, ".tmp", tmp, sizeof tmp) ||
        !output_path(jobs, id, ".out", path, sizeof path))
        return false;
    int fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0)
        return false;
    size_t done = 0;
    bool ok = true;
    while (ok && done < length) {
        ssize_t n = write(fd, data + done, length - done);
        if (n > 0)
            done += (size_t)n;
        else if (n < 0 && errno == EINTR)
            continue;
        else
            ok = false;
    }
    if (ok && fsync(fd) != 0)
        ok = false;
    if (close(fd) != 0)
        ok = false;
    if (ok && rename(tmp, path) != 0)
        ok = false;
    if (ok && !sync_directory(jobs->out_dir))
        ok = false;
    if (!ok)
        unlink(tmp);
    return ok;
}

/* ---- life cycle --------------------------------------------------------- */

jobs_t *jobs_create(const char *out_dir, const char *id_prefix)
{
    if (!out_dir || !*out_dir)
        return NULL;
    if (!id_prefix)
        id_prefix = "J-";
    if (strlen(id_prefix) > JOBS_PREFIX_MAX || !valid_chars(id_prefix))
        return NULL;
    if (mkdir(out_dir, 0755) != 0 && errno != EEXIST)
        return NULL;
    jobs_t *jobs = calloc(1, sizeof *jobs);
    if (!jobs)
        return NULL;
    jobs->out_dir = strdup(out_dir);
    if (!jobs->out_dir || pthread_mutex_init(&jobs->lock, NULL) != 0) {
        free(jobs->out_dir);
        free(jobs);
        return NULL;
    }
    jobs->journal_fd = -1;
    jobs->next_seq = 1;
    memcpy(jobs->prefix, id_prefix, strlen(id_prefix) + 1);
    return jobs;
}

void jobs_attach_journal(jobs_t *jobs, int journal_fd)
{
    if (!jobs)
        return;
    pthread_mutex_lock(&jobs->lock);
    if (jobs->journal_fd >= 0)
        close(jobs->journal_fd);
    jobs->journal_fd = journal_fd;
    pthread_mutex_unlock(&jobs->lock);
}

void jobs_close(jobs_t *jobs)
{
    if (!jobs)
        return;
    for (struct entry *e = jobs->head; e;) {
        struct entry *next = e->order_next;
        free(e->command);
        free(e);
        e = next;
    }
    if (jobs->journal_fd >= 0)
        close(jobs->journal_fd);
    pthread_mutex_destroy(&jobs->lock);
    free(jobs->out_dir);
    free(jobs);
}

/* ---- durable transitions ------------------------------------------------ */

jobs_result_t jobs_submit(jobs_t *jobs, unsigned timeout_s, unsigned priority,
                          const char *command, char id_out[JOBS_ID_BYTES])
{
    if (!jobs || !id_out || !valid_fields(timeout_s, priority, command))
        return JOBS_INVALID;
    pthread_mutex_lock(&jobs->lock);
    char id[JOBS_ID_BYTES];
    do {
        if (jobs->next_seq == UINT64_MAX) {
            pthread_mutex_unlock(&jobs->lock);
            return JOBS_NO_MEMORY;
        }
        snprintf(id, sizeof id, "%s%llu", jobs->prefix, (unsigned long long)jobs->next_seq++);
    } while (find(jobs, id));
    /* The number stays used even if the write below fails: a half-written line
     * must never share its ID with a later job. */
    jobs_result_t result = journal_record(jobs, "SUBMIT %s %u %u %s", id, timeout_s,
                                          priority, command);
    if (result == JOBS_OK)
        result = insert(jobs, id, timeout_s, priority, command);
    if (result == JOBS_OK)
        memcpy(id_out, id, strlen(id) + 1);
    pthread_mutex_unlock(&jobs->lock);
    return result;
}

static jobs_result_t simple_transition(jobs_t *jobs, const char *id, job_state_t from,
                                       job_state_t to, const char *verb)
{
    if (!jobs)
        return JOBS_INVALID;
    pthread_mutex_lock(&jobs->lock);
    struct entry *e = find(jobs, id);
    jobs_result_t result = JOBS_NOT_FOUND;
    if (e) {
        result = JOBS_BAD_STATE;
        if (e->state == from) {
            result = journal_record(jobs, "%s %s", verb, e->id);
            if (result == JOBS_OK)
                set_state(jobs, e, to);
        }
    }
    pthread_mutex_unlock(&jobs->lock);
    return result;
}

jobs_result_t jobs_mark_running(jobs_t *jobs, const char *id)
{
    return simple_transition(jobs, id, JOB_QUEUED, JOB_RUNNING, "START");
}

jobs_result_t jobs_requeue(jobs_t *jobs, const char *id)
{
    return simple_transition(jobs, id, JOB_RUNNING, JOB_QUEUED, "REQUEUE");
}

/* Caller holds the lock. Output (if any) is stored before the FINISH record. */
static jobs_result_t finalize(jobs_t *jobs, struct entry *e, const char *outcome,
                              job_state_t state, const char *output, size_t length,
                              bool truncated)
{
    if (length > 0 && !store_output(jobs, e->id, output, length))
        return JOBS_IO_ERROR;
    jobs_result_t result = journal_record(jobs, "FINISH %s %zu %d %s", e->id, length,
                                          truncated ? 1 : 0, outcome);
    if (result != JOBS_OK)
        return result;
    memcpy(e->outcome, outcome, strlen(outcome) + 1);
    e->output_len = length;
    e->output_truncated = truncated;
    set_state(jobs, e, state);
    return JOBS_OK;
}

jobs_result_t jobs_finish(jobs_t *jobs, const char *id, const char *outcome,
                          const void *output, size_t output_len, bool truncated)
{
    job_state_t state;
    if (!jobs || !jobs_parse_outcome(outcome, &state) || (output_len > 0 && !output))
        return JOBS_INVALID;
    pthread_mutex_lock(&jobs->lock);
    struct entry *e = find(jobs, id);
    jobs_result_t result = JOBS_NOT_FOUND;
    if (e) {
        result = e->state == JOB_RUNNING
                     ? finalize(jobs, e, outcome, state, output, output_len, truncated)
                     : JOBS_BAD_STATE;
    }
    pthread_mutex_unlock(&jobs->lock);
    return result;
}

jobs_result_t jobs_cancel(jobs_t *jobs, const char *id, bool *needs_worker)
{
    if (needs_worker)
        *needs_worker = false;
    if (!jobs)
        return JOBS_INVALID;
    pthread_mutex_lock(&jobs->lock);
    struct entry *e = find(jobs, id);
    jobs_result_t result = JOBS_NOT_FOUND;
    if (e && e->state == JOB_QUEUED) {
        result = finalize(jobs, e, "CANCELLED", JOB_CANCELLED, NULL, 0, false);
    } else if (e && e->state == JOB_RUNNING) {
        result = JOBS_OK;
        if (needs_worker)
            *needs_worker = true;
    } else if (e) {
        result = JOBS_BAD_STATE;
    }
    pthread_mutex_unlock(&jobs->lock);
    return result;
}

/* ---- queries ------------------------------------------------------------ */

static void copy_info(const struct entry *e, job_info_t *info)
{
    memset(info, 0, sizeof *info);
    memcpy(info->id, e->id, strlen(e->id) + 1);
    info->state = e->state;
    info->timeout_s = e->timeout_s;
    info->priority = e->priority;
    memcpy(info->command, e->command, strlen(e->command) + 1);
    memcpy(info->outcome, e->outcome, strlen(e->outcome) + 1);
    info->output_len = e->output_len;
    info->output_truncated = e->output_truncated;
}

jobs_result_t jobs_get(jobs_t *jobs, const char *id, job_info_t *info)
{
    if (!jobs || !info)
        return JOBS_INVALID;
    pthread_mutex_lock(&jobs->lock);
    struct entry *e = find(jobs, id);
    if (e)
        copy_info(e, info);
    pthread_mutex_unlock(&jobs->lock);
    return e ? JOBS_OK : JOBS_NOT_FOUND;
}

size_t jobs_count(jobs_t *jobs, job_state_t state)
{
    if (!jobs || (unsigned)state >= JOB_STATE_COUNT)
        return 0;
    pthread_mutex_lock(&jobs->lock);
    size_t n = jobs->counts[state];
    pthread_mutex_unlock(&jobs->lock);
    return n;
}

void jobs_foreach(jobs_t *jobs, int (*visit)(const job_info_t *info, void *context),
                  void *context)
{
    if (!jobs || !visit)
        return;
    job_info_t *info = malloc(sizeof *info); /* ~4 KiB: keep it off the stack */
    if (!info)
        return;
    pthread_mutex_lock(&jobs->lock);
    for (struct entry *e = jobs->head; e; e = e->order_next) {
        copy_info(e, info);
        if (visit(info, context) != 0)
            break;
    }
    pthread_mutex_unlock(&jobs->lock);
    free(info);
}

jobs_result_t jobs_fetch_output(jobs_t *jobs, const char *id, char **data, size_t *length)
{
    if (!jobs || !data || !length)
        return JOBS_INVALID;
    pthread_mutex_lock(&jobs->lock);
    struct entry *e = find(jobs, id);
    jobs_result_t result = JOBS_NOT_FOUND;
    if (e) {
        size_t expected = e->output_len;
        result = job_state_is_final(e->state) ? JOBS_OK : JOBS_BAD_STATE;
        char path[PATH_BYTES];
        char *buffer = NULL;
        if (result == JOBS_OK)
            buffer = malloc(expected + 1);
        if (result == JOBS_OK && !buffer)
            result = JOBS_NO_MEMORY;
        if (result == JOBS_OK && expected > 0) {
            int fd = output_path(jobs, e->id, ".out", path, sizeof path)
                         ? open(path, O_RDONLY) : -1;
            size_t got = 0;
            bool failed = fd < 0;
            while (!failed && got < expected) {
                ssize_t n = read(fd, buffer + got, expected - got);
                if (n > 0)
                    got += (size_t)n;
                else if (n < 0 && errno == EINTR)
                    continue;
                else
                    failed = true;
            }
            char extra;
            /* The file must hold exactly the bytes the journal promised. */
            if (!failed && read(fd, &extra, 1) != 0)
                failed = true;
            if (fd >= 0)
                close(fd);
            if (failed)
                result = JOBS_IO_ERROR;
        }
        if (result == JOBS_OK) {
            buffer[expected] = '\0';
            *data = buffer;
            *length = expected;
        } else {
            free(buffer);
        }
    }
    pthread_mutex_unlock(&jobs->lock);
    return result;
}

/* ---- restore interface (memory only, used while replaying) -------------- */

jobs_result_t jobs_restore_submit(jobs_t *jobs, const char *id, unsigned timeout_s,
                                  unsigned priority, const char *command)
{
    if (!jobs || !valid_id(id) || !valid_fields(timeout_s, priority, command))
        return JOBS_INVALID;
    pthread_mutex_lock(&jobs->lock);
    jobs_result_t result = JOBS_DUPLICATE;
    if (!find(jobs, id)) {
        result = insert(jobs, id, timeout_s, priority, command);
        if (result == JOBS_OK)
            note_issued(jobs, id);
    }
    pthread_mutex_unlock(&jobs->lock);
    return result;
}

static jobs_result_t restore_transition(jobs_t *jobs, const char *id, job_state_t from,
                                        job_state_t to)
{
    if (!jobs)
        return JOBS_INVALID;
    pthread_mutex_lock(&jobs->lock);
    struct entry *e = find(jobs, id);
    jobs_result_t result = JOBS_NOT_FOUND;
    if (e) {
        result = JOBS_BAD_STATE;
        if (e->state == from) {
            set_state(jobs, e, to);
            result = JOBS_OK;
        }
    }
    pthread_mutex_unlock(&jobs->lock);
    return result;
}

jobs_result_t jobs_restore_running(jobs_t *jobs, const char *id)
{
    return restore_transition(jobs, id, JOB_QUEUED, JOB_RUNNING);
}

jobs_result_t jobs_restore_queued(jobs_t *jobs, const char *id)
{
    return restore_transition(jobs, id, JOB_RUNNING, JOB_QUEUED);
}

jobs_result_t jobs_restore_final(jobs_t *jobs, const char *id, size_t output_len,
                                 bool truncated, const char *outcome)
{
    job_state_t state;
    if (!jobs || !jobs_parse_outcome(outcome, &state))
        return JOBS_INVALID;
    pthread_mutex_lock(&jobs->lock);
    struct entry *e = find(jobs, id);
    jobs_result_t result = JOBS_NOT_FOUND;
    if (e) {
        result = JOBS_BAD_STATE;
        if (!job_state_is_final(e->state)) { /* a queued job can be cancelled */
            memcpy(e->outcome, outcome, strlen(outcome) + 1);
            e->output_len = output_len;
            e->output_truncated = truncated;
            set_state(jobs, e, state);
            result = JOBS_OK;
        }
    }
    pthread_mutex_unlock(&jobs->lock);
    return result;
}

size_t jobs_restore_done(jobs_t *jobs)
{
    if (!jobs)
        return 0;
    size_t requeued = 0;
    pthread_mutex_lock(&jobs->lock);
    for (struct entry *e = jobs->head; e; e = e->order_next) {
        if (e->state == JOB_RUNNING) {
            set_state(jobs, e, JOB_QUEUED);
            ++requeued;
        }
    }
    pthread_mutex_unlock(&jobs->lock);
    return requeued;
}
