#define _GNU_SOURCE
#include "executor.h"
#include "../net.h" /* instructor-provided helper */

#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

enum {
    MAX_CAPACITY = 256,
    MAX_OFFERS = 128,
    MAX_COMMAND = 3968,
    FRAME_BYTES = 4096,
    READ_BUF = 8192,
    REPLY_RING = 2048,
    JOB_ID_MAX = 64,
    TICKET_MAX = 24,
    LAUNCH_FAILED_EXIT = 126
};

static volatile sig_atomic_t g_signal;
static volatile sig_atomic_t g_wake_fd = -1;

static void on_signal(int signo)
{
    int saved = errno;
    g_signal = signo;
    if (g_wake_fd >= 0) (void)write((int)g_wake_fd, "s", 1);
    errno = saved;
}

typedef struct job {
    char id[JOB_ID_MAX];
    char ticket[TICKET_MAX];
    unsigned timeout_s, priority;
    char *command;
    struct job *next;
} job_t;

typedef enum { REQ_WORKER, REQ_OFFER, REQ_OUTPUT, REQ_FINISH, REQ_REQUEUE } req_kind_t;
static const char *const req_tag[] = { "WORKER", "OFFER", "OUTPUT", "FINISH", "REQUEUE" };

typedef struct worker worker_t;
typedef struct { worker_t *worker; unsigned index; } thread_arg_t;

struct worker {
    int sock, wake_rd, wake_wr;
    unsigned capacity;
    char **offers;
    size_t offer_count;

    pthread_mutex_t send_lock;
    unsigned char replies[REPLY_RING];
    size_t reply_head, reply_count;

    pthread_mutex_t lock;
    pthread_cond_t work;
    job_t *queue_head, *queue_tail;
    bool stopping, graceful, disconnected;
    unsigned active_count;
    exec_job_t *running[MAX_CAPACITY];
    job_t *running_jobs[MAX_CAPACITY];
    bool shutdown_kill[MAX_CAPACITY];

    pthread_t threads[MAX_CAPACITY];
    thread_arg_t args[MAX_CAPACITY];
    unsigned started;

    char rbuf[READ_BUF];
    size_t rlen;
    int registration_pending;
};

static void logf_err(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
static void logf_err(const char *fmt, ...)
{
    va_list ap;
    va_start(ap, fmt);
    fputs("worker: ", stderr);
    vfprintf(stderr, fmt, ap);
    fputc('\n', stderr);
    va_end(ap);
}

static bool parse_uint(const char *s, uint64_t max, uint64_t *out)
{
    if (!s || !*s) return false;
    uint64_t v = 0;
    for (; *s; ++s) {
        if (*s < '0' || *s > '9') return false;
        unsigned d = (unsigned)(*s - '0');
        if (v > max / 10 || (v == max / 10 && d > max % 10)) return false;
        v = v * 10 + d;
    }
    *out = v;
    return true;
}

static bool is_stopping(worker_t *w)
{
    pthread_mutex_lock(&w->lock);
    bool value = w->stopping;
    pthread_mutex_unlock(&w->lock);
    return value;
}

static bool is_disconnected(worker_t *w)
{
    pthread_mutex_lock(&w->lock);
    bool value = w->disconnected;
    pthread_mutex_unlock(&w->lock);
    return value;
}

static int write_all(int fd, const void *data, size_t length)
{
    const char *p = data;
    while (length) {
        ssize_t n = send(fd, p, length, MSG_NOSIGNAL);
        if (n > 0) { p += n; length -= (size_t)n; }
        else if (n < 0 && errno == EINTR) continue;
        else return -1;
    }
    return 0;
}

static int send_request(worker_t *w, req_kind_t kind, const char *format, ...)
    __attribute__((format(printf, 3, 4)));
static int send_request(worker_t *w, req_kind_t kind, const char *format, ...)
{
    char frame[FRAME_BYTES];
    va_list args;
    va_start(args, format);
    int n = vsnprintf(frame, sizeof frame, format, args);
    va_end(args);
    if (n < 0 || (size_t)n >= sizeof frame) { errno = EMSGSIZE; return -1; }

    pthread_mutex_lock(&w->send_lock);
    pthread_mutex_lock(&w->lock);
    bool disconnected = w->disconnected;
    pthread_mutex_unlock(&w->lock);
    if (disconnected || w->reply_count == REPLY_RING) {
        pthread_mutex_unlock(&w->send_lock);
        errno = disconnected ? ENOTCONN : ENOBUFS;
        return -1;
    }
    w->replies[(w->reply_head + w->reply_count++) % REPLY_RING] = (unsigned char)kind;
    int rc = write_all(w->sock, frame, (size_t)n);
    if (rc < 0) {
        /* Remove this request. Other writers cannot enqueue while send_lock is held. */
        w->reply_count--;
    }
    int saved = errno;
    pthread_mutex_unlock(&w->send_lock);
    errno = saved;
    return rc;
}

static int send_output(worker_t *w, const job_t *job, const char *data, size_t length)
{
    char header[FRAME_BYTES];
    int n = snprintf(header, sizeof header, "OUTPUT %s %s %zu\n", job->id, job->ticket, length);
    if (n < 0 || (size_t)n >= sizeof header) { errno = EMSGSIZE; return -1; }
    pthread_mutex_lock(&w->send_lock);
    pthread_mutex_lock(&w->lock);
    bool disconnected = w->disconnected;
    pthread_mutex_unlock(&w->lock);
    if (disconnected || w->reply_count == REPLY_RING) {
        pthread_mutex_unlock(&w->send_lock);
        errno = disconnected ? ENOTCONN : ENOBUFS;
        return -1;
    }
    w->replies[(w->reply_head + w->reply_count++) % REPLY_RING] = REQ_OUTPUT;
    int rc = write_all(w->sock, header, (size_t)n);
    if (rc == 0 && length) rc = write_all(w->sock, data, length);
    if (rc < 0) w->reply_count--;
    int saved = errno;
    pthread_mutex_unlock(&w->send_lock);
    errno = saved;
    return rc;
}

static bool pop_expected(worker_t *w, req_kind_t *kind)
{
    pthread_mutex_lock(&w->send_lock);
    bool have = w->reply_count != 0;
    if (have) {
        *kind = (req_kind_t)w->replies[w->reply_head];
        w->reply_head = (w->reply_head + 1) % REPLY_RING;
        --w->reply_count;
    }
    pthread_mutex_unlock(&w->send_lock);
    return have;
}

static size_t expected_count(worker_t *w)
{
    pthread_mutex_lock(&w->send_lock);
    size_t count = w->reply_count;
    pthread_mutex_unlock(&w->send_lock);
    return count;
}

static void free_job(job_t *job)
{
    if (job) { free(job->command); free(job); }
}

static void wake_reader(worker_t *w)
{
    (void)write(w->wake_wr, "w", 1);
}

/* The socket remains open for a graceful SIGINT/SIGTERM so each active job can
 * send OUTPUT and FINISH. A real connection loss is the only reason to shut it
 * down immediately. */
static void connection_lost(worker_t *w)
{
    pthread_mutex_lock(&w->lock);
    if (!w->disconnected) {
        w->disconnected = true;
        w->stopping = true;
        for (unsigned i = 0; i < w->capacity; ++i)
            if (w->running[i]) exec_job_cancel(w->running[i]);
        pthread_cond_broadcast(&w->work);
    }
    pthread_mutex_unlock(&w->lock);
    (void)shutdown(w->sock, SHUT_RDWR);
    wake_reader(w);
}

static void graceful_stop(worker_t *w)
{
    job_t *queued;
    pthread_mutex_lock(&w->lock);
    if (w->stopping) { pthread_mutex_unlock(&w->lock); return; }
    w->stopping = true;
    w->graceful = true;
    for (unsigned i = 0; i < w->capacity; ++i) {
        if (w->running[i]) {
            w->shutdown_kill[i] = true;
            exec_job_cancel(w->running[i]);
        }
    }
    queued = w->queue_head;
    w->queue_head = w->queue_tail = NULL;
    pthread_cond_broadcast(&w->work);
    pthread_mutex_unlock(&w->lock);

    while (queued) {
        job_t *next = queued->next;
        if (!is_disconnected(w) &&
            send_request(w, REQ_REQUEUE, "REQUEUE %s %s\n", queued->id, queued->ticket) < 0)
            connection_lost(w);
        free_job(queued);
        queued = next;
    }
    wake_reader(w);
}

static void format_outcome(const exec_result_t *r, char *buf, size_t size)
{
    switch (r->outcome) {
    case EXEC_EXITED:    snprintf(buf, size, "DONE %d", r->exit_code); break;
    case EXEC_SIGNALED:  snprintf(buf, size, "KILLED SIGNAL %d", r->term_signal); break;
    case EXEC_TIMED_OUT: snprintf(buf, size, "KILLED TIMEOUT"); break;
    default:             snprintf(buf, size, "CANCELLED"); break;
    }
}

static void run_job(worker_t *w, const job_t *job, exec_job_t *exec_job, unsigned slot)
{
    char outcome[64];
    printf("worker: start id=%s ticket=%s timeout=%u priority=%u cmd=%s\n",
           job->id, job->ticket, job->timeout_s, job->priority, job->command);
    exec_result_t result;
    bool have_result = false;
    if (exec_job && exec_job_run(exec_job, &result) == 0) {
        have_result = true;
        format_outcome(&result, outcome, sizeof outcome);
        pthread_mutex_lock(&w->lock);
        bool shutdown_kill = w->graceful && w->shutdown_kill[slot];
        bool disconnected = w->disconnected;
        pthread_mutex_unlock(&w->lock);
        if (shutdown_kill && result.outcome == EXEC_CANCELLED)
            snprintf(outcome, sizeof outcome, "KILLED SIGNAL 9");
        printf("worker: output id=%s ticket=%s bytes=%zu%s\n", job->id, job->ticket,
               result.output_len, result.output_truncated ? " (truncated)" : "");
        if (!disconnected) {
            if (result.output_truncated) {
                /* The executor explicitly reports truncation; never claim a
                 * successful complete result when bytes were discarded. */
                snprintf(outcome, sizeof outcome, "DONE 125");
            }
            if (send_output(w, job, result.output, result.output_len) < 0) {
                logf_err("cannot send OUTPUT for id=%s: %s", job->id, strerror(errno));
                connection_lost(w);
            } else if (send_request(w, REQ_FINISH, "FINISH %s %s %s\n",
                                    job->id, job->ticket, outcome) < 0) {
                logf_err("cannot send FINISH for id=%s: %s", job->id, strerror(errno));
                connection_lost(w);
            } else {
                printf("worker: finish sent id=%s ticket=%s %s\n", job->id, job->ticket, outcome);
            }
        }
        exec_result_free(&result);
    } else {
        logf_err("cannot run id=%s: %s", job->id, strerror(errno));
        snprintf(outcome, sizeof outcome, "DONE %d", LAUNCH_FAILED_EXIT);
        pthread_mutex_lock(&w->lock);
        bool disconnected = w->disconnected;
        pthread_mutex_unlock(&w->lock);
        if (!disconnected) {
            if (send_output(w, job, NULL, 0) < 0 ||
                send_request(w, REQ_FINISH, "FINISH %s %s %s\n", job->id, job->ticket, outcome) < 0)
                connection_lost(w);
        }
    }
    (void)have_result;
}

static void *job_thread(void *argument)
{
    thread_arg_t *thread = argument;
    worker_t *w = thread->worker;
    unsigned slot = thread->index;
    for (;;) {
        pthread_mutex_lock(&w->lock);
        while (!w->stopping && !w->queue_head) pthread_cond_wait(&w->work, &w->lock);
        if (w->stopping || w->disconnected) { pthread_mutex_unlock(&w->lock); return NULL; }
        job_t *job = w->queue_head;
        w->queue_head = job->next;
        if (!w->queue_head) w->queue_tail = NULL;
        job->next = NULL;
        exec_job_t *ej = exec_job_new(job->command, job->timeout_s);
        w->running[slot] = ej;
        w->running_jobs[slot] = job;
        w->shutdown_kill[slot] = false;
        ++w->active_count;
        pthread_mutex_unlock(&w->lock);

        run_job(w, job, ej, slot);

        pthread_mutex_lock(&w->lock);
        w->running[slot] = NULL;
        w->running_jobs[slot] = NULL;
        w->shutdown_kill[slot] = false;
        if (w->active_count) --w->active_count;
        pthread_cond_broadcast(&w->work);
        pthread_mutex_unlock(&w->lock);
        exec_job_free(ej);
        free_job(job);
    }
}

static char *next_field(char **cursor)
{
    char *start = *cursor;
    if (!start) return NULL;
    char *space = strchr(start, ' ');
    if (!space) return NULL;
    *space = '\0';
    *cursor = space + 1;
    return *start ? start : NULL;
}

static job_t *parse_job(char *args)
{
    char *rest = args;
    char *id = next_field(&rest), *ticket = next_field(&rest),
         *timeout = next_field(&rest), *priority = next_field(&rest);
    uint64_t t, ticket_value, prio;
    if (!id || !ticket || !timeout || !priority || !rest || !*rest) return NULL;
    if (strlen(id) >= JOB_ID_MAX || strlen(ticket) >= TICKET_MAX ||
        !parse_uint(ticket, UINT64_MAX, &ticket_value) || ticket_value == 0 ||
        !parse_uint(timeout, UINT_MAX, &t) || t == 0 ||
        !parse_uint(priority, UINT_MAX, &prio) || prio > 9) return NULL;
    job_t *job = calloc(1, sizeof *job);
    if (!job) return NULL;
    job->command = strdup(rest);
    if (!job->command) { free(job); return NULL; }
    strcpy(job->id, id); strcpy(job->ticket, ticket);
    job->timeout_s = (unsigned)t; job->priority = (unsigned)prio;
    return job;
}

static bool is_offered(worker_t *w, const char *command)
{
    for (size_t i = 0; i < w->offer_count; ++i)
        if (strcmp(w->offers[i], command) == 0) return true;
    return false;
}

static bool handle_job_line(worker_t *w, char *line)
{
    job_t *job = parse_job(line + 4);
    if (!job) {
        /* We cannot safely identify this reservation. Closing the connection
         * makes the server release and requeue every ticket owned by it. */
        logf_err("malformed JOB frame; dropping connection to release reservations");
        connection_lost(w);
        return true;
    }
    if (!is_offered(w, job->command)) {
        logf_err("refusing unoffered command for id=%s", job->id);
        if (send_request(w, REQ_REQUEUE, "REQUEUE %s %s\n", job->id, job->ticket) < 0)
            connection_lost(w);
        free_job(job);
        return true;
    }
    pthread_mutex_lock(&w->lock);
    bool stopping = w->stopping || w->disconnected;
    if (!stopping) {
        job->next = NULL;
        if (w->queue_tail) w->queue_tail->next = job;
        else w->queue_head = job;
        w->queue_tail = job;
        pthread_cond_signal(&w->work);
    }
    pthread_mutex_unlock(&w->lock);
    if (stopping) {
        if (!is_disconnected(w) && send_request(w, REQ_REQUEUE, "REQUEUE %s %s\n", job->id, job->ticket) < 0)
            connection_lost(w);
        free_job(job);
    }
    return true;
}

static void complete_queued_cancel(worker_t *w, job_t *job)
{
    if (send_output(w, job, NULL, 0) < 0 ||
        send_request(w, REQ_FINISH, "FINISH %s %s CANCELLED\n", job->id, job->ticket) < 0)
        connection_lost(w);
    free_job(job);
}

static bool handle_cancel_line(worker_t *w, char *line)
{
    char *rest = line + 7;
    char *id = next_field(&rest);
    uint64_t ticket;
    if (!id || !rest || !parse_uint(rest, UINT64_MAX, &ticket) || ticket == 0) {
        logf_err("malformed CANCEL frame");
        return true;
    }
    job_t *queued_job = NULL;
    pthread_mutex_lock(&w->lock);
    job_t **link = &w->queue_head;
    while (*link && (strcmp((*link)->id, id) != 0 || strcmp((*link)->ticket, rest) != 0))
        link = &(*link)->next;
    if (*link) {
        queued_job = *link;
        *link = queued_job->next;
        if (w->queue_tail == queued_job) {
            w->queue_tail = NULL;
            for (job_t *j = w->queue_head; j; j = j->next) w->queue_tail = j;
        }
        queued_job->next = NULL;
    } else {
        for (unsigned i = 0; i < w->capacity; ++i) {
            job_t *j = w->running_jobs[i];
            if (j && strcmp(j->id, id) == 0 && strcmp(j->ticket, rest) == 0 && w->running[i]) {
                exec_job_cancel(w->running[i]);
                pthread_mutex_unlock(&w->lock);
                printf("worker: CANCEL accepted id=%s ticket=%s\n", id, rest);
                return true;
            }
        }
    }
    pthread_mutex_unlock(&w->lock);
    if (queued_job) {
        printf("worker: CANCEL removed queued id=%s ticket=%s\n", queued_job->id, queued_job->ticket);
        complete_queued_cancel(w, queued_job);
    } else {
        logf_err("ignored stale CANCEL id=%s ticket=%s", id, rest);
    }
    return true;
}

static bool handle_line(worker_t *w, char *line)
{
    if (!strncmp(line, "JOB ", 4)) return handle_job_line(w, line);
    if (!strncmp(line, "CANCEL ", 7)) return handle_cancel_line(w, line);

    bool ok = !strncmp(line, "OK ", 3);
    bool err = !strncmp(line, "ERR ", 4) || !strcmp(line, "ERR");
    if (!ok && !err) { logf_err("unexpected frame ignored: %.80s", line); return true; }
    req_kind_t kind;
    if (!pop_expected(w, &kind)) {
        logf_err("unsolicited reply from server: %.80s", line);
        return false;
    }
    if (err) {
        if (kind == REQ_FINISH && strstr(line, "STALE")) {
            logf_err("server rejected stale FINISH: %.80s", line);
            return true;
        }
        logf_err("server rejected %s: %.80s", req_tag[kind], line);
        if (kind == REQ_REQUEUE) return true;
        return false;
    }
    if (strcmp(line + 3, req_tag[kind]) != 0) {
        logf_err("reply \"%.40s\" does not match request %s", line, req_tag[kind]);
        return false;
    }
    if (kind == REQ_WORKER || kind == REQ_OFFER) w->registration_pending--;
    return true;
}

typedef enum { LINE_OK, LINE_EOF, LINE_STOP, LINE_ERROR } line_status_t;

static line_status_t read_frame(worker_t *w, char *line, size_t line_size, bool draining)
{
    for (;;) {
        char *nl = memchr(w->rbuf, '\n', w->rlen);
        if (nl) {
            size_t n = (size_t)(nl - w->rbuf);
            if (n >= line_size) { logf_err("frame longer than %d bytes", FRAME_BYTES); return LINE_ERROR; }
            memcpy(line, w->rbuf, n); line[n] = '\0';
            w->rlen -= n + 1; memmove(w->rbuf, nl + 1, w->rlen);
            return LINE_OK;
        }
        if (w->rlen == sizeof w->rbuf) { logf_err("frame too long"); return LINE_ERROR; }
        if (!draining && (g_signal || is_stopping(w))) return LINE_STOP;
        struct pollfd fds[2] = {
            { .fd = w->sock, .events = POLLIN },
            { .fd = draining ? -1 : w->wake_rd, .events = POLLIN }
        };
        if (poll(fds, 2, -1) < 0) {
            if (errno == EINTR) continue;
            logf_err("poll: %s", strerror(errno)); return LINE_ERROR;
        }
        if (!draining && (fds[1].revents & POLLIN)) return LINE_STOP;
        if (fds[0].revents) {
            ssize_t n = recv(w->sock, w->rbuf + w->rlen, sizeof w->rbuf - w->rlen, 0);
            if (n > 0) {
                if (memchr(w->rbuf + w->rlen, '\0', (size_t)n)) { logf_err("NUL byte in protocol frame"); return LINE_ERROR; }
                w->rlen += (size_t)n;
            } else if (n == 0) return LINE_EOF;
            else if (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK) {
                logf_err("recv: %s", strerror(errno)); return LINE_ERROR;
            }
        }
    }
}

static int await_registration(worker_t *w)
{
    char line[FRAME_BYTES];
    while (w->registration_pending > 0) {
        line_status_t st = read_frame(w, line, sizeof line, false);
        if (st != LINE_OK || !handle_line(w, line)) return -1;
    }
    return 0;
}

static int register_worker(worker_t *w)
{
    w->registration_pending = 1;
    if (send_request(w, REQ_WORKER, "WORKER %u\n", w->capacity) < 0 || await_registration(w) < 0)
        return -1;
    for (size_t i = 0; i < w->offer_count; ++i) {
        w->registration_pending = 1;
        if (send_request(w, REQ_OFFER, "OFFER %s\n", w->offers[i]) < 0 || await_registration(w) < 0)
            return -1;
    }
    return 0;
}

static int validate_command(const char *command, size_t index)
{
    size_t len = strlen(command);
    if (len == 0 || len > MAX_COMMAND || strpbrk(command, "\r\n")) {
        logf_err("invalid OFFER #%zu (must be 1..%d bytes, no line breaks)", index, MAX_COMMAND);
        return -1;
    }
    return 0;
}

static int add_offer(worker_t *w, const char *command)
{
    if (w->offer_count == MAX_OFFERS || validate_command(command, w->offer_count + 1) < 0) return -1;
    for (size_t i = 0; i < w->offer_count; ++i)
        if (strcmp(w->offers[i], command) == 0) return 0;
    char *copy = strdup(command);
    if (!copy) return -1;
    w->offers[w->offer_count++] = copy;
    return 0;
}

static int load_offers(worker_t *w, int legacy_count, char **legacy, const char *program)
{
    if (legacy_count > 0) {
        for (int i = 0; i < legacy_count; ++i)
            if (add_offer(w, legacy[i]) < 0) return -1;
        return 0;
    }
    const char *configured = getenv("UNIVER_OS_OFFERS_FILE");
    char adjacent[PATH_MAX];
    const char *path = configured && *configured ? configured : "worker.offers";
    FILE *file = fopen(path, "r");
    if (!file && !(configured && *configured) && strchr(program, '/')) {
        const char *slash = strrchr(program, '/');
        size_t prefix = (size_t)(slash - program + 1);
        if (prefix + sizeof "worker.offers" <= sizeof adjacent) {
            memcpy(adjacent, program, prefix);
            strcpy(adjacent + prefix, "worker.offers");
            path = adjacent;
            file = fopen(path, "r");
        }
    }
    if (!file) {
        logf_err("cannot open OFFER file '%s': %s", path, strerror(errno));
        return -1;
    }
    char *line = NULL;
    size_t cap = 0;
    ssize_t n;
    int rc = 0;
    while ((n = getline(&line, &cap, file)) >= 0) {
        while (n > 0 && (line[n - 1] == '\n' || line[n - 1] == '\r')) line[--n] = '\0';
        if (n == 0 || line[0] == '#') continue;
        if (add_offer(w, line) < 0) { rc = -1; break; }
    }
    if (ferror(file)) rc = -1;
    free(line);
    fclose(file);
    if (rc == 0 && w->offer_count == 0) { logf_err("OFFER file contains no commands"); rc = -1; }
    return rc;
}

static int make_cloexec_pipe(int fds[2])
{
    if (pipe2(fds, O_CLOEXEC | O_NONBLOCK) < 0) { logf_err("pipe: %s", strerror(errno)); return -1; }
    return 0;
}

static void usage(FILE *out, const char *program)
{
    fprintf(out,
        "Usage: %s <host> <port> [K]\n"
        "       %s --help\n\n"
        "K is the maximum number of concurrent tasks (default 1, range 1..%d).\n"
        "Supported exact command lines are read from worker.offers, one per line;\n"
        "set UNIVER_OS_OFFERS_FILE to use another file.\n"
        "Each command is executed by /bin/sh -c. stdout and stderr are captured\n"
        "and transferred to the server before FINISH. SIGINT/SIGTERM stop new work,\n"
        "kill active process groups with SIGKILL and report KILLED SIGNAL 9.\n",
        program, program, MAX_CAPACITY);
}

static bool parse_cli(int argc, char **argv, uint64_t *port, uint64_t *capacity,
                      int *legacy_count, char ***legacy)
{
    if (argc < 3 || !argv[1][0] || !parse_uint(argv[2], 65535, port) || *port == 0)
        return false;
    *capacity = 1;
    *legacy_count = 0;
    *legacy = NULL;
    if (argc == 3) return true;
    if (argc == 4) return parse_uint(argv[3], MAX_CAPACITY, capacity) && *capacity > 0;
    /* Backwards-compatible legacy form; the required form no longer needs it. */
    if (argc >= 5) {
        if (!parse_uint(argv[3], MAX_CAPACITY, capacity) || *capacity == 0) return false;
        *legacy_count = argc - 4;
        *legacy = argv + 4;
        return true;
    }
    return false;
}

int main(int argc, char **argv)
{
    if (argc >= 2 && (!strcmp(argv[1], "--help") || !strcmp(argv[1], "-h"))) {
        usage(stdout, argv[0]);
        return 0;
    }
    uint64_t port, capacity;
    int legacy_count;
    char **legacy;
    if (!parse_cli(argc, argv, &port, &capacity, &legacy_count, &legacy)) {
        usage(stderr, argv[0]);
        return 2;
    }
    setvbuf(stdout, NULL, _IOLBF, 0);
    worker_t *w = calloc(1, sizeof *w);
    if (!w) { logf_err("out of memory"); return 1; }
    w->sock = -1;
    w->capacity = (unsigned)capacity;
    w->offers = calloc(MAX_OFFERS, sizeof *w->offers);
    if (!w->offers || load_offers(w, legacy_count, legacy, argv[0]) < 0) {
        logf_err("failed to load supported command list");
        return 1;
    }
    int wake[2];
    if (make_cloexec_pipe(wake) < 0) return 1;
    w->wake_rd = wake[0]; w->wake_wr = wake[1];
    int rc = pthread_mutex_init(&w->send_lock, NULL);
    if (rc) { logf_err("pthread_mutex_init: %s", strerror(rc)); return 1; }
    rc = pthread_mutex_init(&w->lock, NULL);
    if (rc) { logf_err("pthread_mutex_init: %s", strerror(rc)); return 1; }
    rc = pthread_cond_init(&w->work, NULL);
    if (rc) { logf_err("pthread_cond_init: %s", strerror(rc)); return 1; }

    g_wake_fd = w->wake_wr;
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_signal;
    sigemptyset(&sa.sa_mask);
    if (sigaction(SIGINT, &sa, NULL) < 0 || sigaction(SIGTERM, &sa, NULL) < 0) {
        logf_err("sigaction: %s", strerror(errno)); return 1;
    }
    w->sock = client_connect(argv[1], (int)port);
    (void)fcntl(w->sock, F_SETFD, FD_CLOEXEC);

    sigset_t blocked, previous;
    sigemptyset(&blocked); sigaddset(&blocked, SIGINT); sigaddset(&blocked, SIGTERM);
    (void)pthread_sigmask(SIG_BLOCK, &blocked, &previous);
    int status = 0;
    for (unsigned i = 0; i < w->capacity; ++i) {
        w->args[i] = (thread_arg_t){ .worker = w, .index = i };
        rc = pthread_create(&w->threads[i], NULL, job_thread, &w->args[i]);
        if (rc) { logf_err("pthread_create: %s", strerror(rc)); status = 1; break; }
        ++w->started;
    }
    (void)pthread_sigmask(SIG_SETMASK, &previous, NULL);

    if (status == 0 && register_worker(w) == 0) {
        printf("worker: registered K=%u offers=%zu\n", w->capacity, w->offer_count);
        char line[FRAME_BYTES];
        for (;;) {
            line_status_t st = read_frame(w, line, sizeof line, false);
            if (st == LINE_EOF) { logf_err("server closed the connection"); status = 1; break; }
            if (st == LINE_ERROR || (st == LINE_OK && !handle_line(w, line))) { status = 1; break; }
            if (st == LINE_STOP) {
                if (g_signal) {
                    printf("worker: signal %d received, graceful shutdown\n", (int)g_signal);
                    graceful_stop(w);
                    break;
                }
                if (is_disconnected(w)) { status = 1; break; }
            }
        }
    } else {
        status = 1;
    }

    if (g_signal && !is_disconnected(w)) {
        graceful_stop(w);
        /* Keep the socket reader alive while all in-flight jobs persist output,
         * send FINISH and receive the server's acknowledgements. */
        for (;;) {
            pthread_mutex_lock(&w->lock);
            unsigned active = w->active_count;
            pthread_mutex_unlock(&w->lock);
            if (active == 0 && expected_count(w) == 0) break;
            char line[FRAME_BYTES];
            line_status_t st = read_frame(w, line, sizeof line, true);
            if (st == LINE_OK) {
                if (!handle_line(w, line)) { status = 1; connection_lost(w); break; }
            } else if (st == LINE_EOF || st == LINE_ERROR) {
                logf_err("connection lost while draining shutdown results");
                status = 1;
                connection_lost(w);
                break;
            }
        }
    } else if (!is_disconnected(w)) {
        /* A protocol error or registration failure is not a graceful shutdown. */
        connection_lost(w);
    }

    for (unsigned i = 0; i < w->started; ++i) (void)pthread_join(w->threads[i], NULL);
    if (w->disconnected) status = 1;
    for (job_t *j = w->queue_head, *next; j; j = next) { next = j->next; free_job(j); }
    if (w->sock >= 0) close(w->sock);
    g_wake_fd = -1;
    close(w->wake_rd); close(w->wake_wr);
    for (size_t i = 0; i < w->offer_count; ++i) free(w->offers[i]);
    free(w->offers);
    pthread_mutex_destroy(&w->send_lock);
    pthread_mutex_destroy(&w->lock);
    pthread_cond_destroy(&w->work);
    printf("worker: stopped\n");
    free(w);
    return status;
}
