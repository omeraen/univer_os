// Person 2 - Worker and Limits.
// Connect to the server, announce capacity K, receive jobs and report results.
// Manage up to K concurrent jobs through the executor and shut down cleanly.
//
// Usage: worker <host> <port> <K> <command>...      (see --help)
//
// Threads
//   main thread    the ONLY reader of the socket. Registers, then reads JOB
//                  frames and server replies. Owns signal wake-ups.
//   K job threads  each takes one queued job, runs it with the executor and
//                  sends FINISH. At most K jobs execute at once by construction.
//
// Shared state and who protects it
//   lock       job queue, `stopping`, running[] (handles used for cancellation)
//   send_lock  every socket write AND the FIFO of expected replies. A request is
//              pushed onto the FIFO under the same lock that writes it, so the
//              server's in-order replies can be matched even when several
//              threads send concurrently.
//
// The server may send JOB at any moment (also between OK OFFER and the next
// OFFER, or before an OK FINISH), so replies are never read "by request": the
// reader classifies each line by its verb (JOB / OK / ERR).
#define _GNU_SOURCE
#include "executor.h"
#include "../net.h" /* instructor-provided; only client_connect() is used */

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

enum {
    MAX_CAPACITY = 256,    /* upper bound for K (one thread per slot) */
    MAX_OFFERS = 128,      /* server limit: offers per worker */
    MAX_COMMAND = 3968,    /* server limit: command bytes in one frame */
    FRAME_BYTES = 4096,    /* server limit: a frame including the LF */
    READ_BUF = 8192,
    REPLY_RING = 2048,     /* > MAX_CAPACITY + registration requests */
    JOB_ID_MAX = 64,       /* SCHED_JOB_ID_BYTES in scheduler.h */
    TICKET_MAX = 24,
    LAUNCH_FAILED_EXIT = 126 /* reported as DONE 126 if we cannot start a job */
};

/* ---- signals: handler only sets a flag and pokes the wake pipe ---------- */

static volatile sig_atomic_t g_signal = 0;
static volatile sig_atomic_t g_wake_fd = -1;

static void on_signal(int signo)
{
    int saved = errno;
    g_signal = signo;
    if (g_wake_fd >= 0) {
        ssize_t rc = write((int)g_wake_fd, "s", 1); /* async-signal-safe */
        (void)rc;
    }
    errno = saved;
}

/* ---- data types ---------------------------------------------------------- */

typedef struct job {
    char id[JOB_ID_MAX];
    char ticket[TICKET_MAX]; /* kept as received: echoed back unchanged */
    unsigned timeout_s;
    unsigned priority;
    char *command;
    struct job *next;
} job_t;

typedef enum { REQ_WORKER, REQ_OFFER, REQ_FINISH } req_kind_t;
static const char *const req_tag[] = { "WORKER", "OFFER", "FINISH" };

typedef struct worker worker_t;
typedef struct {
    worker_t *w;
    unsigned index;
} thread_arg_t;

struct worker {
    int sock, wake_rd, wake_wr;
    unsigned capacity;

    pthread_mutex_t send_lock;           /* socket writes + reply FIFO */
    unsigned char replies[REPLY_RING];
    size_t reply_head, reply_count;

    pthread_mutex_t lock;                /* queue, stopping, running[] */
    pthread_cond_t work;
    job_t *queue_head, *queue_tail;
    bool stopping;
    exec_job_t *running[MAX_CAPACITY];

    pthread_t threads[MAX_CAPACITY];
    thread_arg_t args[MAX_CAPACITY];
    unsigned started;                    /* threads actually created */

    char rbuf[READ_BUF];                 /* reader thread only */
    size_t rlen;
    int registration_pending;            /* reader thread only */
};

/* ---- small utilities ----------------------------------------------------- */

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
    if (!s || !*s)
        return false;
    uint64_t v = 0;
    for (; *s; ++s) {
        if (*s < '0' || *s > '9')
            return false;
        unsigned d = (unsigned)(*s - '0');
        if (v > max / 10 || (v == max / 10 && d > max % 10))
            return false;
        v = v * 10 + d;
    }
    *out = v;
    return true;
}

static bool is_stopping(worker_t *w)
{
    pthread_mutex_lock(&w->lock);
    bool s = w->stopping;
    pthread_mutex_unlock(&w->lock);
    return s;
}

/* Idempotent, callable from any thread (never from a signal handler).
 * Cancels every running job so their process groups are killed and reaped,
 * wakes idle job threads, unblocks a thread stuck in send() and the reader. */
static void request_stop(worker_t *w)
{
    pthread_mutex_lock(&w->lock);
    if (!w->stopping) {
        w->stopping = true;
        for (unsigned i = 0; i < w->capacity; ++i)
            if (w->running[i])
                exec_job_cancel(w->running[i]);
        pthread_cond_broadcast(&w->work);
    }
    pthread_mutex_unlock(&w->lock);
    shutdown(w->sock, SHUT_RDWR); /* server sees EOF and requeues our jobs */
    ssize_t rc = write(w->wake_wr, "w", 1);
    (void)rc;
}

/* ---- sending ------------------------------------------------------------- */

static int write_all(int fd, const char *buf, size_t len)
{
    while (len > 0) {
        ssize_t n = send(fd, buf, len, MSG_NOSIGNAL);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        buf += n;
        len -= (size_t)n;
    }
    return 0;
}

static int send_request(worker_t *w, req_kind_t kind, const char *fmt, ...)
    __attribute__((format(printf, 3, 4)));
static int send_request(worker_t *w, req_kind_t kind, const char *fmt, ...)
{
    char frame[FRAME_BYTES + 16];
    va_list ap;
    va_start(ap, fmt);
    int len = vsnprintf(frame, sizeof frame, fmt, ap);
    va_end(ap);
    if (len < 0 || len >= FRAME_BYTES) { /* would exceed the server's frame limit */
        errno = EMSGSIZE;
        return -1;
    }
    pthread_mutex_lock(&w->send_lock);
    if (w->reply_count == REPLY_RING) {
        pthread_mutex_unlock(&w->send_lock);
        errno = ENOBUFS;
        return -1;
    }
    w->replies[(w->reply_head + w->reply_count++) % REPLY_RING] = (unsigned char)kind;
    int rc = write_all(w->sock, frame, (size_t)len);
    int saved = errno;
    pthread_mutex_unlock(&w->send_lock);
    errno = saved;
    return rc;
}

static bool pop_expected(worker_t *w, req_kind_t *kind)
{
    pthread_mutex_lock(&w->send_lock);
    bool have = w->reply_count > 0;
    if (have) {
        *kind = (req_kind_t)w->replies[w->reply_head];
        w->reply_head = (w->reply_head + 1) % REPLY_RING;
        w->reply_count--;
    }
    pthread_mutex_unlock(&w->send_lock);
    return have;
}

/* ---- job queue and job threads ------------------------------------------ */

static void free_job(job_t *job)
{
    if (job) {
        free(job->command);
        free(job);
    }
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

/* Interface point for Person 3: the captured output lives in res->output
 * (res->output_len bytes) until exec_result_free(). Today it is only counted;
 * persistence has to happen here, BEFORE FINISH is sent (see docs). */
static void handle_output(const job_t *job, const exec_result_t *res)
{
    printf("worker: output id=%s ticket=%s bytes=%zu%s\n", job->id, job->ticket,
           res->output_len, res->output_truncated ? " (truncated)" : "");
}

static void run_job(worker_t *w, const job_t *job, exec_job_t *ej)
{
    char outcome[64];
    printf("worker: start id=%s ticket=%s timeout=%u priority=%u cmd=%s\n", job->id,
           job->ticket, job->timeout_s, job->priority, job->command);

    exec_result_t res;
    if (ej && exec_job_run(ej, &res) == 0) {
        format_outcome(&res, outcome, sizeof outcome);
        handle_output(job, &res);
        exec_result_free(&res);
    } else {
        logf_err("cannot run id=%s: %s", job->id, strerror(errno));
        snprintf(outcome, sizeof outcome, "DONE %d", LAUNCH_FAILED_EXIT);
    }

    if (is_stopping(w)) {
        /* Disconnected or shutting down: the server will requeue this job, so
         * a FINISH (even a true one) must not be sent. */
        printf("worker: discarded id=%s ticket=%s (stopping)\n", job->id, job->ticket);
        return;
    }
    if (send_request(w, REQ_FINISH, "FINISH %s %s %s\n", job->id, job->ticket, outcome) < 0) {
        logf_err("cannot send FINISH for id=%s: %s", job->id, strerror(errno));
        request_stop(w);
        return;
    }
    printf("worker: finished id=%s ticket=%s %s\n", job->id, job->ticket, outcome);
}

static void *job_thread(void *arg)
{
    thread_arg_t *ta = arg;
    worker_t *w = ta->w;
    for (;;) {
        pthread_mutex_lock(&w->lock);
        while (!w->stopping && !w->queue_head)
            pthread_cond_wait(&w->work, &w->lock);
        if (w->stopping) {
            pthread_mutex_unlock(&w->lock);
            return NULL;
        }
        job_t *job = w->queue_head;
        w->queue_head = job->next;
        if (!w->queue_head)
            w->queue_tail = NULL;

        /* Publish the handle under the lock so request_stop() can always
         * cancel it, even before exec_job_run() has started the process. */
        exec_job_t *ej = exec_job_new(job->command, job->timeout_s);
        w->running[ta->index] = ej;
        pthread_mutex_unlock(&w->lock);

        run_job(w, job, ej);

        pthread_mutex_lock(&w->lock);
        w->running[ta->index] = NULL;
        pthread_mutex_unlock(&w->lock);
        exec_job_free(ej);
        free_job(job);
    }
}

/* ---- incoming frames ----------------------------------------------------- */

/* Next space-separated header field; the rest of the line stays in *cursor. */
static char *next_field(char **cursor)
{
    char *start = *cursor;
    if (!start)
        return NULL;
    char *space = strchr(start, ' ');
    if (!space)
        return NULL;
    *space = '\0';
    *cursor = space + 1;
    return *start ? start : NULL;
}

/* "<id> <ticket> <timeout> <priority> <command>" -> job. NULL if malformed. */
static job_t *parse_job(char *args)
{
    char *rest = args;
    char *id = next_field(&rest);
    char *ticket = next_field(&rest);
    char *timeout = next_field(&rest);
    char *priority = next_field(&rest);
    uint64_t t, ticket_value, prio;
    if (!id || !ticket || !timeout || !priority || !rest || !*rest)
        return NULL;
    if (strlen(id) >= JOB_ID_MAX || strlen(ticket) >= TICKET_MAX ||
        !parse_uint(ticket, UINT64_MAX, &ticket_value) ||
        !parse_uint(timeout, UINT_MAX, &t) || t == 0 || !parse_uint(priority, UINT_MAX, &prio))
        return NULL;
    job_t *job = calloc(1, sizeof *job);
    if (!job)
        return NULL;
    job->command = strdup(rest); /* everything after the 4th space, verbatim */
    if (!job->command) {
        free(job);
        return NULL;
    }
    snprintf(job->id, sizeof job->id, "%s", id);
    snprintf(job->ticket, sizeof job->ticket, "%s", ticket);
    job->timeout_s = (unsigned)t;
    job->priority = (unsigned)prio;
    return job;
}

/* Returns false on a fatal protocol error. */
static bool handle_job_line(worker_t *w, char *line)
{
    job_t *job = parse_job(line + 4);
    if (!job) {
        logf_err("malformed JOB frame ignored");
        return true;
    }
    pthread_mutex_lock(&w->lock);
    if (w->stopping) {
        pthread_mutex_unlock(&w->lock);
        free_job(job);
        return true;
    }
    /* A correct server never has more than K jobs outstanding; if it does, the
     * extra job just waits here. Concurrency still never exceeds K. */
    job->next = NULL;
    if (w->queue_tail)
        w->queue_tail->next = job;
    else
        w->queue_head = job;
    w->queue_tail = job;
    pthread_cond_signal(&w->work);
    pthread_mutex_unlock(&w->lock);
    return true;
}

static bool handle_line(worker_t *w, char *line)
{
    if (!strncmp(line, "JOB ", 4))
        return handle_job_line(w, line);

    bool ok = !strncmp(line, "OK ", 3);
    bool err = !strncmp(line, "ERR ", 4) || !strcmp(line, "ERR");
    if (!ok && !err) {
        logf_err("unexpected frame ignored: %.80s", line);
        return true;
    }
    req_kind_t kind;
    if (!pop_expected(w, &kind)) {
        logf_err("unsolicited reply from server: %.80s", line);
        return false;
    }
    if (err) {
        if (kind == REQ_FINISH) {
            /* ERR STALE: the job was already given to someone else. Not fatal. */
            logf_err("server rejected FINISH: %.80s", line);
            return true;
        }
        logf_err("server rejected %s: %.80s", req_tag[kind], line);
        return false;
    }
    if (strcmp(line + 3, req_tag[kind]) != 0) {
        logf_err("reply \"%.40s\" does not match request %s", line, req_tag[kind]);
        return false;
    }
    if (kind != REQ_FINISH)
        w->registration_pending--;
    return true;
}

typedef enum { LINE_OK, LINE_EOF, LINE_STOP, LINE_ERROR } line_status_t;

/* One LF-terminated frame, handling partial reads and EINTR. Wakes up for the
 * signal/stop pipe, so SIGTERM never waits for the server to send something. */
static line_status_t read_frame(worker_t *w, char *line, size_t line_size)
{
    for (;;) {
        char *nl = memchr(w->rbuf, '\n', w->rlen);
        if (nl) {
            size_t n = (size_t)(nl - w->rbuf);
            if (n >= line_size) {
                logf_err("frame longer than %d bytes", FRAME_BYTES);
                return LINE_ERROR;
            }
            memcpy(line, w->rbuf, n);
            line[n] = '\0';
            w->rlen -= n + 1;
            memmove(w->rbuf, nl + 1, w->rlen);
            return LINE_OK;
        }
        if (w->rlen == sizeof w->rbuf) {
            logf_err("frame longer than %d bytes", FRAME_BYTES);
            return LINE_ERROR;
        }
        if (g_signal || is_stopping(w))
            return LINE_STOP;

        struct pollfd fds[2] = { { .fd = w->sock, .events = POLLIN },
                                 { .fd = w->wake_rd, .events = POLLIN } };
        if (poll(fds, 2, -1) < 0) {
            if (errno == EINTR)
                continue;
            logf_err("poll: %s", strerror(errno));
            return LINE_ERROR;
        }
        if (fds[1].revents & POLLIN)
            return LINE_STOP;
        if (fds[0].revents) {
            ssize_t n = recv(w->sock, w->rbuf + w->rlen, sizeof w->rbuf - w->rlen, 0);
            if (n > 0) {
                /* A NUL inside a frame would hide the rest from string
                 * handling; the server never sends one. */
                if (memchr(w->rbuf + w->rlen, '\0', (size_t)n)) {
                    logf_err("NUL byte in frame");
                    return LINE_ERROR;
                }
                w->rlen += (size_t)n;
            } else if (n == 0) {
                return LINE_EOF;
            } else if (errno != EINTR && errno != EAGAIN) {
                logf_err("recv: %s", strerror(errno));
                return LINE_ERROR;
            }
        }
    }
}

/* Read frames until all registration requests have been answered. */
static int await_registration(worker_t *w)
{
    char line[FRAME_BYTES];
    while (w->registration_pending > 0) {
        line_status_t st = read_frame(w, line, sizeof line);
        if (st == LINE_EOF)
            logf_err("server closed the connection during registration");
        if (st != LINE_OK || !handle_line(w, line))
            return -1;
    }
    return 0;
}

static int register_worker(worker_t *w, int noffers, char **offers)
{
    w->registration_pending = 1;
    if (send_request(w, REQ_WORKER, "WORKER %u\n", w->capacity) < 0 || await_registration(w) < 0)
        return -1;
    for (int i = 0; i < noffers; ++i) {
        w->registration_pending = 1;
        if (send_request(w, REQ_OFFER, "OFFER %s\n", offers[i]) < 0 || await_registration(w) < 0)
            return -1;
    }
    return 0;
}

/* ---- command line -------------------------------------------------------- */

static void usage(FILE *out, const char *prog)
{
    fprintf(out,
            "Usage: %s <host> <port> <K> <command>...\n"
            "       %s --help\n\n"
            "Connects to the job server, registers capacity K (1..%d) and offers\n"
            "each <command> exactly as written. The server only sends jobs whose\n"
            "command equals one of the offers (spaces and quotes included).\n"
            "At most K jobs run at the same time; each job runs under /bin/sh -c\n"
            "with its timeout, and its result is reported with FINISH.\n\n"
            "Example:\n"
            "  %s 127.0.0.1 5000 2 \"echo hello\" \"sleep 2\" \"ls | wc -l\"\n\n"
            "SIGINT/SIGTERM or a lost connection stop all running jobs (the whole\n"
            "process group of each) and exit. Up to %d commands, each at most %d bytes.\n",
            prog, prog, MAX_CAPACITY, prog, MAX_OFFERS, MAX_COMMAND);
}

static int validate_commands(int n, char **cmds)
{
    if (n < 1) {
        logf_err("at least one command to offer is required");
        return -1;
    }
    if (n > MAX_OFFERS) {
        logf_err("at most %d commands can be offered", MAX_OFFERS);
        return -1;
    }
    for (int i = 0; i < n; ++i) {
        size_t len = strlen(cmds[i]);
        if (len == 0 || len > MAX_COMMAND || strpbrk(cmds[i], "\n\r")) {
            logf_err("invalid command #%d (must be 1..%d bytes, no line breaks)", i + 1,
                     MAX_COMMAND);
            return -1;
        }
    }
    return 0;
}

static int make_cloexec_pipe(int fds[2])
{
    if (pipe2(fds, O_CLOEXEC | O_NONBLOCK) < 0) {
        logf_err("pipe: %s", strerror(errno));
        return -1;
    }
    return 0;
}

int main(int argc, char **argv)
{
    if (argc >= 2 && (!strcmp(argv[1], "--help") || !strcmp(argv[1], "-h"))) {
        usage(stdout, argv[0]);
        return 0;
    }
    if (argc < 5) {
        usage(stderr, argv[0]);
        return 2;
    }
    uint64_t port, capacity;
    if (!parse_uint(argv[2], 65535, &port) || port == 0) {
        logf_err("invalid port \"%s\"", argv[2]);
        return 2;
    }
    if (!parse_uint(argv[3], MAX_CAPACITY, &capacity) || capacity == 0) {
        logf_err("invalid K \"%s\" (must be 1..%d)", argv[3], MAX_CAPACITY);
        return 2;
    }
    int noffers = argc - 4;
    char **offers = argv + 4;
    if (validate_commands(noffers, offers) < 0)
        return 2;

    setvbuf(stdout, NULL, _IOLBF, 0);
    worker_t *w = calloc(1, sizeof *w);
    if (!w) {
        logf_err("out of memory");
        return 1;
    }
    w->capacity = (unsigned)capacity;
    int wake[2];
    if (make_cloexec_pipe(wake) < 0) {
        free(w);
        return 1;
    }
    w->wake_rd = wake[0];
    w->wake_wr = wake[1];
    pthread_mutex_init(&w->send_lock, NULL);
    pthread_mutex_init(&w->lock, NULL);
    pthread_cond_init(&w->work, NULL);

    g_wake_fd = w->wake_wr;
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_signal; /* no SA_RESTART: blocking calls see EINTR */
    sigemptyset(&sa.sa_mask);
    if (sigaction(SIGINT, &sa, NULL) < 0 || sigaction(SIGTERM, &sa, NULL) < 0) {
        logf_err("sigaction: %s", strerror(errno));
        return 1;
    }

    /* client_connect() exits the process with a message if it cannot connect. */
    w->sock = client_connect(argv[1], (int)port);
    (void)fcntl(w->sock, F_SETFD, FD_CLOEXEC); /* job children must not inherit it */

    /* Job threads must not take SIGINT/SIGTERM: block while creating them. */
    sigset_t blocked, previous;
    sigemptyset(&blocked);
    sigaddset(&blocked, SIGINT);
    sigaddset(&blocked, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &blocked, &previous);
    int status = 0;
    for (unsigned i = 0; i < w->capacity; ++i) {
        w->args[i] = (thread_arg_t){ .w = w, .index = i };
        int rc = pthread_create(&w->threads[i], NULL, job_thread, &w->args[i]);
        if (rc != 0) {
            logf_err("pthread_create: %s", strerror(rc));
            status = 1;
            break;
        }
        w->started++;
    }
    pthread_sigmask(SIG_SETMASK, &previous, NULL);

    if (status == 0 && register_worker(w, noffers, offers) == 0) {
        printf("worker: registered K=%u offers=%d\n", w->capacity, noffers);
        char line[FRAME_BYTES];
        for (;;) {
            line_status_t st = read_frame(w, line, sizeof line);
            if (st == LINE_EOF) {
                logf_err("server closed the connection");
                status = 1;
                break;
            }
            if (st == LINE_ERROR || (st == LINE_OK && !handle_line(w, line))) {
                status = 1;
                break;
            }
            if (st == LINE_STOP) {
                if (!g_signal)      /* a job thread asked to stop: send failure */
                    status = 1;
                break;
            }
        }
    } else {
        status = 1;
    }
    if (g_signal)
        printf("worker: signal %d received, shutting down\n", (int)g_signal);

    /* Shutdown: kill and reap every running job, then join all threads. */
    request_stop(w);
    for (unsigned i = 0; i < w->started; ++i)
        pthread_join(w->threads[i], NULL);
    for (job_t *j = w->queue_head, *next; j; j = next) {
        next = j->next;
        free_job(j);
    }
    close(w->sock);
    g_wake_fd = -1;
    close(w->wake_rd);
    close(w->wake_wr);
    pthread_mutex_destroy(&w->send_lock);
    pthread_mutex_destroy(&w->lock);
    pthread_cond_destroy(&w->work);
    free(w);
    printf("worker: stopped\n");
    return status;
}
