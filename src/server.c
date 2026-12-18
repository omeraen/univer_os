#define _POSIX_C_SOURCE 200809L
#define _GNU_SOURCE

#include "dispatch.h"
#include "journal.h"
#include "jobs.h"
#include "recovery.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <poll.h>
#include <signal.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/sendfile.h>
#include <sys/stat.h>
#include <sys/socket.h>
#include <unistd.h>

enum { IO_CHUNK = 4096 };

struct peer {
    int fd;
    bool local, eof, close_after_reply;
    dispatch_worker_t *worker;
    char *input, *output;
    size_t input_capacity, used, sent, to_send;
    uint64_t payload_remaining, payload_ticket;
    int payload_fd;
    char payload_id[64], payload_tmp[128];
    bool payload_failed;
    int fetch_fd;
    uint64_t fetch_remaining;
    bool cancel_pending;
    char cancel_id[64];
    uint64_t cancel_ticket;
};

static struct peer *peers;
static struct pollfd *fds;
static size_t peer_count;
static volatile sig_atomic_t stopping, wake_fd = -1;
static int output_dir_fd = -1, journal_fd = -1;
static char journal_path[PATH_MAX] = "jobs.log";
static uint64_t next_job_id = 1;

static void stop_signal(int signo)
{
    (void)signo;
    int saved = errno;
    stopping = 1;
    if (wake_fd >= 0) (void)write((int)wake_fd, "s", 1);
    errno = saved;
}

static bool nonblocking(int fd)
{
    int flags = fcntl(fd, F_GETFL);
    return flags >= 0 && fcntl(fd, F_SETFL, flags | O_NONBLOCK) != -1;
}

static int open_listener(uint16_t port)
{
    struct sockaddr_in address = { .sin_family = AF_INET, .sin_port = htons(port) };
    const char *bind_address = getenv("UNIVER_OS_BIND_ADDR");
    if (bind_address && inet_pton(AF_INET, bind_address, &address.sin_addr) != 1) {
        errno = EINVAL;
        return -1;
    }
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    int reuse = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof reuse) < 0 ||
        !nonblocking(fd) || bind(fd, (struct sockaddr *)&address, sizeof address) < 0 ||
        listen(fd, SOMAXCONN) < 0) {
        int saved = errno;
        close(fd);
        errno = saved;
        return -1;
    }
    return fd;
}

static bool number(const char *text, uint64_t limit, uint64_t *out)
{
    if (!text || !*text) return false;
    uint64_t value = 0;
    for (const char *p = text; *p; ++p) {
        if (*p < '0' || *p > '9') return false;
        unsigned digit = (unsigned)(*p - '0');
        if (value > limit / 10 || (value == limit / 10 && digit > limit % 10)) return false;
        value = value * 10 + digit;
    }
    *out = value;
    return true;
}

static char *word(char **cursor)
{
    char *start = *cursor;
    if (!start) return NULL;
    char *space = strchr(start, ' ');
    if (space) *space++ = '\0';
    *cursor = space;
    return start;
}

static bool valid_outcome(const char *text)
{
    static const char signal_prefix[] = "KILLED SIGNAL ";
    uint64_t value;
    return text && (!strcmp(text, "CANCELLED") || !strcmp(text, "KILLED TIMEOUT") ||
        (!strncmp(text, "DONE ", 5) && number(text + 5, 255, &value)) ||
        (!strncmp(text, signal_prefix, sizeof signal_prefix - 1) &&
         number(text + sizeof signal_prefix - 1, INT_MAX, &value) && value > 0));
}

static bool valid_id(const char *id)
{
    if (!id || !*id || strlen(id) >= 64) return false;
    for (const unsigned char *p = (const unsigned char *)id; *p; ++p)
        if (!( (*p >= 'a' && *p <= 'z') || (*p >= 'A' && *p <= 'Z') ||
               (*p >= '0' && *p <= '9') || *p == '-' || *p == '_' )) return false;
    return true;
}


static void close_payload(struct peer *p, bool unlink_tmp)
{
    if (p->payload_fd >= 0) close(p->payload_fd);
    p->payload_fd = -1;
    if (unlink_tmp && p->payload_tmp[0] && output_dir_fd >= 0)
        (void)unlinkat(output_dir_fd, p->payload_tmp, 0);
    p->payload_tmp[0] = '\0';
    p->payload_remaining = 0;
    p->payload_failed = false;
}

static void drop(struct peer *p)
{
    if (p->fd < 0) return;
    if (p->worker) {
        printf("worker disconnected fd=%d\n", p->fd);
        dispatcher_disconnect(p->worker);
    }
    close_payload(p, true);
    if (p->fetch_fd >= 0) close(p->fetch_fd);
    close(p->fd);
    free(p->input);
    free(p->output);
    *p = (struct peer){ .fd = -1, .payload_fd = -1, .fetch_fd = -1 };
}

static void reply(struct peer *p, const char *format, ...)
{
    if (p->to_send) { drop(p); return; }
    char *message;
    va_list args;
    va_start(args, format);
    int size = vasprintf(&message, format, args);
    va_end(args);
    if (size < 0) { drop(p); return; }
    p->output = message;
    p->to_send = (size_t)size;
    p->sent = 0;
}

static void result_reply(struct peer *p, sched_result_t result, const char *success)
{
    switch (result) {
    case SCHED_OK:        reply(p, "OK %s\n", success); break;
    case SCHED_BUSY:      reply(p, "ERR FULL\n"); break;
    case SCHED_DUPLICATE: reply(p, "ERR DUPLICATE\n"); break;
    case SCHED_NOT_FOUND: reply(p, "ERR STALE\n"); break;
    case SCHED_INVALID:   reply(p, "ERR INVALID\n"); break;
    default:              reply(p, "ERR INTERNAL\n"); break;
    }
}

static int store_empty_output(const char *id)
{
    if (!valid_id(id) || output_dir_fd < 0) { errno = EINVAL; return -1; }
    char tmp[128], final[80];
    snprintf(tmp, sizeof tmp, ".%s-empty-%ld.tmp", id, (long)getpid());
    snprintf(final, sizeof final, "%s.out", id);
    int fd = openat(output_dir_fd, tmp, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0600);
    if (fd < 0 && errno == EEXIST) {
        (void)unlinkat(output_dir_fd, tmp, 0);
        fd = openat(output_dir_fd, tmp, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0600);
    }
    if (fd < 0) return -1;
    int rc = fsync(fd);
    int saved = errno;
    if (close(fd) < 0 && rc == 0) { rc = -1; saved = errno; }
    if (rc == 0 && renameat(output_dir_fd, tmp, output_dir_fd, final) < 0) {
        rc = -1;
        saved = errno;
    }
    if (rc == 0 && fsync(output_dir_fd) < 0) {
        rc = -1;
        saved = errno;
        (void)unlinkat(output_dir_fd, final, 0);
        (void)fsync(output_dir_fd);
    }
    if (rc < 0) (void)unlinkat(output_dir_fd, tmp, 0);
    errno = saved;
    return rc;
}

static int finish_payload(struct peer *p, dispatch_worker_t *worker)
{
    if (p->payload_failed || p->payload_fd < 0) {
        close_payload(p, true);
        errno = EIO;
        return -1;
    }
    if (fsync(p->payload_fd) < 0) { close_payload(p, true); return -1; }
    if (close(p->payload_fd) < 0) { p->payload_fd = -1; close_payload(p, true); return -1; }
    p->payload_fd = -1;
    char final[80];
    snprintf(final, sizeof final, "%s.out", p->payload_id);
    if (renameat(output_dir_fd, p->payload_tmp, output_dir_fd, final) < 0) {
        close_payload(p, true);
        return -1;
    }
    if (fsync(output_dir_fd) < 0) {
        int saved = errno;
        (void)unlinkat(output_dir_fd, final, 0);
        (void)fsync(output_dir_fd);
        close_payload(p, true);
        errno = saved;
        return -1;
    }
    p->payload_tmp[0] = '\0';
    if (dispatcher_mark_output_saved(worker, p->payload_id, p->payload_ticket) != SCHED_OK) {
        close_payload(p, true);
        errno = ESTALE;
        return -1;
    }
    p->payload_remaining = 0;
    return 0;
}

static bool begin_payload(struct peer *p, char *rest)
{
    char *id = word(&rest), *ticket_text = word(&rest), *length_text = word(&rest);
    uint64_t ticket, length;
    if (!p->worker || !valid_id(id) || !number(ticket_text, UINT64_MAX, &ticket) || !ticket ||
        !number(length_text, UINT64_MAX, &length) || rest != NULL ||
        !dispatcher_owns(p->worker, id, ticket)) {
        p->close_after_reply = true;
        reply(p, "ERR OUTPUT\n");
        return false;
    }
    char tmp[128];
    snprintf(tmp, sizeof tmp, ".%s-%" PRIu64 ".tmp", id, ticket);
    int fd = openat(output_dir_fd, tmp, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0600);
    if (fd < 0) {
        p->close_after_reply = true;
        reply(p, "ERR OUTPUT\n");
        return false;
    }
    p->payload_fd = fd;
    p->payload_remaining = length;
    p->payload_ticket = ticket;
    p->payload_failed = false;
    strcpy(p->payload_id, id);
    strcpy(p->payload_tmp, tmp);
    if (length == 0) {
        if (finish_payload(p, p->worker) < 0) {
            p->close_after_reply = true;
            reply(p, "ERR OUTPUT\n");
        } else reply(p, "OK OUTPUT\n");
    }
    return true;
}

static void handle_finish(dispatcher_t *d, dispatch_worker_t *w,
                          struct peer *p, char *rest)
{
    char *id = word(&rest), *ticket_text = word(&rest);
    uint64_t ticket;
    if (!valid_id(id) || !number(ticket_text, UINT64_MAX, &ticket) || !ticket || !valid_outcome(rest)) {
        reply(p, "ERR INVALID\n");
        return;
    }
    /* A worker that sends no OUTPUT is a legacy/zero-output peer. Commit an
     * empty file when none exists, before making the attempt terminal. */
    dispatch_job_info_t info;
    if (!dispatcher_owns(w, id, ticket) || dispatcher_get(d, id, &info) != SCHED_OK) {
        reply(p, "ERR STALE\n");
        return;
    }
    char output_name[80];
    snprintf(output_name, sizeof output_name, "%s.out", id);
    if (!info.output_saved) {
        /* Legacy peers may report FINISH without an OUTPUT frame. In that
         * case replace any data from a previous, requeued attempt with an
         * explicit empty result rather than accidentally reusing stale bytes. */
        if (store_empty_output(id) < 0) { reply(p, "ERR OUTPUT\n"); return; }
        if (dispatcher_mark_output_saved(w, id, ticket) != SCHED_OK) {
            reply(p, "ERR STALE\n");
            return;
        }
    }
    int saved_fd = openat(output_dir_fd, output_name, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    struct stat saved_stat;
    if (saved_fd < 0 || fstat(saved_fd, &saved_stat) < 0 || !S_ISREG(saved_stat.st_mode)) {
        if (saved_fd >= 0) close(saved_fd);
        reply(p, "ERR OUTPUT\n");
        return;
    }
    close(saved_fd);
    /* The journal is made durable before the attempt becomes terminal. */
    if (jobs_journal_finish(journal_fd, id, rest) < 0) {
        reply(p, "ERR JOURNAL\n");
        return;
    }
    sched_result_t result = dispatcher_finish(w, id, ticket, rest);
    if (result == SCHED_OK)
        printf("job finished id=%s worker=%d %s\n", id, p->fd, rest);
    result_reply(p, result, "FINISH");
}

static void handle_line(dispatcher_t *d, struct peer *p, char *line)
{
    char *rest = line;
    char *verb = word(&rest);
    uint64_t value;
    if (!verb) { reply(p, "ERR VERB\n"); return; }

    if (p->worker) {
        if (!strcmp(verb, "OUTPUT")) {
            (void)begin_payload(p, rest);
        } else if (!strcmp(verb, "FINISH")) {
            handle_finish(d, p->worker, p, rest);
        } else if (!strcmp(verb, "REQUEUE")) {
            char *id = word(&rest), *ticket_text = word(&rest);
            uint64_t ticket;
            if (!valid_id(id) || !number(ticket_text, UINT64_MAX, &ticket) || !ticket || rest) {
                reply(p, "ERR INVALID\n");
                return;
            }
            result_reply(p, dispatcher_requeue(p->worker, id, ticket), "REQUEUE");
        } else {
            reply(p, "ERR VERB\n");
        }
        return;
    }

    if (!strcmp(verb, "WORKER")) {
        if (!number(rest, 256, &value) || value == 0) {
            p->close_after_reply = true;
            reply(p, "ERR INVALID\n");
            return;
        }
        sched_result_t result = dispatcher_register(d, (size_t)value, &p->worker);
        if (result == SCHED_OK) printf("worker registered fd=%d K=%" PRIu64 "\n", p->fd, value);
        else p->close_after_reply = true;
        result_reply(p, result, "WORKER");
        return;
    }

    p->close_after_reply = true;
    if (!strcmp(verb, "QUEUE") || !strcmp(verb, "SUBMIT")) {
        bool submit = !strcmp(verb, "SUBMIT");
        if (!submit && !p->local) { reply(p, "ERR LOCAL_HANDOFF\n"); return; }
        char id_buf[64];
        char *id = submit ? id_buf : word(&rest);
        char *timeout = word(&rest), *priority = word(&rest);
        uint64_t seconds;
        if ((!submit && !valid_id(id)) || !number(timeout, UINT_MAX, &seconds) || !seconds ||
            !number(priority, SCHED_PRIORITY_MAX, &value) || !rest || !*rest) {
            reply(p, "ERR INVALID\n");
            return;
        }
        dispatch_job_info_t existing;
        if (submit) {
            /* Local QUEUE tests can reserve an ID outside the normal sequence. */
            do {
                if (next_job_id == 0) { reply(p, "ERR ID_EXHAUSTED\n"); return; }
                snprintf(id_buf, sizeof id_buf, JOB_ID_PREFIX "%" PRIu64, next_job_id++);
            } while (dispatcher_get(d, id, &existing) == SCHED_OK);
        } else if (dispatcher_get(d, id, &existing) == SCHED_OK) {
            reply(p, "ERR DUPLICATE\n");
            return;
        }
        if (jobs_journal_submit(journal_fd, id, (unsigned)seconds, (unsigned)value, rest) < 0) {
            reply(p, "ERR JOURNAL\n");
            return;
        }
        sched_result_t result = dispatcher_enqueue(d, id, (unsigned)seconds,
                                                   (unsigned)value, rest);
        if (result != SCHED_OK) {
            (void)jobs_journal_drop(journal_fd, id);
            result_reply(p, result, submit ? "SUBMIT" : "QUEUE");
            return;
        }
        printf("job queued id=%s\n", id);
        if (submit) reply(p, "OK SUBMIT %s\n", id);
        else reply(p, "OK QUEUE\n");
        return;
    }

    if (!strcmp(verb, "STATUS")) {
        if (!valid_id(rest)) { reply(p, "ERR INVALID\n"); return; }
        dispatch_job_info_t info;
        sched_result_t r = dispatcher_get(d, rest, &info);
        if (r != SCHED_OK) { reply(p, "ERR NOT FOUND\n"); return; }
        if (info.state == DISPATCH_QUEUED) reply(p, "STATUS QUEUED\n");
        else if (info.state == DISPATCH_RUNNING) reply(p, "STATUS RUNNING\n");
        else reply(p, "STATUS FINISHED %s\n", info.outcome);
        return;
    }

    if (!strcmp(verb, "CANCEL")) {
        if (!valid_id(rest)) { reply(p, "ERR INVALID\n"); return; }
        dispatch_job_info_t before;
        if (dispatcher_get(d, rest, &before) != SCHED_OK) { reply(p, "ERR NOT FOUND\n"); return; }
        if (before.state == DISPATCH_QUEUED) {
            if (store_empty_output(rest) < 0) { reply(p, "ERR OUTPUT\n"); return; }
            if (jobs_journal_finish(journal_fd, rest, "CANCELLED") < 0) { reply(p, "ERR JOURNAL\n"); return; }
        }
        dispatch_job_info_t info;
        sched_result_t r = dispatcher_cancel(d, rest, &info);
        if (r == SCHED_NOT_FOUND) { reply(p, "ERR NOT FOUND\n"); return; }
        if (r == SCHED_OK && info.state == DISPATCH_FINISHED) {
            printf("job cancelled id=%s (queued)\n", rest);
            reply(p, "OK CANCELLED\n");
            return;
        }
        if (info.state == DISPATCH_RUNNING && info.owner) {
            for (size_t i = 0; i < peer_count; ++i) {
                if (peers[i].fd >= 0 && peers[i].worker == info.owner) {
                    peers[i].cancel_pending = true;
                    snprintf(peers[i].cancel_id, sizeof peers[i].cancel_id, "%s", rest);
                    peers[i].cancel_ticket = info.ticket;
                    reply(p, "OK CANCEL REQUESTED\n");
                    return;
                }
            }
            reply(p, "ERR WORKER LOST\n");
            return;
        }
        if (r == SCHED_BUSY && info.state == DISPATCH_RUNNING && info.cancel_requested) {
            reply(p, "OK CANCEL REQUESTED\n");
            return;
        }
        reply(p, "ERR FINISHED\n");
        return;
    }

    if (!strcmp(verb, "FETCH")) {
        if (!valid_id(rest)) { reply(p, "ERR INVALID\n"); return; }
        dispatch_job_info_t info;
        if (dispatcher_get(d, rest, &info) != SCHED_OK) { reply(p, "ERR NOT FOUND\n"); return; }
        if (info.state != DISPATCH_FINISHED) { reply(p, "ERR NOT READY\n"); return; }
        char path[80];
        snprintf(path, sizeof path, "%s.out", rest);
        int fd = openat(output_dir_fd, path, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
        if (fd < 0) { reply(p, "ERR NO OUTPUT\n"); return; }
        struct stat st;
        if (fstat(fd, &st) < 0 || !S_ISREG(st.st_mode) || st.st_size < 0) {
            close(fd); reply(p, "ERR OUTPUT\n"); return;
        }
        p->fetch_fd = fd;
        p->fetch_remaining = (uint64_t)st.st_size;
        reply(p, "OUTPUT %" PRIu64 "\n", p->fetch_remaining);
        return;
    }

    reply(p, "ERR VERB\n");
}

static void process_buffer(dispatcher_t *d, struct peer *p)
{
    if (p->to_send || p->fetch_fd >= 0) return;
    if (p->close_after_reply) { drop(p); return; }
    if (p->eof && p->payload_remaining) { drop(p); return; }
    while (p->used) {
        if (p->payload_remaining) {
            size_t take = p->used;
            if ((uint64_t)take > p->payload_remaining) take = (size_t)p->payload_remaining;
            size_t written = 0;
            while (written < take) {
                ssize_t n = write(p->payload_fd, p->input + written, take - written);
                if (n > 0) written += (size_t)n;
                else if (n < 0 && errno == EINTR) continue;
                else { p->payload_failed = true; break; }
            }
            p->used -= take;
            memmove(p->input, p->input + take, p->used);
            p->payload_remaining -= take;
            if (p->payload_failed) {
                close_payload(p, true);
                p->close_after_reply = true;
                reply(p, "ERR OUTPUT\n");
                return;
            }
            if (p->payload_remaining == 0) {
                if (finish_payload(p, p->worker) < 0) {
                    p->close_after_reply = true;
                    reply(p, "ERR OUTPUT\n");
                } else reply(p, "OK OUTPUT\n");
                return;
            }
            continue;
        }
        char *end = memchr(p->input, '\n', p->used);
        if (!end) break;
        size_t consumed = (size_t)(end - p->input) + 1;
        if (memchr(p->input, '\0', consumed - 1)) { drop(p); return; }
        *end = '\0';
        handle_line(d, p, p->input);
        if (p->fd < 0) return;
        p->used -= consumed;
        memmove(p->input, p->input + consumed, p->used);
        if (p->to_send) return;
    }
    /* Only submissions can carry an arbitrarily long command. */
    bool bad_header = p->used >= IO_CHUNK &&
        (p->worker || (memcmp(p->input, "SUBMIT ", 7) && memcmp(p->input, "QUEUE ", 6)));
    if (bad_header || (p->eof && p->used)) {
        p->close_after_reply = true;
        reply(p, "ERR FRAME\n");
    } else if (p->eof && !p->used && p->payload_remaining == 0) {
        drop(p);
    }
}

static bool assign_one(struct peer *p)
{
    if (!p->worker || p->to_send || p->eof) return false;
    dispatch_assignment_t assignment;
    sched_result_t result = dispatcher_next(p->worker, &assignment);
    if (result == SCHED_NO_WORK) return false;
    if (result != SCHED_OK) { drop(p); return false; }
    const sched_selection_t *s = &assignment.selection;
    printf("job assigned id=%s worker=%d ticket=%" PRIu64 " base=%u effective=%u\n",
           s->job_id, p->fd, s->ticket, s->base_priority, s->effective_priority);
    reply(p, "JOB %s %" PRIu64 " %u %u %s\n", s->job_id, s->ticket,
          assignment.timeout_s, s->base_priority, assignment.command);
    return p->fd >= 0;
}

static void receive_bytes(struct peer *p)
{
    if (p->eof || p->close_after_reply) return;
    if (p->used == p->input_capacity) {
        if (p->to_send) return;
        if (p->input_capacity > SIZE_MAX / 2) { drop(p); return; }
        size_t capacity = p->input_capacity ? 2 * p->input_capacity : IO_CHUNK;
        char *input = realloc(p->input, capacity);
        if (!input) { drop(p); return; }
        p->input = input;
        p->input_capacity = capacity;
    }
    ssize_t n = recv(p->fd, p->input + p->used, p->input_capacity - p->used, 0);
    if (n > 0) p->used += (size_t)n;
    else if (n == 0) p->eof = true;
    else if (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK) drop(p);
}

static void flush_bytes(struct peer *p)
{
    if (p->to_send) {
        ssize_t n = send(p->fd, p->output + p->sent, p->to_send - p->sent, MSG_NOSIGNAL);
        if (n > 0) {
            p->sent += (size_t)n;
            if (p->sent == p->to_send) {
                free(p->output);
                p->output = NULL;
                p->sent = p->to_send = 0;
            }
        } else if (n == 0 || (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK)) {
            drop(p);
            return;
        }
    }
    if (!p->to_send && p->fetch_fd >= 0) {
        /* The socket is nonblocking. Resume a partial transfer on POLLOUT. */
        if (p->fetch_remaining) {
            size_t want = p->fetch_remaining < 65536 ? (size_t)p->fetch_remaining : 65536;
            ssize_t n = sendfile(p->fd, p->fetch_fd, NULL, want);
            if (n > 0) p->fetch_remaining -= (uint64_t)n;
            else if (n < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)) return;
            else { drop(p); return; }
        }
        if (!p->fetch_remaining) drop(p);
    }
}

static void send_pending_cancel(struct peer *p)
{
    if (!p->worker || !p->cancel_pending || p->to_send) return;
    p->cancel_pending = false;
    reply(p, "CANCEL %s %" PRIu64 "\n", p->cancel_id, p->cancel_ticket);
}

static void accept_peer(int listener)
{
    struct sockaddr_in address;
    socklen_t size = sizeof address;
    int fd = accept(listener, (struct sockaddr *)&address, &size);
    if (fd < 0) return;
    if (!nonblocking(fd)) { close(fd); return; }

    /* Reuse empty slots. Only grow after processing the current poll events. */
    size_t i = 0;
    while (i < peer_count && peers[i].fd >= 0) ++i;
    if (i == peer_count) {
        struct pollfd *more_fds = reallocarray(fds, peer_count + 3, sizeof *fds);
        if (!more_fds) { close(fd); return; }
        fds = more_fds;
        struct peer *more_peers = reallocarray(peers, peer_count + 1, sizeof *peers);
        if (!more_peers) { close(fd); return; }
        peers = more_peers;
        ++peer_count;
    }
    peers[i] = (struct peer){
        .fd = fd, .payload_fd = -1, .fetch_fd = -1,
        .local = (ntohl(address.sin_addr.s_addr) >> 24) == 127
    };
    printf("client connected fd=%d\n", fd);
}

static int serve(dispatcher_t *d, int listener, int wake_read)
{
    fds = calloc(2, sizeof *fds);
    if (!fds) { perror("poll descriptors"); return 1; }
    size_t start = 0;
    while (!stopping) {
        for (size_t i = 0; i < peer_count; ++i)
            if (peers[i].fd >= 0) { process_buffer(d, &peers[i]); send_pending_cancel(&peers[i]); }
        size_t first = start;
        for (size_t n = 0; n < peer_count; ++n) {
            size_t i = (first + n) % peer_count;
            if (assign_one(&peers[i])) start = (i + 1) % peer_count;
        }
        fds[0] = (struct pollfd){ .fd = listener, .events = POLLIN };
        fds[1] = (struct pollfd){ .fd = wake_read, .events = POLLIN };
        for (size_t i = 0; i < peer_count; ++i) {
            struct peer *p = &peers[i];
            short events = 0;
            if (!p->eof && !p->close_after_reply && (!p->to_send || p->used < p->input_capacity))
                events |= POLLIN;
            if (p->to_send || p->fetch_fd >= 0) events |= POLLOUT;
            fds[2 + i] = (struct pollfd){ .fd = p->fd, .events = events };
        }
        if (poll(fds, 2 + peer_count, -1) < 0) {
            if (errno == EINTR) continue;
            perror("poll"); return 1;
        }
        if (stopping) break;
        for (size_t i = 0; i < peer_count; ++i) {
            struct peer *p = &peers[i];
            short events = fds[2 + i].revents;
            if (p->fd < 0) continue;
            if (events & (POLLERR | POLLNVAL)) { drop(p); continue; }
            if (events & (POLLIN | POLLHUP)) receive_bytes(p);
            if (p->fd >= 0 && (events & (POLLOUT | POLLHUP))) flush_bytes(p);
            if (p->fd >= 0) process_buffer(d, p);
        }
        if (fds[0].revents & POLLIN) accept_peer(listener);
    }
    return 0;
}

int main(int argc, char **argv)
{
    uint64_t port;
    if (argc != 2 || !number(argv[1], UINT16_MAX, &port)) {
        fprintf(stderr, "usage: %s <port>\n", argv[0]);
        return 1;
    }
    const char *jenv = getenv("UNIVER_OS_JOURNAL");
    if (jenv && *jenv) snprintf(journal_path, sizeof journal_path, "%s", jenv);
    const char *oenv = getenv("UNIVER_OS_OUTPUT_DIR");
    const char *outpath = oenv && *oenv ? oenv : "out";
    if (mkdir(outpath, 0700) < 0 && errno != EEXIST) { perror("mkdir out"); return 1; }
    output_dir_fd = open(outpath, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (output_dir_fd < 0) { perror("open output directory"); return 1; }
    journal_fd = journal_open(journal_path);
    if (journal_fd < 0) { perror("journal_open"); return 1; }

    int wake[2];
    if (pipe(wake) < 0 || !nonblocking(wake[1])) { perror("shutdown pipe"); return 1; }
    wake_fd = wake[1];
    /* sendfile() has no MSG_NOSIGNAL flag. A closed client only ends its fetch. */
    if (signal(SIGPIPE, SIG_IGN) == SIG_ERR) { perror("SIGPIPE"); return 1; }
    struct sigaction action = { .sa_handler = stop_signal };
    sigemptyset(&action.sa_mask);
    if (sigaction(SIGTERM, &action, NULL) < 0 || sigaction(SIGINT, &action, NULL) < 0) {
        perror("sigaction"); return 1;
    }
    int listener = open_listener((uint16_t)port);
    struct sockaddr_in address;
    socklen_t length = sizeof address;
    if (listener < 0 || getsockname(listener, (struct sockaddr *)&address, &length) < 0) {
        perror("listener"); return 1;
    }
    dispatcher_t *d = dispatcher_create();
    if (!d) { perror("dispatcher_create"); return 1; }
    if (recovery_replay(journal_path, d, output_dir_fd, &next_job_id) < 0) {
        fprintf(stderr, "server: journal recovery incomplete\n");
        dispatcher_destroy(d);
        return 1;
    }
    setvbuf(stdout, NULL, _IOLBF, 0);
    printf("server: listening on port %u\n", (unsigned)ntohs(address.sin_port));
    int status = serve(d, listener, wake[0]);
    close(listener);
    for (size_t i = 0; i < peer_count; ++i) if (peers[i].fd >= 0) drop(&peers[i]);
    free(peers);
    free(fds);
    dispatcher_destroy(d);
    wake_fd = -1;
    close(wake[0]); close(wake[1]);
    close(journal_fd); close(output_dir_fd);
    puts("server: stopped");
    return status;
}
