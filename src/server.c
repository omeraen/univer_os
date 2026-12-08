#define _POSIX_C_SOURCE 200809L

// Ulugbek - Server & Scheduler. Each TCP connection owns its worker slots.
#include "dispatch.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <poll.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

enum { MAX_PEERS = 128, FRAME_BYTES = 4096 };

struct peer {
    int fd;
    bool local, eof, close_after_reply;
    dispatch_worker_t *worker;
    char input[FRAME_BYTES], output[FRAME_BYTES];
    size_t used, sent, to_send;
};

static struct peer peers[MAX_PEERS];
static volatile sig_atomic_t stopping, wake_fd = -1;

static void stop_signal(int signo)
{
    (void)signo;
    int saved = errno;
    stopping = 1;
    if (wake_fd >= 0)
        (void)write((int)wake_fd, "s", 1);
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
    if (fd < 0)
        return -1;
    int reuse = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof reuse) < 0 ||
        !nonblocking(fd) || bind(fd, (struct sockaddr *)&address, sizeof address) < 0 ||
        listen(fd, MAX_PEERS) < 0) {
        int saved = errno;
        close(fd);
        errno = saved;
        return -1;
    }
    return fd;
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

/* Split header fields only. The command after the final separator is literal. */
static char *word(char **cursor)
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

static void drop(struct peer *p)
{
    if (p->worker) {
        printf("worker disconnected fd=%d\n", p->fd);
        dispatcher_disconnect(p->worker);
    }
    close(p->fd);
    *p = (struct peer){ .fd = -1 };
}

/* One outstanding frame per socket bounds buffering for slow readers. */
static void reply(struct peer *p, const char *format, ...)
{
    va_list args;
    va_start(args, format);
    int size = vsnprintf(p->output, sizeof p->output, format, args);
    va_end(args);
    if (size < 0 || (size_t)size >= sizeof p->output) {
        drop(p);
        return;
    }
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

static bool valid_outcome(const char *text)
{
    static const char signal_prefix[] = "KILLED SIGNAL ";
    uint64_t value;
    return text && (!strcmp(text, "CANCELLED") || !strcmp(text, "KILLED TIMEOUT") ||
                    (!strncmp(text, "DONE ", 5) && number(text + 5, 255, &value)) ||
                    (!strncmp(text, signal_prefix, sizeof signal_prefix - 1) &&
                     number(text + sizeof signal_prefix - 1, INT_MAX, &value) && value > 0));
}

static void handle_line(dispatcher_t *d, struct peer *p, char *line)
{
    char *rest = line;
    char *verb = word(&rest);
    uint64_t value;
    if (p->worker) {
        if (!strcmp(verb, "OFFER")) {
            result_reply(p, dispatcher_offer(p->worker, rest), "OFFER");
        } else if (!strcmp(verb, "FINISH")) {
            char *id = word(&rest);
            char *ticket = word(&rest);
            if (!id || !number(ticket, UINT64_MAX, &value) || !valid_outcome(rest)) {
                reply(p, "ERR INVALID\n");
                return;
            }
            sched_result_t result = dispatcher_finish(p->worker, id, value);
            if (result == SCHED_OK)
                printf("job finished id=%s worker=%d %s\n", id, p->fd, rest);
            result_reply(p, result, "FINISH");
        } else {
            reply(p, "ERR VERB\n");
        }
        return;
    }

    if (!strcmp(verb, "WORKER") && number(rest, UINT_MAX, &value) && value > 0) {
        sched_result_t result = dispatcher_register(d, (size_t)value, &p->worker);
        if (result == SCHED_OK)
            printf("worker registered fd=%d K=%" PRIu64 "\n", p->fd, value);
        else
            p->close_after_reply = true;
        result_reply(p, result, "WORKER");
        return;
    }

    p->close_after_reply = true;
    if (strcmp(verb, "QUEUE") != 0) {
        reply(p, "ERR VERB\n");
        return;
    }
    /* Local handoff for an ID already issued by the authoritative job table. */
    if (!p->local) {
        reply(p, "ERR LOCAL_HANDOFF\n");
        return;
    }
    char *id = word(&rest);
    char *timeout = word(&rest);
    char *priority = word(&rest);
    uint64_t seconds;
    if (!id || !number(timeout, UINT_MAX, &seconds) || !seconds ||
        !number(priority, SCHED_PRIORITY_MAX, &value)) {
        reply(p, "ERR INVALID\n");
        return;
    }
    sched_result_t result = dispatcher_enqueue(d, id, (unsigned)seconds,
                                                (unsigned)value, rest);
    if (result == SCHED_OK)
        printf("job queued id=%s\n", id);
    result_reply(p, result, "QUEUE");
}

static void process_buffer(dispatcher_t *d, struct peer *p)
{
    if (p->to_send)
        return;
    if (p->close_after_reply) {
        drop(p);
        return;
    }
    char *end = memchr(p->input, '\n', p->used);
    if (end) {
        size_t consumed = (size_t)(end - p->input) + 1;
        *end = '\0';
        handle_line(d, p, p->input);
        if (p->fd >= 0) {
            p->used -= consumed;
            memmove(p->input, p->input + consumed, p->used);
        }
    } else if (p->used == sizeof p->input || (p->eof && p->used)) {
        p->close_after_reply = true;
        reply(p, "ERR FRAME\n");
    } else if (p->eof) {
        drop(p);
    }
}

static bool assign_one(struct peer *p)
{
    if (!p->worker || p->to_send || p->eof)
        return false;
    dispatch_assignment_t assignment;
    sched_result_t result = dispatcher_next(p->worker, &assignment);
    if (result == SCHED_NO_WORK)
        return false;
    if (result != SCHED_OK) {
        drop(p);
        return false;
    }
    const sched_selection_t *s = &assignment.selection;
    printf("job assigned id=%s worker=%d ticket=%" PRIu64 " base=%u effective=%u\n",
           s->job_id, p->fd, s->ticket, s->base_priority, s->effective_priority);
    reply(p, "JOB %s %" PRIu64 " %u %u %s\n", s->job_id, s->ticket,
          assignment.timeout_s, s->base_priority, assignment.command);
    return p->fd >= 0;
}

static void receive_bytes(struct peer *p)
{
    size_t left = sizeof p->input - p->used;
    if (!left || p->eof || p->close_after_reply)
        return;
    ssize_t n = recv(p->fd, p->input + p->used, left, 0);
    if (n > 0) {
        if (memchr(p->input + p->used, '\0', (size_t)n))
            drop(p);
        else
            p->used += (size_t)n;
    } else if (n == 0) {
        p->eof = true;
    } else if (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK) {
        drop(p);
    }
}

static void flush_bytes(struct peer *p)
{
    if (!p->to_send)
        return;
    ssize_t n = send(p->fd, p->output + p->sent, p->to_send - p->sent, MSG_NOSIGNAL);
    if (n > 0) {
        p->sent += (size_t)n;
        if (p->sent == p->to_send)
            p->sent = p->to_send = 0;
    } else if (n == 0 || (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK)) {
        drop(p);
    }
}

static void accept_peer(int listener)
{
    struct sockaddr_in address;
    socklen_t size = sizeof address;
    int fd = accept(listener, (struct sockaddr *)&address, &size);
    if (fd < 0)
        return;
    if (nonblocking(fd)) {
        for (size_t i = 0; i < MAX_PEERS; ++i) {
            if (peers[i].fd < 0) {
                peers[i] = (struct peer){
                    .fd = fd,
                    .local = (ntohl(address.sin_addr.s_addr) >> 24) == 127
                };
                printf("client connected fd=%d\n", fd);
                return;
            }
        }
    }
    close(fd);
}

static int serve(dispatcher_t *d, int listener, int wake_read)
{
    struct pollfd fds[2 + MAX_PEERS];
    size_t start = 0;
    while (!stopping) {
        for (size_t i = 0; i < MAX_PEERS; ++i)
            if (peers[i].fd >= 0)
                process_buffer(d, &peers[i]);
        size_t first = start;
        for (size_t n = 0; n < MAX_PEERS; ++n) {
            size_t i = (first + n) % MAX_PEERS;
            if (assign_one(&peers[i]))
                start = (i + 1) % MAX_PEERS;
        }

        fds[0] = (struct pollfd){ .fd = listener, .events = POLLIN };
        fds[1] = (struct pollfd){ .fd = wake_read, .events = POLLIN };
        for (size_t i = 0; i < MAX_PEERS; ++i) {
            struct peer *p = &peers[i];
            short events = 0;
            if (!p->eof && !p->close_after_reply && p->used < sizeof p->input)
                events |= POLLIN;
            if (p->to_send)
                events |= POLLOUT;
            fds[2+i] = (struct pollfd){ .fd = p->fd, .events = events };
        }
        if (poll(fds, 2 + MAX_PEERS, -1) < 0) {
            if (errno == EINTR)
                continue;
            perror("poll");
            return 1;
        }
        if (stopping)
            break;
        for (size_t i = 0; i < MAX_PEERS; ++i) {
            struct peer *p = &peers[i];
            short events = fds[2+i].revents;
            if (events & (POLLERR | POLLNVAL)) {
                drop(p);
                continue;
            }
            if (events & (POLLIN | POLLHUP))
                receive_bytes(p);
            if (p->fd >= 0 && (events & (POLLOUT | POLLHUP)))
                flush_bytes(p);
        }
        if (fds[0].revents & POLLIN)
            accept_peer(listener);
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
    int wake[2];
    if (pipe(wake) < 0 || !nonblocking(wake[1])) {
        perror("shutdown pipe");
        return 1;
    }
    wake_fd = wake[1];
    struct sigaction action = { .sa_handler = stop_signal };
    sigemptyset(&action.sa_mask);
    if (sigaction(SIGTERM, &action, NULL) < 0 || sigaction(SIGINT, &action, NULL) < 0) {
        perror("sigaction");
        return 1;
    }
    int listener = open_listener((uint16_t)port);
    struct sockaddr_in address;
    socklen_t length = sizeof address;
    if (listener < 0 ||
        getsockname(listener, (struct sockaddr *)&address, &length) < 0) {
        perror("listener");
        return 1;
    }
    dispatcher_t *d = dispatcher_create();
    if (!d) {
        perror("dispatcher_create");
        return 1;
    }
    for (size_t i = 0; i < MAX_PEERS; ++i)
        peers[i].fd = -1;
    setvbuf(stdout, NULL, _IOLBF, 0);
    printf("server: listening on port %u\n", (unsigned)ntohs(address.sin_port));
    int status = serve(d, listener, wake[0]);
    close(listener);
    for (size_t i = 0; i < MAX_PEERS; ++i)
        if (peers[i].fd >= 0)
            drop(&peers[i]);
    dispatcher_destroy(d);
    wake_fd = -1;
    close(wake[0]);
    close(wake[1]);
    puts("server: stopped");
    return status;
}
