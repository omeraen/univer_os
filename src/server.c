// Persons 2 and 4: Accept connections and integrate scheduling with job management.

#include "jobs.h"
#include "protocol.h"
#include "scheduler.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <poll.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define CONNECTION_LIMIT 128
#define OUTPUT_QUEUE_LIMIT (2U * 1024U * 1024U)
#define CLIENT_IDLE_MS 30000LL

typedef struct {
    int fd;
    int is_worker;
    int slots;
    int occupied;
    int close_after_write;
    char *input;
    size_t input_length;
    size_t input_capacity;
    unsigned char *output;
    size_t output_length;
    size_t output_position;
    long long last_activity;
} connection_t;

static connection_t connections[CONNECTION_LIMIT];
static job_table_t jobs;
static volatile sig_atomic_t stopping;

static void handle_shutdown(int signal_number)
{
    (void)signal_number;
    stopping = 1;
}

static void disconnect_peer(int index)
{
    connection_t *connection = &connections[index];
    if (connection->fd < 0)
        return;
    if (connection->is_worker) {
        jobs_worker_lost(&jobs, index);
        printf("server: worker disconnected slot=%d\n", index);
    }
    close(connection->fd);
    free(connection->input);
    free(connection->output);
    memset(connection, 0, sizeof(*connection));
    connection->fd = -1;
}

static int append_output(connection_t *connection, const void *bytes, size_t length)
{
    size_t remaining = connection->output_length - connection->output_position;
    if (length > OUTPUT_QUEUE_LIMIT || remaining > OUTPUT_QUEUE_LIMIT - length)
        return -1;
    if (remaining && connection->output_position)
        memmove(connection->output, connection->output + connection->output_position, remaining);
    connection->output_length = remaining;
    connection->output_position = 0;
    if (!length)
        return 0;
    unsigned char *buffer = realloc(connection->output, remaining + length);
    if (!buffer)
        return -1;
    connection->output = buffer;
    memcpy(buffer + remaining, bytes, length);
    connection->output_length += length;
    return 0;
}

static int reply(connection_t *connection, const char *format, ...)
{
    va_list arguments, copy;
    va_start(arguments, format);
    va_copy(copy, arguments);
    int length = vsnprintf(NULL, 0, format, copy);
    va_end(copy);
    if (length < 0) {
        va_end(arguments);
        return -1;
    }
    char *line = malloc((size_t)length + 1);
    if (!line) {
        va_end(arguments);
        return -1;
    }
    vsnprintf(line, (size_t)length + 1, format, arguments);
    va_end(arguments);
    int result = append_output(connection, line, (size_t)length);
    free(line);
    return result;
}

static int client_error(connection_t *connection, const char *message)
{
    connection->close_after_write = 1;
    return reply(connection, "ERROR\t%s\n", message);
}

static int split_fields(char *line, char **fields, size_t capacity)
{
    size_t count = 0;
    char *position = line;
    for (;;) {
        if (count == capacity || !*position)
            return -1;
        fields[count++] = position;
        char *tab = strchr(position, '\t');
        if (!tab)
            return (int)count;
        *tab = '\0';
        position = tab + 1;
    }
}

static int state_reply(connection_t *connection, const job_t *job)
{
    switch (job->state) {
    case JOB_QUEUED:
        return reply(connection, "STATE\t%s\tQUEUED\n", job->id);
    case JOB_RUNNING:
        return reply(connection, "STATE\t%s\tRUNNING\n", job->id);
    case JOB_DONE:
        return reply(connection, "STATE\t%s\tDONE\t%d\n", job->id, job->code);
    case JOB_TIMEOUT:
        return reply(connection, "STATE\t%s\tKILLED\tTIMEOUT\n", job->id);
    case JOB_SIGNAL:
        return reply(connection, "STATE\t%s\tKILLED\tSIGNAL\t%d\n", job->id, job->code);
    case JOB_CANCELLED:
        return reply(connection, "STATE\t%s\tCANCELLED\n", job->id);
    }
    return -1;
}

static int worker_report(int index, char **fields, int count)
{
    connection_t *connection = &connections[index];
    int code;
    if (count != 5 || !parse_int_range(fields[3], 0, 255, &code) ||
        strlen(fields[4]) > 2U * JOB_OUTPUT_LIMIT)
        return -1;
    job_t *job = jobs_find(&jobs, fields[1]);
    if (!job || job->worker != index || connection->occupied < 1)
        return -1;
    job_state_t state;
    if (!strcmp(fields[2], "DONE"))
        state = JOB_DONE;
    else if (!strcmp(fields[2], "TIMEOUT") && code == 0)
        state = JOB_TIMEOUT;
    else if (!strcmp(fields[2], "CANCELLED") && code == 0)
        state = JOB_CANCELLED;
    else if (!strcmp(fields[2], "SIGNAL") && code > 0 && code <= SIGRTMAX)
        state = JOB_SIGNAL;
    else
        return -1;
    size_t length;
    unsigned char *output = hex_decode(fields[4], &length);
    if (!output || length > JOB_OUTPUT_LIMIT) {
        free(output);
        return -1;
    }
    int result = job_report(job, state, code, output, length);
    free(output);
    if (result < 0)
        return -1;
    --connection->occupied;
    printf("server: job finished %s result=%s code=%d bytes=%zu\n",
           job->id, fields[2], code, length);
    return 0;
}

static int process_line(int index, char *line)
{
    connection_t *connection = &connections[index];
    char *fields[8];
    int count = split_fields(line, fields, sizeof(fields) / sizeof(fields[0]));
    if (count < 1)
        return connection->is_worker ? -1 : client_error(connection, "malformed message");
    if (connection->is_worker) {
        if (count == 1 && !strcmp(fields[0], "BYE"))
            return -1;
        if (!strcmp(fields[0], "REPORT"))
            return worker_report(index, fields, count);
        return -1;
    }
    if (!strcmp(fields[0], "HELLO")) {
        int slots;
        if (count != 2 || !parse_int_range(fields[1], 1, WORKER_SLOT_LIMIT, &slots))
            return client_error(connection, "invalid worker capacity");
        connection->is_worker = 1;
        connection->slots = slots;
        printf("server: worker connected slot=%d K=%d\n", index, slots);
        return reply(connection, "WELCOME\n");
    }

    connection->close_after_write = 1;
    if (!strcmp(fields[0], "SUBMIT")) {
        int timeout, priority;
        if (count != 4 || !parse_int_range(fields[1], 1, INT_MAX, &timeout) ||
            !parse_int_range(fields[2], 0, 9, &priority) ||
            strlen(fields[3]) > 2U * JOB_COMMAND_LIMIT)
            return client_error(connection, "invalid submit");
        size_t command_length;
        unsigned char *command = hex_decode(fields[3], &command_length);
        if (!command || command_length > JOB_COMMAND_LIMIT ||
            memchr(command, '\0', command_length)) {
            free(command);
            return client_error(connection, "invalid command");
        }
        job_t *job = jobs_add(&jobs, (char *)command, timeout, priority, monotonic_millis());
        free(command);
        if (!job)
            return client_error(connection, "job table full or memory exhausted");
        printf("server: job accepted %s priority=%d timeout=%d\n", job->id, priority, timeout);
        return reply(connection, "ID\t%s\n", job->id);
    }
    if (count != 2 || strlen(fields[1]) >= JOB_ID_SIZE)
        return client_error(connection, "invalid request");
    if (strcmp(fields[0], "STATUS") && strcmp(fields[0], "CANCEL") &&
        strcmp(fields[0], "FETCH"))
        return client_error(connection, "unknown operation");
    job_t *job = jobs_find(&jobs, fields[1]);
    if (!job)
        return reply(connection, "UNKNOWN\t%s\n", fields[1]);
    if (!strcmp(fields[0], "STATUS"))
        return state_reply(connection, job);
    if (!strcmp(fields[0], "CANCEL")) {
        if (!job_cancel(job))
            return reply(connection, "ALREADY_FINISHED\t%s\n", job->id);
        if (job->worker >= 0) {
            int worker = job->worker;
            if (reply(&connections[worker], "STOP\t%s\n", job->id) < 0)
                disconnect_peer(worker);
        }
        printf("server: job cancelled %s\n", job->id);
        return reply(connection, "CANCELLED\t%s\n", job->id);
    }
    if (!job->output_ready)
        return reply(connection, "NOT_FINISHED\t%s\n", job->id);
    if (reply(connection, "DATA\t%zu\n", job->output_length) < 0)
        return -1;
    return append_output(connection, job->output, job->output_length);
}

static int reserve_input(connection_t *connection, size_t needed)
{
    if (needed <= connection->input_capacity)
        return 0;
    size_t capacity = connection->input_capacity ? connection->input_capacity : 1024;
    while (capacity < needed)
        capacity *= 2;
    char *input = realloc(connection->input, capacity);
    if (!input)
        return -1;
    connection->input = input;
    connection->input_capacity = capacity;
    return 0;
}

static int read_peer(int index)
{
    connection_t *connection = &connections[index];
    size_t budget = 256U * 1024U;
    while (budget && !connection->close_after_write) {
        char buffer[8192];
        ssize_t received = recv(connection->fd, buffer, sizeof(buffer), 0);
        if (received < 0) {
            if (errno == EINTR)
                continue;
            return errno == EAGAIN || errno == EWOULDBLOCK ? 0 : -1;
        }
        if (!received)
            return -1;
        budget -= (size_t)received < budget ? (size_t)received : budget;
        connection->last_activity = monotonic_millis();
        if (reserve_input(connection, connection->input_length + (size_t)received + 1) < 0)
            return -1;
        memcpy(connection->input + connection->input_length, buffer, (size_t)received);
        connection->input_length += (size_t)received;
        connection->input[connection->input_length] = '\0';
        for (;;) {
            char *newline = memchr(connection->input, '\n', connection->input_length);
            if (!newline)
                break;
            size_t length = (size_t)(newline - connection->input);
            if (length > PROTOCOL_MAX_LINE || memchr(connection->input, '\0', length) ||
                memchr(connection->input, '\r', length))
                return -1;
            *newline = '\0';
            if (process_line(index, connection->input) < 0)
                return -1;
            size_t consumed = length + 1;
            connection->input_length -= consumed;
            memmove(connection->input, connection->input + consumed, connection->input_length);
            if (connection->close_after_write)
                return 0;
        }
        if (connection->input_length > PROTOCOL_MAX_LINE)
            return -1;
    }
    return 0;
}

static int flush_peer(connection_t *connection)
{
    size_t budget = 256U * 1024U;
    while (budget && connection->output_position < connection->output_length) {
        size_t remaining = connection->output_length - connection->output_position;
        if (remaining > budget)
            remaining = budget;
        ssize_t sent = send(connection->fd, connection->output + connection->output_position,
                            remaining, MSG_NOSIGNAL);
        if (sent < 0) {
            if (errno == EINTR)
                continue;
            return errno == EAGAIN || errno == EWOULDBLOCK ? 0 : -1;
        }
        if (!sent)
            return -1;
        connection->output_position += (size_t)sent;
        budget -= (size_t)sent;
        connection->last_activity = monotonic_millis();
    }
    if (connection->output_position == connection->output_length) {
        free(connection->output);
        connection->output = NULL;
        connection->output_length = connection->output_position = 0;
        if (connection->close_after_write)
            return -1;
    }
    return 0;
}

static void accept_peers(int listener)
{
    for (int accepted = 0; accepted < CONNECTION_LIMIT; ++accepted) {
        int fd = accept(listener, NULL, NULL);
        if (fd < 0) {
            if (errno == EINTR)
                continue;
            return;
        }
        int slot;
        for (slot = 0; slot < CONNECTION_LIMIT; ++slot)
            if (connections[slot].fd < 0)
                break;
        if (slot == CONNECTION_LIMIT || net_set_nonblocking(fd) < 0 ||
            fcntl(fd, F_SETFD, FD_CLOEXEC) < 0) {
            close(fd);
            continue;
        }
        connections[slot].fd = fd;
        connections[slot].last_activity = monotonic_millis();
        printf("server: client connected slot=%d\n", slot);
    }
}

static void dispatch_jobs(scheduler_policy_t policy)
{
    for (int i = 0; i < CONNECTION_LIMIT; ++i) {
        connection_t *worker = &connections[i];
        if (worker->fd < 0 || !worker->is_worker || worker->close_after_write)
            continue;
        while (worker->occupied < worker->slots) {
            long long now = monotonic_millis();
            job_t *job = scheduler_next(&jobs, policy, now);
            if (!job)
                break;
            char *command = hex_encode((const unsigned char *)job->command, strlen(job->command));
            if (!command || reply(worker, "JOB\t%s\t%d\t%s\n", job->id, job->timeout, command) < 0) {
                free(command);
                disconnect_peer(i);
                break;
            }
            free(command);
            int effective_priority = scheduler_effective_priority(job, now);
            job_assign(job, i);
            ++worker->occupied;
            printf("server: job sent %s worker=%d policy=%s priority=%d effective=%d\n",
                   job->id, i, scheduler_policy_name(policy), job->priority, effective_priority);
        }
    }
}

int main(int argc, char **argv)
{
    int port;
    if (argc != 2 || !parse_int_range(argv[1], 1, 65535, &port)) {
        fprintf(stderr, "usage: %s <port>\n", argv[0]);
        return 1;
    }
    (void)port;
    setvbuf(stdout, NULL, _IOLBF, 0);
    struct sigaction action;
    memset(&action, 0, sizeof(action));
    action.sa_handler = handle_shutdown;
    sigemptyset(&action.sa_mask);
    sigaction(SIGTERM, &action, NULL);
    sigaction(SIGINT, &action, NULL);
    signal(SIGPIPE, SIG_IGN);
    for (int i = 0; i < CONNECTION_LIMIT; ++i)
        connections[i].fd = -1;
    jobs_init(&jobs);
    scheduler_policy_t policy = POLICY_PRIORITY_AGING;
    const char *requested_policy = getenv("SCHEDULER_POLICY");
    if (requested_policy && !strcmp(requested_policy, "fifo"))
        policy = POLICY_FIFO;
    else if (requested_policy && strcmp(requested_policy, "priority-aging")) {
        fprintf(stderr, "server: SCHEDULER_POLICY must be fifo or priority-aging\n");
        return 1;
    }
    int listener = net_listen(argv[1]);
    if (listener < 0 || net_set_nonblocking(listener) < 0) {
        perror("server: listen");
        if (listener >= 0)
            close(listener);
        return 1;
    }
    printf("server: listening on port %s\n", argv[1]);

    int result = 0;
    while (!stopping) {
        struct pollfd descriptors[CONNECTION_LIMIT + 1];
        descriptors[0] = (struct pollfd){.fd = listener, .events = POLLIN};
        for (int i = 0; i < CONNECTION_LIMIT; ++i) {
            connection_t *connection = &connections[i];
            short events = connection->close_after_write ? 0 : POLLIN;
            if (connection->output_position < connection->output_length)
                events |= POLLOUT;
            descriptors[i + 1] = (struct pollfd){.fd = connection->fd, .events = events};
        }
        int ready = poll(descriptors, CONNECTION_LIMIT + 1, 100);
        if (ready < 0) {
            if (errno == EINTR)
                continue;
            perror("server: poll");
            result = 1;
            break;
        }
        if (stopping)
            break;
        if (descriptors[0].revents & POLLIN)
            accept_peers(listener);
        long long now = monotonic_millis();
        for (int i = 0; i < CONNECTION_LIMIT; ++i) {
            connection_t *connection = &connections[i];
            if (connection->fd < 0)
                continue;
            short events = descriptors[i + 1].revents;
            if ((events & (POLLIN | POLLHUP)) && !connection->close_after_write) {
                if (read_peer(i) < 0) {
                    disconnect_peer(i);
                    continue;
                }
            }
            if (events & (POLLERR | POLLNVAL)) {
                disconnect_peer(i);
                continue;
            }
            if (connection->output_position < connection->output_length &&
                ((events & POLLOUT) || connection->close_after_write)) {
                if (flush_peer(connection) < 0) {
                    disconnect_peer(i);
                    continue;
                }
            }
            if (!connection->is_worker && now - connection->last_activity > CLIENT_IDLE_MS)
                disconnect_peer(i);
        }
        dispatch_jobs(policy);
    }
    printf("server: shutting down\n");
    close(listener);
    for (int i = 0; i < CONNECTION_LIMIT; ++i)
        disconnect_peer(i);
    jobs_destroy(&jobs);
    return result;
}
