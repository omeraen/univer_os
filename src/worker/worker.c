// Person 3: Execute commands, capture output, enforce timeouts, and clean up processes.

#define _POSIX_C_SOURCE 200809L

#include "protocol.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/prctl.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#define JOB_ID_SIZE 128
#define SHUTDOWN_GRACE_MS 1500

enum kill_reason { REASON_NONE, REASON_TIMEOUT, REASON_CANCEL, REASON_SIGNAL };

struct running_job {
    char id[JOB_ID_SIZE];
    pid_t pid;
    int output_fd;
    unsigned char *output;
    size_t output_size;
    long long deadline;
    long long drain_deadline;
    enum kill_reason reason;
    int reaped;
    int wait_status;
};

struct message {
    char *data;
    size_t length;
    size_t sent;
    struct message *next;
};

struct worker {
    int socket_fd;
    int capacity;
    int connected;
    int stopping;
    int bye_sent;
    int children_alive;
    long long shutdown_deadline;
    struct running_job jobs[WORKER_SLOT_LIMIT];
    struct message *out_head;
    struct message *out_tail;
    char input[PROTOCOL_MAX_LINE + 1U];
    size_t input_size;
};

static volatile sig_atomic_t stop_requested;

static void request_stop(int signum)
{
    (void)signum;
    stop_requested = 1;
}

static int queue_message(struct worker *worker, char *data)
{
    struct message *message = malloc(sizeof(*message));
    if (message == NULL) {
        free(data);
        return -1;
    }
    message->data = data;
    message->length = strlen(data);
    message->sent = 0;
    message->next = NULL;
    if (worker->out_tail != NULL)
        worker->out_tail->next = message;
    else
        worker->out_head = message;
    worker->out_tail = message;
    return 0;
}

static void free_messages(struct worker *worker)
{
    while (worker->out_head != NULL) {
        struct message *message = worker->out_head;
        worker->out_head = message->next;
        free(message->data);
        free(message);
    }
    worker->out_tail = NULL;
}

static int flush_messages(struct worker *worker)
{
    while (worker->out_head != NULL) {
        struct message *message = worker->out_head;
        ssize_t sent = send(worker->socket_fd, message->data + message->sent,
                            message->length - message->sent, MSG_NOSIGNAL);
        if (sent > 0) {
            message->sent += (size_t)sent;
            if (message->sent == message->length) {
                worker->out_head = message->next;
                if (worker->out_head == NULL)
                    worker->out_tail = NULL;
                free(message->data);
                free(message);
            }
        } else if (sent < 0 && errno == EINTR) {
            if (stop_requested)
                return 0;
        } else if (sent < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            return 0;
        } else {
            return -1;
        }
    }
    return 0;
}

static int report_job(struct worker *worker, struct running_job *job)
{
    const char *result;
    int code = 0;
    char *encoded;
    char *message;
    size_t capacity;

    if (job->reason == REASON_TIMEOUT) {
        result = "TIMEOUT";
    } else if (job->reason == REASON_CANCEL) {
        result = "CANCELLED";
    } else if (job->reason == REASON_SIGNAL) {
        result = "SIGNAL";
        code = SIGKILL;
    } else if (WIFSIGNALED(job->wait_status)) {
        result = "SIGNAL";
        code = WTERMSIG(job->wait_status);
    } else {
        result = "DONE";
        code = WIFEXITED(job->wait_status) ? WEXITSTATUS(job->wait_status) : 127;
    }
    encoded = hex_encode(job->output, job->output_size);
    if (encoded == NULL)
        return -1;
    capacity = strlen(encoded) + strlen(job->id) + 64U;
    message = malloc(capacity);
    if (message == NULL) {
        free(encoded);
        return -1;
    }
    snprintf(message, capacity, "REPORT\t%s\t%s\t%d\t%s\n",
             job->id, result, code, encoded);
    free(encoded);
    return queue_message(worker, message);
}

static void kill_job(struct running_job *job, enum kill_reason reason)
{
    if (job->pid <= 0)
        return;
    if (job->reason == REASON_NONE || reason == REASON_SIGNAL)
        job->reason = reason;
    /* The negative pid addresses the shell and every descendant in its group. */
    if (kill(-job->pid, SIGKILL) < 0 && errno == ESRCH && !job->reaped)
        (void)kill(job->pid, SIGKILL);
}

static void begin_shutdown(struct worker *worker, int disconnected)
{
    if (!worker->stopping) {
        worker->stopping = 1;
        worker->shutdown_deadline = monotonic_millis() + SHUTDOWN_GRACE_MS;
        for (int i = 0; i < worker->capacity; ++i)
            if (worker->jobs[i].pid > 0 && !worker->jobs[i].reaped)
                kill_job(&worker->jobs[i], REASON_SIGNAL);
    }
    if (disconnected && worker->connected) {
        worker->connected = 0;
        close(worker->socket_fd);
        worker->socket_fd = -1;
        free_messages(worker);
    }
}

static void drain_output(struct running_job *job)
{
    unsigned char buffer[8192];
    size_t drained = 0;
    /* A continuously writing child must still yield to timers and STOP. */
    while (job->output_fd >= 0 && drained < 256U * 1024U) {
        ssize_t count = read(job->output_fd, buffer, sizeof(buffer));
        if (count > 0) {
            drained += (size_t)count;
            size_t keep = JOB_OUTPUT_LIMIT - job->output_size;
            if (keep > (size_t)count)
                keep = (size_t)count;
            if (keep > 0) {
                memcpy(job->output + job->output_size, buffer, keep);
                job->output_size += keep;
            }
        } else if (count == 0) {
            close(job->output_fd);
            job->output_fd = -1;
        } else if (errno == EINTR) {
            if (stop_requested)
                return;
        } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
            return;
        } else {
            close(job->output_fd);
            job->output_fd = -1;
        }
    }
}

static void reap_children(struct worker *worker)
{
    int status;
    pid_t pid;
    for (;;) {
        pid = waitpid(-1, &status, WNOHANG);
        if (pid > 0) {
            for (int i = 0; i < worker->capacity; ++i) {
                struct running_job *job = &worker->jobs[i];
                if (job->pid == pid) {
                    job->reaped = 1;
                    job->wait_status = status;
                    job->drain_deadline = monotonic_millis() + 100;
                    /* A background child must not keep its pipe or slot alive. */
                    (void)kill(-job->pid, SIGKILL);
                    break;
                }
            }
        } else if (pid == 0) {
            worker->children_alive = 1;
            return;
        } else if (errno != EINTR) {
            worker->children_alive = errno != ECHILD;
            return;
        }
    }
}

static void close_job(struct running_job *job)
{
    if (job->output_fd >= 0)
        close(job->output_fd);
    free(job->output);
    memset(job, 0, sizeof(*job));
    job->output_fd = -1;
}

static int finish_jobs(struct worker *worker, long long now)
{
    for (int i = 0; i < worker->capacity; ++i) {
        struct running_job *job = &worker->jobs[i];
        if (job->pid <= 0)
            continue;
        if (!job->reaped && job->reason == REASON_NONE && now >= job->deadline)
            kill_job(job, REASON_TIMEOUT);
        if (job->reaped) {
            drain_output(job);
            if (job->output_fd >= 0 && now < job->drain_deadline)
                continue;
            if (worker->connected && report_job(worker, job) < 0)
                return -1;
            close_job(job);
        }
    }
    return 0;
}

static int active_jobs(const struct worker *worker)
{
    int count = 0;
    for (int i = 0; i < worker->capacity; ++i)
        if (worker->jobs[i].pid > 0)
            ++count;
    return count;
}

static int spawn_job(struct worker *worker, const char *id,
                     const char *command, int timeout)
{
    struct running_job *job = NULL;
    int output_pipe[2];
    pid_t pid;

    for (int i = 0; i < worker->capacity; ++i)
        if (worker->jobs[i].pid == 0) {
            job = &worker->jobs[i];
            break;
        }
    if (job == NULL || strlen(id) >= sizeof(job->id))
        return -1;
    strcpy(job->id, id);
    job->output = malloc(JOB_OUTPUT_LIMIT);
    if (job->output == NULL)
        return -1;
    if (pipe(output_pipe) < 0) {
        close_job(job);
        return -1;
    }
    if (fcntl(output_pipe[0], F_SETFD, FD_CLOEXEC) < 0 ||
        fcntl(output_pipe[1], F_SETFD, FD_CLOEXEC) < 0 ||
        net_set_nonblocking(output_pipe[0]) < 0) {
        close(output_pipe[0]);
        close(output_pipe[1]);
        close_job(job);
        return -1;
    }
    pid = fork();
    if (pid < 0) {
        close(output_pipe[0]);
        close(output_pipe[1]);
        close_job(job);
        return -1;
    }
    if (pid == 0) {
        int null_fd;
        (void)signal(SIGTERM, SIG_DFL);
        (void)signal(SIGINT, SIG_DFL);
        (void)signal(SIGPIPE, SIG_DFL);
        if (setpgid(0, 0) < 0)
            _exit(127);
        close(output_pipe[0]);
        close(worker->socket_fd);
        for (int i = 0; i < worker->capacity; ++i)
            if (worker->jobs[i].output_fd >= 0)
                close(worker->jobs[i].output_fd);
        null_fd = open("/dev/null", O_RDONLY);
        if (null_fd < 0 || dup2(null_fd, STDIN_FILENO) < 0 ||
            dup2(output_pipe[1], STDOUT_FILENO) < 0 ||
            dup2(output_pipe[1], STDERR_FILENO) < 0)
            _exit(127);
        if (null_fd > STDERR_FILENO)
            close(null_fd);
        if (output_pipe[1] > STDERR_FILENO)
            close(output_pipe[1]);
        execl("/bin/sh", "sh", "-c", command, (char *)NULL);
        {
            static const char error[] = "worker: cannot execute /bin/sh\n";
            (void)write(STDERR_FILENO, error, sizeof(error) - 1U);
        }
        _exit(127);
    }
    close(output_pipe[1]);
    /* Calling in both processes closes the race before timeout/cancel. */
    if (setpgid(pid, pid) < 0 && errno != EACCES && errno != ESRCH) {
        (void)kill(pid, SIGKILL);
    }
    job->pid = pid;
    job->output_fd = output_pipe[0];
    job->deadline = monotonic_millis() + (long long)timeout * 1000;
    worker->children_alive = 1;
    return 0;
}

static int handle_message(struct worker *worker, char *line)
{
    char *save = NULL;
    char *verb = strtok_r(line, "\t", &save);
    char *id = strtok_r(NULL, "\t", &save);
    if (verb == NULL || id == NULL)
        return -1;
    if (strcmp(verb, "STOP") == 0) {
        if (strtok_r(NULL, "\t", &save) != NULL)
            return -1;
        for (int i = 0; i < worker->capacity; ++i)
            if (worker->jobs[i].pid > 0 &&
                strcmp(worker->jobs[i].id, id) == 0) {
                if (!worker->jobs[i].reaped)
                    kill_job(&worker->jobs[i], REASON_CANCEL);
                break;
            }
        return 0;
    }
    if (strcmp(verb, "JOB") == 0) {
        char *timeout_text = strtok_r(NULL, "\t", &save);
        char *encoded = strtok_r(NULL, "\t", &save);
        unsigned char *command;
        size_t length;
        int timeout;
        int result;
        if (timeout_text == NULL || encoded == NULL ||
            strtok_r(NULL, "\t", &save) != NULL ||
            !parse_int_range(timeout_text, 1, INT_MAX, &timeout))
            return -1;
        if (worker->stopping)
            return 0;
        command = hex_decode(encoded, &length);
        if (command == NULL)
            return -1;
        if (length > JOB_COMMAND_LIMIT || memchr(command, '\0', length) != NULL) {
            free(command);
            return -1;
        }
        result = spawn_job(worker, id, (const char *)command, timeout);
        free(command);
        return result;
    }
    return -1;
}

static int read_messages(struct worker *worker)
{
    for (;;) {
        char *newline;
        while ((newline = memchr(worker->input, '\n', worker->input_size)) != NULL) {
            size_t length = (size_t)(newline - worker->input);
            if (memchr(worker->input, '\0', length) != NULL)
                return -1;
            worker->input[length] = '\0';
            if (handle_message(worker, worker->input) < 0)
                return -1;
            memmove(worker->input, newline + 1,
                    worker->input_size - length - 1U);
            worker->input_size -= length + 1U;
        }
        if (worker->input_size == PROTOCOL_MAX_LINE)
            return -1;
        ssize_t count = recv(worker->socket_fd, worker->input + worker->input_size,
                             PROTOCOL_MAX_LINE - worker->input_size, 0);
        if (count > 0) {
            worker->input_size += (size_t)count;
        } else if (count == 0) {
            return -1;
        } else if (errno == EINTR) {
            if (stop_requested)
                return 0;
        } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
            return 0;
        } else {
            return -1;
        }
    }
}

static int run_worker(struct worker *worker)
{
    int result = 0;
    for (;;) {
        struct pollfd descriptors[WORKER_SLOT_LIMIT + 1];
        struct running_job *pipe_jobs[WORKER_SLOT_LIMIT + 1];
        nfds_t count = 1;
        long long now = monotonic_millis();
        int delay = 50;

        if (stop_requested)
            begin_shutdown(worker, 0);
        reap_children(worker);
        if (finish_jobs(worker, now) < 0) {
            result = 1;
            begin_shutdown(worker, 1);
        }
        if (worker->stopping) {
            if (now >= worker->shutdown_deadline)
                break;
            if (active_jobs(worker) == 0) {
                if (worker->connected && !worker->bye_sent) {
                    char *bye = strdup("BYE\n");
                    if (bye == NULL || queue_message(worker, bye) < 0)
                        begin_shutdown(worker, 1);
                    worker->bye_sent = 1;
                }
                if (!worker->children_alive && worker->out_head == NULL)
                    break;
            }
            if (worker->shutdown_deadline - now < delay)
                delay = (int)(worker->shutdown_deadline - now);
        }
        descriptors[0].fd = worker->connected ? worker->socket_fd : -1;
        descriptors[0].events = POLLIN;
        if (worker->out_head != NULL)
            descriptors[0].events |= POLLOUT;
        descriptors[0].revents = 0;
        pipe_jobs[0] = NULL;
        for (int i = 0; i < worker->capacity; ++i) {
            struct running_job *job = &worker->jobs[i];
            if (job->pid <= 0)
                continue;
            long long event = job->reaped ? job->drain_deadline : job->deadline;
            if ((job->reaped || job->reason == REASON_NONE) && event - now < delay)
                delay = event > now ? (int)(event - now) : 0;
            if (job->output_fd >= 0) {
                descriptors[count].fd = job->output_fd;
                descriptors[count].events = POLLIN;
                descriptors[count].revents = 0;
                pipe_jobs[count] = job;
                ++count;
            }
        }
        int ready = poll(descriptors, count, delay);
        if (ready < 0) {
            if (errno == EINTR)
                continue;
            result = 1;
            begin_shutdown(worker, 1);
            continue;
        }
        for (nfds_t i = 1; i < count; ++i)
            if (descriptors[i].revents != 0)
                drain_output(pipe_jobs[i]);
        if (worker->connected && (descriptors[0].revents & POLLIN)) {
            if (read_messages(worker) < 0) {
                if (!worker->stopping && !stop_requested)
                    result = 1;
                begin_shutdown(worker, 1);
            }
        }
        if (worker->connected && (descriptors[0].revents & POLLOUT))
            if (flush_messages(worker) < 0) {
                if (!worker->stopping && !stop_requested)
                    result = 1;
                begin_shutdown(worker, 1);
            }
        if (worker->connected &&
            (descriptors[0].revents & (POLLHUP | POLLERR | POLLNVAL))) {
            if (!worker->stopping && !stop_requested)
                result = 1;
            begin_shutdown(worker, 1);
        }
    }
    for (int i = 0; i < worker->capacity; ++i) {
        if (worker->jobs[i].pid > 0)
            kill_job(&worker->jobs[i], REASON_SIGNAL);
        close_job(&worker->jobs[i]);
    }
    reap_children(worker);
    return result;
}

int main(int argc, char **argv)
{
    struct sigaction action;
    struct worker *worker;
    int capacity = 1;
    int port;
    int socket_fd;
    int result;
    char hello[64];
    char welcome[64];

    if ((argc != 3 && argc != 4) ||
        !parse_int_range(argv[2], 1, 65535, &port) ||
        (argc == 4 && !parse_int_range(argv[3], 1, WORKER_SLOT_LIMIT, &capacity))) {
        fprintf(stderr, "usage: %s <server-host> <server-port> [K:1-%d]\n",
                argv[0], WORKER_SLOT_LIMIT);
        return 1;
    }
    (void)port;
    memset(&action, 0, sizeof(action));
    action.sa_handler = request_stop;
    sigemptyset(&action.sa_mask);
    if (sigaction(SIGTERM, &action, NULL) < 0 ||
        sigaction(SIGINT, &action, NULL) < 0 ||
        prctl(PR_SET_CHILD_SUBREAPER, 1) < 0) {
        perror("worker: signal/process setup");
        return 1;
    }
    socket_fd = net_connect(argv[1], argv[2], 1000);
    if (socket_fd < 0) {
        fprintf(stderr, "worker: cannot connect to %s:%s\n", argv[1], argv[2]);
        return stop_requested ? 0 : 1;
    }
    if (stop_requested) {
        close(socket_fd);
        return 0;
    }
    snprintf(hello, sizeof(hello), "HELLO\t%d\n", capacity);
    if (net_write_all(socket_fd, hello, strlen(hello), 500) < 0 ||
        stop_requested ||
        net_read_line(socket_fd, welcome, sizeof(welcome), 500) < 0 ||
        strcmp(welcome, "WELCOME") != 0 || net_set_nonblocking(socket_fd) < 0) {
        if (!stop_requested)
            fprintf(stderr, "worker: server handshake failed\n");
        close(socket_fd);
        return stop_requested ? 0 : 1;
    }
    worker = calloc(1, sizeof(*worker));
    if (worker == NULL) {
        perror("worker: allocation");
        close(socket_fd);
        return 1;
    }
    worker->socket_fd = socket_fd;
    worker->capacity = capacity;
    worker->connected = 1;
    for (int i = 0; i < WORKER_SLOT_LIMIT; ++i)
        worker->jobs[i].output_fd = -1;
    printf("worker: connected to %s:%s, K=%d\n", argv[1], argv[2], capacity);
    fflush(stdout);
    result = run_worker(worker);
    if (worker->socket_fd >= 0)
        close(worker->socket_fd);
    free_messages(worker);
    free(worker);
    return result;
}
