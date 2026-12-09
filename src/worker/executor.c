// Person 2 - Worker and Limits.
// Local child-process execution: combined stdout/stderr capture, honest exit
// status, timeout/cancel handling, process reaping and resource cleanup.
//
// Design notes
//  * One blocking exec_job_run() per job; the caller provides the thread.
//  * The child gets its own process group (pgid == pid). Killing -pgid takes
//    down the shell and everything it started (pipelines, `cmd &`, ...).
//  * The loop multiplexes with poll(): output pipe, cancel pipe (self-pipe
//    written by exec_job_cancel) and, when the kernel has it, a pidfd that
//    becomes readable when the child exits. Without pidfd a 50 ms tick is
//    used. Output is read while the child runs, so pipes can never fill up.
//  * Exit is detected with waitid(WNOWAIT): the child stays a zombie (so its
//    pid/pgid cannot be recycled) until the group has been SIGKILLed and the
//    status is collected with waitpid().
#define _GNU_SOURCE
#include "executor.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

enum {
    POLL_TICK_MS = 50,          /* exit-check period when pidfd is missing */
    DRAIN_AFTER_KILL_MS = 500,  /* max wait for pipe EOF after killing */
    READ_CHUNK = 65536
};

struct exec_job {
    char *command;
    unsigned timeout_s;
    pthread_mutex_t lock;       /* protects the fields below */
    exec_state_t state;
    bool cancel_requested;
    size_t max_output;
    pid_t pid;
    int cancel_pipe[2];         /* self-pipe: [0] polled, [1] written by cancel */
};

enum stop_reason { STOP_EXIT, STOP_TIMEOUT, STOP_CANCEL };

/* ---- small helpers ---------------------------------------------------- */

static int64_t now_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static int set_nonblocking(int fd)
{
    int flags = fcntl(fd, F_GETFL);
    return flags < 0 ? -1 : fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

/* Keep our private descriptors away from 0..2: the child dup2()s onto them. */
static int move_above_stdio(int fd)
{
    if (fd > 2)
        return fd;
    int moved = fcntl(fd, F_DUPFD_CLOEXEC, 3);
    int saved = errno;
    close(fd);
    errno = saved;
    return moved;
}

/* Close-on-exec pipe whose ends are both >= 3. */
static int make_pipe(int fds[2])
{
    if (pipe2(fds, O_CLOEXEC) < 0)
        return -1;
    fds[0] = move_above_stdio(fds[0]);
    int saved = errno;
    fds[1] = fds[0] < 0 ? (close(fds[1]), -1) : move_above_stdio(fds[1]);
    if (fds[0] < 0 || fds[1] < 0) {
        saved = errno;
        if (fds[0] >= 0)
            close(fds[0]);
        if (fds[1] >= 0)
            close(fds[1]);
        errno = saved;
        return -1;
    }
    (void)saved;
    return 0;
}

static int open_pidfd(pid_t pid)
{
#ifdef SYS_pidfd_open
    return (int)syscall(SYS_pidfd_open, pid, 0); /* -1 on old kernels */
#else
    (void)pid;
    return -1;
#endif
}

/* True once the child has terminated. Does NOT reap it (WNOWAIT). */
static bool child_has_exited(pid_t pid)
{
    siginfo_t info;
    int rc;
    memset(&info, 0, sizeof info);
    do {
        rc = waitid(P_PID, (id_t)pid, &info, WEXITED | WNOHANG | WNOWAIT);
    } while (rc < 0 && errno == EINTR);
    /* rc < 0 (ECHILD): someone else reaped it; waitpid() will report that. */
    return rc < 0 || info.si_pid == pid;
}

static void kill_group(pid_t pid)
{
    /* The child calls setpgid() itself; if we are faster than it, the group
     * does not exist yet and we fall back to the plain pid. */
    if (kill(-pid, SIGKILL) < 0 && errno == ESRCH)
        (void)kill(pid, SIGKILL);
}

/* ---- output buffer ---------------------------------------------------- */

typedef struct {
    char *data;
    size_t len, cap, max;
    bool truncated;
} outbuf_t;

static void outbuf_append(outbuf_t *b, const char *src, size_t n)
{
    size_t room = b->max > b->len ? b->max - b->len : 0;
    size_t take = n < room ? n : room;
    if (take < n)
        b->truncated = true;           /* keep draining, drop the excess */
    if (take == 0)
        return;
    if (b->len + take + 1 > b->cap) {  /* +1 for the terminating NUL */
        size_t cap = b->cap ? b->cap : 4096;
        while (cap < b->len + take + 1) {
            if (cap > SIZE_MAX / 2) {
                b->truncated = true;
                return;
            }
            cap *= 2;
        }
        char *bigger = realloc(b->data, cap);
        if (!bigger) {                 /* out of memory: degrade, don't crash */
            b->truncated = true;
            return;
        }
        b->data = bigger;
        b->cap = cap;
    }
    memcpy(b->data + b->len, src, take);
    b->len += take;
    b->data[b->len] = '\0';
}

/* Read everything currently available. The pipe is non-blocking. */
static void read_available(int fd, outbuf_t *out, bool *eof)
{
    char chunk[READ_CHUNK];
    while (!*eof) {
        ssize_t n = read(fd, chunk, sizeof chunk);
        if (n > 0) {
            outbuf_append(out, chunk, (size_t)n);
        } else if (n == 0) {
            *eof = true;
        } else if (errno == EINTR) {
            continue;
        } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
            return;
        } else {
            *eof = true;               /* unexpected read error: stop reading */
        }
    }
}

/* After the group was killed: wait (bounded) for the write ends to close. */
static void drain_until_eof(int fd, outbuf_t *out, bool *eof)
{
    int64_t until = now_ms() + DRAIN_AFTER_KILL_MS;
    while (!*eof) {
        int64_t left = until - now_ms();
        if (left <= 0)
            break;     /* a descendant escaped the group and holds the pipe */
        struct pollfd p = { .fd = fd, .events = POLLIN };
        int rc = poll(&p, 1, (int)left);
        if (rc < 0 && errno == EINTR)
            continue;
        if (rc <= 0)
            break;
        read_available(fd, out, eof);
    }
}

/* ---- public API ------------------------------------------------------- */

exec_job_t *exec_job_new(const char *command, unsigned timeout_s)
{
    if (!command) {
        errno = EINVAL;
        return NULL;
    }
    exec_job_t *job = calloc(1, sizeof *job);
    if (!job)
        return NULL;
    job->command = strdup(command);
    if (!job->command) {
        free(job);
        errno = ENOMEM;
        return NULL;
    }
    job->timeout_s = timeout_s;
    job->max_output = EXEC_DEFAULT_MAX_OUTPUT;
    job->state = EXEC_STATE_NEW;
    job->pid = -1;
    job->cancel_pipe[0] = job->cancel_pipe[1] = -1;
    if (pthread_mutex_init(&job->lock, NULL) != 0) {
        free(job->command);
        free(job);
        errno = ENOMEM;
        return NULL;
    }
    if (make_pipe(job->cancel_pipe) < 0 || set_nonblocking(job->cancel_pipe[0]) < 0 ||
        set_nonblocking(job->cancel_pipe[1]) < 0) {
        int saved = errno;
        if (job->cancel_pipe[0] >= 0)
            close(job->cancel_pipe[0]);
        if (job->cancel_pipe[1] >= 0)
            close(job->cancel_pipe[1]);
        pthread_mutex_destroy(&job->lock);
        free(job->command);
        free(job);
        errno = saved;
        return NULL;
    }
    return job;
}

void exec_job_set_output_limit(exec_job_t *job, size_t max_bytes)
{
    if (!job)
        return;
    pthread_mutex_lock(&job->lock);
    job->max_output = max_bytes;
    pthread_mutex_unlock(&job->lock);
}

void exec_job_cancel(exec_job_t *job)
{
    if (!job)
        return;
    int saved = errno;
    pthread_mutex_lock(&job->lock);
    job->cancel_requested = true;
    pthread_mutex_unlock(&job->lock);
    /* Wake the supervisor. EAGAIN means the pipe already holds a byte. */
    ssize_t rc;
    do {
        rc = write(job->cancel_pipe[1], "x", 1);
    } while (rc < 0 && errno == EINTR);
    errno = saved;
}

exec_state_t exec_job_state(exec_job_t *job)
{
    pthread_mutex_lock(&job->lock);
    exec_state_t state = job->state;
    pthread_mutex_unlock(&job->lock);
    return state;
}

pid_t exec_job_pid(exec_job_t *job)
{
    pthread_mutex_lock(&job->lock);
    pid_t pid = job->pid;
    pthread_mutex_unlock(&job->lock);
    return pid;
}

/* Turn a wait status into an outcome. If we sent the SIGKILL, report why. */
static void classify(int status, enum stop_reason reason, exec_result_t *r)
{
    int sig = WIFSIGNALED(status) ? WTERMSIG(status) : 0;
    if (reason == STOP_TIMEOUT && sig == SIGKILL) {
        r->outcome = EXEC_TIMED_OUT;
    } else if (reason == STOP_CANCEL && sig == SIGKILL) {
        r->outcome = EXEC_CANCELLED;
    } else if (WIFEXITED(status)) {
        /* Includes a process that finished by itself right at the deadline. */
        r->outcome = EXEC_EXITED;
        r->exit_code = WEXITSTATUS(status);
    } else {
        r->outcome = EXEC_SIGNALED;
        r->term_signal = sig;
    }
}

/* Child side of fork(): only async-signal-safe calls from here on. */
static void child_exec(const char *command, int out_write)
{
    (void)setpgid(0, 0);                       /* own process group */
    sigset_t none;
    sigemptyset(&none);
    sigprocmask(SIG_SETMASK, &none, NULL);     /* parent may block signals */
    signal(SIGPIPE, SIG_DFL);
    int in = open("/dev/null", O_RDONLY | O_CLOEXEC);
    if (in < 0 || dup2(in, 0) < 0 || dup2(out_write, 1) < 0 || dup2(out_write, 2) < 0)
        _exit(127);
    /* dup2 clears FD_CLOEXEC on the new descriptor; the originals (>= 3) are
     * CLOEXEC and vanish at exec, as do all other jobs' pipes and the socket. */
    execl("/bin/sh", "sh", "-c", command, (char *)NULL);
    _exit(127);
}

int exec_job_run(exec_job_t *job, exec_result_t *result)
{
    if (!job || !result) {
        errno = EINVAL;
        return -1;
    }
    memset(result, 0, sizeof *result);

    pthread_mutex_lock(&job->lock);
    if (job->state != EXEC_STATE_NEW) {
        pthread_mutex_unlock(&job->lock);
        errno = EBUSY;
        return -1;
    }
    job->state = EXEC_STATE_RUNNING;
    bool precancelled = job->cancel_requested;
    outbuf_t out = { .max = job->max_output };
    pthread_mutex_unlock(&job->lock);

    int64_t start = now_ms();
    int pipefd[2] = { -1, -1 };
    int pidfd = -1, status = 0, err = 0;
    pid_t pid = -1;
    bool eof = false, have_status = false;
    enum stop_reason reason = STOP_EXIT;

    if (precancelled) {                        /* never start the process */
        reason = STOP_CANCEL;
        goto build_result;
    }
    if (make_pipe(pipefd) < 0) {
        err = errno;
        goto cleanup;
    }
    pid = fork();
    if (pid < 0) {
        err = errno;
        goto cleanup;
    }
    if (pid == 0)
        child_exec(job->command, pipefd[1]);

    /* Parent. Close the write end so EOF means "every writer is gone". */
    close(pipefd[1]);
    pipefd[1] = -1;
    (void)setpgid(pid, pid);                   /* also done by the child: no race */
    if (set_nonblocking(pipefd[0]) < 0) {
        err = errno;
        reason = STOP_CANCEL;                  /* kill what we cannot supervise */
        goto reap;
    }
    pthread_mutex_lock(&job->lock);
    job->pid = pid;
    pthread_mutex_unlock(&job->lock);
    pidfd = open_pidfd(pid);

    int64_t deadline = job->timeout_s ? start + (int64_t)job->timeout_s * 1000 : -1;
    for (;;) {
        int64_t wait_ms = -1;
        if (deadline >= 0) {
            int64_t left = deadline - now_ms();
            if (left <= 0) {
                reason = child_has_exited(pid) ? STOP_EXIT : STOP_TIMEOUT;
                break;
            }
            wait_ms = left;
        }
        if (pidfd < 0 && (wait_ms < 0 || wait_ms > POLL_TICK_MS))
            wait_ms = POLL_TICK_MS;
        if (wait_ms > INT_MAX)
            wait_ms = INT_MAX;

        struct pollfd fds[3];
        nfds_t n = 0;
        int i_cancel = (int)n;
        fds[n++] = (struct pollfd){ .fd = job->cancel_pipe[0], .events = POLLIN };
        int i_out = -1, i_pid = -1;
        if (!eof) {
            i_out = (int)n;
            fds[n++] = (struct pollfd){ .fd = pipefd[0], .events = POLLIN };
        }
        if (pidfd >= 0) {
            i_pid = (int)n;
            fds[n++] = (struct pollfd){ .fd = pidfd, .events = POLLIN };
        }
        int rc = poll(fds, n, (int)wait_ms);
        if (rc < 0) {
            if (errno == EINTR)
                continue;
            err = errno;                       /* cannot supervise: kill + report */
            reason = STOP_CANCEL;
            break;
        }
        if (fds[i_cancel].revents & POLLIN) {
            reason = child_has_exited(pid) ? STOP_EXIT : STOP_CANCEL;
            break;
        }
        if (i_out >= 0 && fds[i_out].revents)
            read_available(pipefd[0], &out, &eof);
        if ((i_pid < 0 || (fds[i_pid].revents & POLLIN)) && child_has_exited(pid)) {
            reason = STOP_EXIT;
            break;
        }
    }

reap:
    /* 1) take what is already in the pipe, 2) kill every remaining member of
     * the group (also after a normal exit: no orphaned `cmd &`), 3) collect the
     * status, 4) read the tail of the output until EOF. */
    read_available(pipefd[0], &out, &eof);
    kill_group(pid);
    {
        pid_t w;
        do {
            w = waitpid(pid, &status, 0);
        } while (w < 0 && errno == EINTR);
        if (w < 0) {
            if (!err)
                err = errno;
        } else {
            have_status = true;
        }
    }
    drain_until_eof(pipefd[0], &out, &eof);

build_result:
    if (have_status)
        classify(status, reason, result);
    else if (reason == STOP_CANCEL && !err)
        result->outcome = EXEC_CANCELLED;      /* cancelled before any process */
    result->elapsed_ms = (long)(now_ms() - start);
    result->output_truncated = out.truncated;
    if (!err) {
        if (!out.data)
            out.data = calloc(1, 1);           /* "no output" is "" and not NULL */
        if (!out.data)
            err = ENOMEM;
    }

cleanup:
    if (pipefd[0] >= 0)
        close(pipefd[0]);
    if (pipefd[1] >= 0)
        close(pipefd[1]);
    if (pidfd >= 0)
        close(pidfd);
    pthread_mutex_lock(&job->lock);
    job->pid = -1;
    job->state = EXEC_STATE_FINISHED;
    pthread_mutex_unlock(&job->lock);
    if (err) {
        free(out.data);
        memset(result, 0, sizeof *result);
        errno = err;
        return -1;
    }
    result->output = out.data;
    result->output_len = out.len;
    return 0;
}

void exec_result_free(exec_result_t *result)
{
    if (!result)
        return;
    free(result->output);
    memset(result, 0, sizeof *result);
}

void exec_job_free(exec_job_t *job)
{
    if (!job)
        return;
    if (job->cancel_pipe[0] >= 0)
        close(job->cancel_pipe[0]);
    if (job->cancel_pipe[1] >= 0)
        close(job->cancel_pipe[1]);
    pthread_mutex_destroy(&job->lock);
    free(job->command);
    free(job);
}
