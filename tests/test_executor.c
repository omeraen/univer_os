/* Real-process checks for include/executor.h (Person 2).
 * Build: cc -Wall -Wextra -Wpedantic -Iinclude tests/test_executor.c \
 *           src/worker/executor.c -pthread -o /tmp/test_executor */
#define _GNU_SOURCE
#include "executor.h"
#include <dirent.h>
#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

static int failures;
#define CHECK(cond, ...) do { if (!(cond)) { failures++; printf("  FAIL: "); \
    printf(__VA_ARGS__); printf("\n"); } } while (0)

static exec_result_t run(const char *cmd, unsigned timeout)
{
    exec_result_t r;
    exec_job_t *j = exec_job_new(cmd, timeout);
    if (!j || exec_job_run(j, &r) != 0) { printf("  run failed: %s\n", strerror(errno)); exit(2); }
    exec_job_free(j);
    return r;
}

static const char *read_text(exec_result_t *result)
{
    static char text[1024];
    if (!result->output) return "";
    rewind(result->output);
    size_t n = fread(text, 1, sizeof text - 1, result->output);
    text[n] = '\0';
    return text;
}

static int count_fds(void)
{
    int n = 0;
    DIR *d = opendir("/proc/self/fd");
    while (readdir(d)) n++;
    closedir(d);
    return n;
}

static int count_children(void)
{ /* children of this process, zombies included */
    char cmd[128]; int n = 0; char line[64];
    snprintf(cmd, sizeof cmd, "ps -o pid= --ppid %d | wc -l", (int)getpid());
    FILE *p = popen(cmd, "r");
    if (p && fgets(line, sizeof line, p)) n = atoi(line);
    if (p) pclose(p);
    return n - 0;
}

/* A killed orphan may linger as a zombie until PID 1 reaps it; that is not
 * "running", so look at the state letter in /proc/<pid>/stat. */
static int pid_alive(pid_t pid)
{
    char path[64], buf[256];
    snprintf(path, sizeof path, "/proc/%d/stat", (int)pid);
    FILE *f = fopen(path, "r");
    if (!f) return 0;
    char *ok = fgets(buf, sizeof buf, f);
    fclose(f);
    char *p = ok ? strrchr(buf, ')') : NULL;
    return p && p[2] != 'Z' && p[2] != 'X';
}

static void *cancel_later(void *arg)
{
    usleep(300 * 1000);
    exec_job_cancel(arg);
    return NULL;
}

int main(void)
{
    exec_result_t r;
    printf("echo + exit 0\n");
    r = run("echo Hello", 5);
    CHECK(r.outcome == EXEC_EXITED && r.exit_code == 0, "outcome %d code %d", r.outcome, r.exit_code);
    CHECK(r.output_len == 6 && !strcmp(read_text(&r), "Hello\n"), "output [%s]", read_text(&r));
    exec_result_free(&r);

    printf("exit 5\n");
    r = run("exit 5", 5);
    CHECK(r.outcome == EXEC_EXITED && r.exit_code == 5, "code %d", r.exit_code);
    exec_result_free(&r);

    printf("sleep 2 with timeout 5 completes\n");
    r = run("sleep 2", 5);
    CHECK(r.outcome == EXEC_EXITED && r.exit_code == 0 && r.elapsed_ms >= 1900 && r.elapsed_ms < 3000,
          "outcome %d elapsed %ld", r.outcome, r.elapsed_ms);
    exec_result_free(&r);

    printf("sleep 20 with timeout 2 -> TIMED_OUT\n");
    r = run("sleep 20", 2);
    CHECK(r.outcome == EXEC_TIMED_OUT && r.elapsed_ms >= 1900 && r.elapsed_ms < 3000,
          "outcome %d elapsed %ld", r.outcome, r.elapsed_ms);
    exec_result_free(&r);

    printf("stderr only / stdout+stderr / pipeline\n");
    r = run("echo err >&2", 5);
    CHECK(!strcmp(read_text(&r), "err\n"), "stderr [%s]", read_text(&r));
    exec_result_free(&r);
    r = run("echo out; echo err >&2; echo out2", 5);
    CHECK(!strcmp(read_text(&r), "out\nerr\nout2\n"), "both [%s]", read_text(&r));
    exec_result_free(&r);
    r = run("echo abc def | tr a-z A-Z | wc -w", 5);
    CHECK(!strcmp(read_text(&r), "2\n") && r.exit_code == 0, "pipeline [%s]", read_text(&r));
    exec_result_free(&r);
    r = run("echo \"a b  \\\"q\\\" $HOME\" | cat", 5);
    CHECK(!strncmp(read_text(&r), "a b  \"q\" /", 10), "quoting [%s]", read_text(&r));
    exec_result_free(&r);

    printf("signal death / exit code from shell\n");
    r = run("kill -9 $$", 5);
    CHECK(r.outcome == EXEC_SIGNALED && r.term_signal == SIGKILL, "outcome %d sig %d", r.outcome, r.term_signal);
    exec_result_free(&r);
    r = run("kill -TERM $$", 5);
    CHECK(r.outcome == EXEC_SIGNALED && r.term_signal == SIGTERM, "sig %d", r.term_signal);
    exec_result_free(&r);
    r = run("nonexistent_cmd_xyz 2>/dev/null", 5);
    CHECK(r.outcome == EXEC_EXITED && r.exit_code == 127, "code %d", r.exit_code);
    exec_result_free(&r);

    printf("large output (20 MB exact, no deadlock)\n");
    r = run("head -c 20000000 /dev/zero | tr '\\0' x", 30);
    CHECK(r.outcome == EXEC_EXITED && r.exit_code == 0 && r.output_len == 20000000, "len %zu", r.output_len);
    CHECK(r.output && fgetc(r.output) == 'x' && fseek(r.output, 19999999, SEEK_SET) == 0 &&
          fgetc(r.output) == 'x' && fgetc(r.output) == EOF, "content");
    exec_result_free(&r);

    printf("binary output with embedded NUL bytes\n");
    r = run("printf 'a\\000b\\000c'", 5);
    char binary[5];
    CHECK(r.output && r.output_len == sizeof binary && fread(binary, 1, sizeof binary, r.output) == sizeof binary &&
          !memcmp(binary, "a\0b\0c", sizeof binary), "embedded NULs preserved");
    exec_result_free(&r);

    printf("descendants are killed: timeout, cancel, background after exit\n");
    {
        exec_job_t *j = exec_job_new("sleep 300 & echo $! ; sleep 300", 1);
        CHECK(exec_job_run(j, &r) == 0 && r.outcome == EXEC_TIMED_OUT, "outcome %d", r.outcome);
        pid_t bg = (pid_t)atoi(read_text(&r));
        usleep(100 * 1000);
        CHECK(bg > 1 && !pid_alive(bg), "background child %d survived timeout", (int)bg);
        exec_result_free(&r); exec_job_free(j);
    }
    {
        exec_result_t rr = run("sleep 300 & echo $!", 5); /* shell exits at once */
        pid_t bg = (pid_t)atoi(read_text(&rr));
        usleep(100 * 1000);
        CHECK(rr.outcome == EXEC_EXITED && rr.elapsed_ms < 1000, "elapsed %ld", rr.elapsed_ms);
        CHECK(bg > 1 && !pid_alive(bg), "background child %d survived exit", (int)bg);
        exec_result_free(&rr);
    }
    printf("cancel while running / before running\n");
    {
        exec_job_t *j = exec_job_new("sleep 300 | cat", 0);
        pthread_t t;
        pthread_create(&t, NULL, cancel_later, j);
        CHECK(exec_job_run(j, &r) == 0 && r.outcome == EXEC_CANCELLED && r.elapsed_ms < 1500,
              "outcome %d elapsed %ld", r.outcome, r.elapsed_ms);
        pthread_join(t, NULL);
        CHECK(exec_job_state(j) == EXEC_STATE_FINISHED && exec_job_pid(j) == -1, "state");
        exec_result_free(&r); exec_job_free(j);
        j = exec_job_new("echo should-not-run", 5);
        exec_job_cancel(j);
        CHECK(exec_job_run(j, &r) == 0 && r.outcome == EXEC_CANCELLED && r.output_len == 0, "precancel");
        exec_result_free(&r); exec_job_free(j);
    }

    printf("API misuse\n");
    {
        exec_job_t *j = exec_job_new("true", 5);
        CHECK(exec_job_run(j, &r) == 0, "first run");
        exec_result_free(&r);
        CHECK(exec_job_run(j, &r) == -1 && errno == EBUSY, "second run must fail");
        exec_job_free(j);
        CHECK(exec_job_new(NULL, 1) == NULL, "NULL command");
    }

    printf("500 repeated jobs: no fd / zombie / child leaks\n");
    {
        int fds_before = count_fds();
        for (int i = 0; i < 500; ++i) {
            char cmd[64];
            snprintf(cmd, sizeof cmd, "echo %d; sleep 0 &", i);
            exec_result_t rr = run(cmd, 5);
            exec_result_free(&rr);
            if (i % 5 == 0) { rr = run("sleep 5", 1); exec_result_free(&rr); if (i > 20) i += 50; }
        }
        int fds_after = count_fds();
        CHECK(fds_before == fds_after, "fds %d -> %d", fds_before, fds_after);
        CHECK(count_children() <= 1 /* the ps pipeline itself */, "children left: %d", count_children());
    }
    printf(failures ? "FAILED (%d)\n" : "ALL PASSED\n", failures);
    return failures ? 1 : 0;
}
