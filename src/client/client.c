#define _POSIX_C_SOURCE 200809L
#include "protocol.h"

#include <errno.h>
#include <inttypes.h>
#include <limits.h>
#include <stdbool.h>
#include <stdio.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

enum {
    EXIT_OK = 0,
    EXIT_FAIL = 1,
    EXIT_USAGE_OR_UNKNOWN = 2,
    EXIT_CONNECT = 3,
    CANCEL_WAIT_MAX_MS = 2000,
    CANCEL_POLL_MS = 15
};

static void usage(FILE *stream, const char *program)
{
    fprintf(stream,
        "Usage:\n"
        "  %s <host> <port> submit \"<command>\" <timeout> [priority]\n"
        "  %s <host> <port> status <job-id>\n"
        "  %s <host> <port> cancel <job-id>\n"
        "  %s <host> <port> fetch  <job-id>\n",
        program, program, program, program);
}

static void sleep_ms(unsigned ms)
{
    struct timespec req = {
        .tv_sec = ms / 1000,
        .tv_nsec = (long)(ms % 1000) * 1000000L
    };
    while (nanosleep(&req, &req) < 0 && errno == EINTR) {
    }
}

static int connect_or_report(const char *host, uint64_t port)
{
    int fd = protocol_connect(host, (int)port);
    if (fd < 0)
        fprintf(stderr, "client: cannot connect to %s:%" PRIu64 "\n", host, port);
    return fd;
}

static int send_and_read_reply(const char *host, uint64_t port,
                               const char *frame, size_t frame_len,
                               char *response, size_t response_cap,
                               protocol_reply_t *reply, int *out_fd)
{
    int fd = connect_or_report(host, port);
    if (fd < 0) return EXIT_CONNECT;

    if (protocol_send_all(fd, frame, frame_len) < 0) {
        perror("client: send");
        close(fd);
        return EXIT_FAIL;
    }

    int got = protocol_read_line(fd, response, response_cap);
    if (got <= 0) {
        fprintf(stderr, "client: server closed without a valid response\n");
        close(fd);
        return EXIT_FAIL;
    }

    protocol_parse_reply(response, reply);
    if (out_fd) *out_fd = fd;
    else close(fd);
    return EXIT_OK;
}

static int run_submit(const char *host, uint64_t port,
                      const char *command, uint64_t timeout, uint64_t priority)
{
    char frame[PROTOCOL_FRAME_MAX];
    int len = protocol_encode_submit(frame, sizeof frame, timeout, priority, command);
    if (len < 0) {
        fprintf(stderr, "client: invalid submit request\n");
        return EXIT_USAGE_OR_UNKNOWN;
    }

    char response[PROTOCOL_FRAME_MAX];
    protocol_reply_t reply;
    int rc = send_and_read_reply(host, port, frame, (size_t)len,
                                 response, sizeof response, &reply, NULL);
    if (rc != EXIT_OK) return rc;

    if (reply.kind == PROTO_REPLY_OK_SUBMIT) {
        printf("%s\n", reply.detail);
        return EXIT_OK;
    }

    fprintf(stderr, "client: submit failed: %s\n", response);
    return EXIT_FAIL;
}

static int run_status(const char *host, uint64_t port, const char *job_id)
{
    char frame[PROTOCOL_FRAME_MAX];
    int len = protocol_encode_job_verb(frame, sizeof frame, "STATUS", job_id);
    if (len < 0) {
        fprintf(stderr, "client: invalid job ID\n");
        return EXIT_USAGE_OR_UNKNOWN;
    }

    char response[PROTOCOL_FRAME_MAX];
    protocol_reply_t reply;
    int rc = send_and_read_reply(host, port, frame, (size_t)len,
                                 response, sizeof response, &reply, NULL);
    if (rc != EXIT_OK) return rc;

    switch (reply.kind) {
    case PROTO_REPLY_STATUS_QUEUED:
        printf("%s QUEUED\n", job_id);
        return EXIT_OK;
    case PROTO_REPLY_STATUS_RUNNING:
        printf("%s RUNNING\n", job_id);
        return EXIT_OK;
    case PROTO_REPLY_STATUS_FINISHED:
        printf("%s %s\n", job_id, reply.detail);
        return EXIT_OK;
    case PROTO_REPLY_ERR_NOT_FOUND:
        printf("%s UNKNOWN\n", job_id);
        return EXIT_USAGE_OR_UNKNOWN;
    default:
        fprintf(stderr, "client: status failed: %s\n", response);
        return EXIT_FAIL;
    }
}

static int wait_for_cancel_completion(const char *host, uint64_t port, const char *job_id)
{
    char status_frame[PROTOCOL_FRAME_MAX];
    char cancel_frame[PROTOCOL_FRAME_MAX];
    int status_len = protocol_encode_job_verb(status_frame, sizeof status_frame, "STATUS", job_id);
    int cancel_len = protocol_encode_job_verb(cancel_frame, sizeof cancel_frame, "CANCEL", job_id);
    if (status_len < 0 || cancel_len < 0) return EXIT_USAGE_OR_UNKNOWN;

    for (unsigned elapsed = 0; elapsed < CANCEL_WAIT_MAX_MS; elapsed += CANCEL_POLL_MS) {
        sleep_ms(CANCEL_POLL_MS);

        char response[PROTOCOL_FRAME_MAX];
        protocol_reply_t reply;
        int rc = send_and_read_reply(host, port, status_frame, (size_t)status_len,
                                     response, sizeof response, &reply, NULL);
        if (rc != EXIT_OK) return rc;

        if (reply.kind == PROTO_REPLY_STATUS_FINISHED) {
            if (strcmp(reply.detail, "CANCELLED") == 0) {
                printf("%s CANCELLED\n", job_id);
                return EXIT_OK;
            }
            printf("%s ALREADY FINISHED\n", job_id);
            return EXIT_FAIL;
        }
        if (reply.kind == PROTO_REPLY_ERR_NOT_FOUND) {
            printf("%s UNKNOWN\n", job_id);
            return EXIT_USAGE_OR_UNKNOWN;
        }
        if (reply.kind == PROTO_REPLY_STATUS_QUEUED) {
            rc = send_and_read_reply(host, port, cancel_frame, (size_t)cancel_len,
                                     response, sizeof response, &reply, NULL);
            if (rc != EXIT_OK) return rc;
            if (reply.kind == PROTO_REPLY_OK_CANCELLED) {
                printf("%s CANCELLED\n", job_id);
                return EXIT_OK;
            }
            if (reply.kind == PROTO_REPLY_ERR_FINISHED) {
                printf("%s ALREADY FINISHED\n", job_id);
                return EXIT_FAIL;
            }
            if (reply.kind == PROTO_REPLY_ERR_NOT_FOUND) {
                printf("%s UNKNOWN\n", job_id);
                return EXIT_USAGE_OR_UNKNOWN;
            }
        }
    }

    printf("%s CANCELLED\n", job_id);
    return EXIT_OK;
}

static int run_cancel(const char *host, uint64_t port, const char *job_id)
{
    char frame[PROTOCOL_FRAME_MAX];
    int len = protocol_encode_job_verb(frame, sizeof frame, "CANCEL", job_id);
    if (len < 0) {
        fprintf(stderr, "client: invalid job ID\n");
        return EXIT_USAGE_OR_UNKNOWN;
    }

    char response[PROTOCOL_FRAME_MAX];
    protocol_reply_t reply;
    int rc = send_and_read_reply(host, port, frame, (size_t)len,
                                 response, sizeof response, &reply, NULL);
    if (rc != EXIT_OK) return rc;

    switch (reply.kind) {
    case PROTO_REPLY_OK_CANCELLED:
        printf("%s CANCELLED\n", job_id);
        return EXIT_OK;
    case PROTO_REPLY_OK_CANCEL_REQUESTED:
        return wait_for_cancel_completion(host, port, job_id);
    case PROTO_REPLY_ERR_FINISHED:
        printf("%s ALREADY FINISHED\n", job_id);
        return EXIT_FAIL;
    case PROTO_REPLY_ERR_NOT_FOUND:
        printf("%s UNKNOWN\n", job_id);
        return EXIT_USAGE_OR_UNKNOWN;
    default:
        fprintf(stderr, "client: cancel failed: %s\n", response);
        return EXIT_FAIL;
    }
}

static int run_fetch(const char *host, uint64_t port, const char *job_id)
{
    char frame[PROTOCOL_FRAME_MAX];
    int len = protocol_encode_job_verb(frame, sizeof frame, "FETCH", job_id);
    if (len < 0) {
        fprintf(stderr, "client: invalid job ID\n");
        return EXIT_USAGE_OR_UNKNOWN;
    }

    char response[PROTOCOL_FRAME_MAX];
    protocol_reply_t reply;
    int fd = -1;
    int rc = send_and_read_reply(host, port, frame, (size_t)len,
                                 response, sizeof response, &reply, &fd);
    if (rc != EXIT_OK) return rc;

    int exit_code = EXIT_FAIL;
    switch (reply.kind) {
    case PROTO_REPLY_OUTPUT:
        if (protocol_copy_exact(fd, STDOUT_FILENO, reply.output_length) < 0) {
            perror("client: fetch");
            exit_code = EXIT_FAIL;
        } else {
            exit_code = EXIT_OK;
        }
        break;
    case PROTO_REPLY_ERR_NOT_READY:
        fprintf(stderr, "%s NOT FINISHED\n", job_id);
        exit_code = EXIT_FAIL;
        break;
    case PROTO_REPLY_ERR_NOT_FOUND:
        printf("%s UNKNOWN\n", job_id);
        exit_code = EXIT_USAGE_OR_UNKNOWN;
        break;
    default:
        fprintf(stderr, "client: fetch failed: %s\n", response);
        exit_code = EXIT_FAIL;
        break;
    }
    close(fd);
    return exit_code;
}

int main(int argc, char **argv)
{
    if (argc < 2) {
        usage(stderr, argv[0]);
        return EXIT_USAGE_OR_UNKNOWN;
    }
    if (!strcmp(argv[1], "--help") || !strcmp(argv[1], "-h")) {
        usage(stdout, argv[0]);
        return EXIT_OK;
    }
    if (argc < 5 || !argv[1][0]) {
        usage(stderr, argv[0]);
        return EXIT_USAGE_OR_UNKNOWN;
    }

    const char *host = argv[1];
    uint64_t port = 0;
    if (!protocol_parse_uint(argv[2], 65535, &port) || port == 0) {
        fprintf(stderr, "client: invalid port\n");
        return EXIT_USAGE_OR_UNKNOWN;
    }

    const char *verb = argv[3];
    if (!strcmp(verb, "submit")) {
        if (argc != 6 && argc != 7) {
            usage(stderr, argv[0]);
            return EXIT_USAGE_OR_UNKNOWN;
        }
        const char *command = argv[4];
        if (!protocol_valid_command(command)) {
            fprintf(stderr, "client: invalid command\n");
            return EXIT_USAGE_OR_UNKNOWN;
        }
        uint64_t timeout = 0;
        uint64_t priority = 0;
        if (!protocol_parse_uint(argv[5], UINT_MAX, &timeout) || timeout == 0) {
            fprintf(stderr, "client: invalid timeout\n");
            return EXIT_USAGE_OR_UNKNOWN;
        }
        if (argc == 7 && !protocol_parse_uint(argv[6], PROTOCOL_PRIORITY_MAX, &priority)) {
            fprintf(stderr, "client: invalid priority\n");
            return EXIT_USAGE_OR_UNKNOWN;
        }
        return run_submit(host, port, command, timeout, priority);
    }

    if (argc != 5) {
        usage(stderr, argv[0]);
        return EXIT_USAGE_OR_UNKNOWN;
    }
    const char *job_id = argv[4];
    if (!protocol_valid_job_id(job_id)) {
        fprintf(stderr, "client: invalid job ID\n");
        return EXIT_USAGE_OR_UNKNOWN;
    }

    if (!strcmp(verb, "status")) return run_status(host, port, job_id);
    if (!strcmp(verb, "cancel")) return run_cancel(host, port, job_id);
    if (!strcmp(verb, "fetch")) return run_fetch(host, port, job_id);

    usage(stderr, argv[0]);
    return EXIT_USAGE_OR_UNKNOWN;
}
