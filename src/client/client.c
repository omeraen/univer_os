#define _POSIX_C_SOURCE 200809L
#include "protocol.h"
#include "../net.h"

#include <errno.h>
#include <inttypes.h>
#include <limits.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static bool parse_uint(const char *s, uint64_t max, uint64_t *out)
{
    if (!s || !*s) return false;
    uint64_t value = 0;
    for (; *s; ++s) {
        if (*s < '0' || *s > '9') return false;
        unsigned digit = (unsigned)(*s - '0');
        if (value > max / 10 || (value == max / 10 && digit > max % 10)) return false;
        value = value * 10 + digit;
    }
    *out = value;
    return true;
}

static void usage(FILE *stream, const char *program)
{
    fprintf(stream,
        "Usage:\n"
        "  %s submit <host> <port> <timeout> <priority> <command>\n"
        "  %s status <host> <port> <job-id>\n"
        "  %s cancel <host> <port> <job-id>\n"
        "  %s fetch  <host> <port> <job-id>\n",
        program, program, program, program);
}

static char *join_command(int argc, char **argv, int first)
{
    size_t length = 1;
    for (int i = first; i < argc; ++i) {
        size_t n = strlen(argv[i]);
        if (length > SIZE_MAX - n - 2) { errno = EOVERFLOW; return NULL; }
        length += n + (i + 1 < argc ? 1 : 0);
    }
    char *command = malloc(length);
    if (!command) return NULL;
    command[0] = '\0';
    for (int i = first; i < argc; ++i) {
        if (i > first) strcat(command, " ");
        strcat(command, argv[i]);
    }
    return command;
}

int main(int argc, char **argv)
{
    if (argc < 2 || !strcmp(argv[1], "--help") || !strcmp(argv[1], "-h")) {
        usage(argc < 2 ? stderr : stdout, argv[0]);
        return argc < 2 ? 2 : 0;
    }
    const char *verb = argv[1];
    bool submit = !strcmp(verb, "submit");
    if ((!submit && (strcmp(verb, "status") && strcmp(verb, "cancel") && strcmp(verb, "fetch"))) ||
        (submit && argc < 7) || (!submit && argc != 5)) {
        usage(stderr, argv[0]);
        return 2;
    }
    uint64_t port, timeout = 0, priority = 0;
    if (!parse_uint(argv[3], 65535, &port) || port == 0) {
        fprintf(stderr, "client: invalid port\n"); return 2;
    }
    if (submit && (!parse_uint(argv[4], UINT_MAX, &timeout) || timeout == 0 ||
                   !parse_uint(argv[5], 9, &priority))) {
        fprintf(stderr, "client: invalid timeout or priority\n"); return 2;
    }
    const char *id = submit ? NULL : argv[4];
    if (id && (!*id || strlen(id) >= 64 || strpbrk(id, " \r\n"))) {
        fprintf(stderr, "client: invalid job ID\n"); return 2;
    }
    char *command = submit ? join_command(argc, argv, 6) : NULL;
    if (submit && (!command || !*command || strlen(command) > 3968 || strpbrk(command, "\r\n"))) {
        fprintf(stderr, "client: invalid command\n"); free(command); return 2;
    }

    int fd = client_connect(argv[2], (int)port);
    char frame[4096];
    int n;
    if (submit)
        n = snprintf(frame, sizeof frame, "SUBMIT %" PRIu64 " %" PRIu64 " %s\n", timeout, priority, command);
    else {
        const char *wire_verb = !strcmp(verb, "status") ? "STATUS" :
                                !strcmp(verb, "cancel") ? "CANCEL" : "FETCH";
        n = snprintf(frame, sizeof frame, "%s %s\n", wire_verb, id);
    }
    free(command);
    if (n < 0 || (size_t)n >= sizeof frame || protocol_send_all(fd, frame, (size_t)n) < 0) {
        perror("client: send"); close(fd); return 1;
    }

    char response[4096];
    int got = protocol_read_line(fd, response, sizeof response);
    if (got <= 0) { fprintf(stderr, "client: server closed without a response\n"); close(fd); return 1; }
    if (!strcmp(verb, "fetch") && !strncmp(response, "OUTPUT ", 7)) {
        uint64_t length;
        if (!parse_uint(response + 7, UINT64_MAX, &length)) {
            fprintf(stderr, "client: malformed output length\n"); close(fd); return 1;
        }
        int rc = protocol_copy_exact(fd, STDOUT_FILENO, length);
        if (rc < 0) perror("client: fetch");
        close(fd);
        return rc < 0 ? 1 : 0;
    }
    puts(response);
    close(fd);
    return strncmp(response, "ERR ", 4) == 0 ? 1 : 0;
}
