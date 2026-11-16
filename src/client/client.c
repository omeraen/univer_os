// Person 1: Build the CLI for submitting, checking, cancelling, and fetching jobs.

#include "protocol.h"

#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define CLIENT_IO_TIMEOUT_MS 5000
#define CLIENT_ID_LIMIT 127U

static int usage(void)
{
    fputs("usage: ./client <host> <port> submit \"<command>\" <timeout> [priority]\n"
          "       ./client <host> <port> status|cancel|fetch <id>\n", stderr);
    return 1;
}

static int valid_id(const char *id)
{
    const unsigned char *byte = (const unsigned char *)id;
    size_t length = strlen(id);

    if (length == 0 || length > CLIENT_ID_LIMIT)
        return 0;
    for (; *byte; ++byte) {
        if (*byte <= ' ' || *byte > '~')
            return 0;
    }
    return 1;
}

static int split_fields(char *line, char **fields, size_t capacity)
{
    size_t count = 0;
    char *field = line;

    for (;;) {
        char *separator;

        if (!*field || count == capacity)
            return -1;
        fields[count++] = field;
        separator = strchr(field, '\t');
        if (!separator)
            return (int)count;
        *separator = '\0';
        field = separator + 1;
    }
}

static int protocol_error(void)
{
    fputs("client: invalid or incomplete server response\n", stderr);
    return 1;
}

static int print_state(char **fields, int count)
{
    int code;
    int index;

    if (count < 3)
        return protocol_error();
    if (strcmp(fields[2], "QUEUED") == 0 ||
        strcmp(fields[2], "RUNNING") == 0 ||
        strcmp(fields[2], "CANCELLED") == 0) {
        if (count != 3)
            return protocol_error();
    } else if (strcmp(fields[2], "DONE") == 0) {
        if (count != 4 || !parse_int_range(fields[3], 0, 255, &code))
            return protocol_error();
    } else if (strcmp(fields[2], "KILLED") == 0) {
        if (count == 4 && strcmp(fields[3], "TIMEOUT") == 0) {
            /* The timeout has no signal number in the public CLI. */
        } else if (count == 5 && strcmp(fields[3], "SIGNAL") == 0 &&
                   parse_int_range(fields[4], 1, INT_MAX, &code)) {
            /* Signal numbers are reported rather than mapped to exit codes. */
        } else {
            return protocol_error();
        }
    } else {
        return protocol_error();
    }
    for (index = 1; index < count; ++index)
        printf("%s%s", index == 1 ? "" : " ", fields[index]);
    putchar('\n');
    return ferror(stdout) ? 1 : 0;
}

static int handle_response(int fd, const char *verb, const char *id)
{
    char line[1024];
    char *fields[8];
    int count;

    if (net_read_line(fd, line, sizeof(line), CLIENT_IO_TIMEOUT_MS) < 0)
        return protocol_error();
    count = split_fields(line, fields, sizeof(fields) / sizeof(fields[0]));
    if (count < 2)
        return protocol_error();
    if (strcmp(fields[0], "ERROR") == 0 && count == 2) {
        fprintf(stderr, "client: %s\n", fields[1]);
        return 1;
    }
    if (strcmp(fields[0], "DATA") == 0 && strcmp(verb, "fetch") == 0 &&
        count == 2) {
        unsigned char *output;
        int length;
        int result = 0;

        if (!parse_int_range(fields[1], 0, (int)JOB_OUTPUT_LIMIT, &length))
            return protocol_error();
        output = malloc(length ? (size_t)length : 1);
        if (!output) {
            fputs("client: out of memory\n", stderr);
            return 1;
        }
        if (net_read_exact(fd, output, (size_t)length,
                           CLIENT_IO_TIMEOUT_MS) < 0) {
            result = protocol_error();
        } else if (length &&
                   fwrite(output, 1, (size_t)length, stdout) != (size_t)length) {
            result = 1;
        }
        free(output);
        return result;
    }
    if (strcmp(verb, "submit") == 0) {
        if (strcmp(fields[0], "ID") != 0 || count != 2 || !valid_id(fields[1]))
            return protocol_error();
        printf("%s\n", fields[1]);
        return ferror(stdout) ? 1 : 0;
    }
    if (!id || strcmp(fields[1], id) != 0)
        return protocol_error();
    if (strcmp(fields[0], "UNKNOWN") == 0 && count == 2) {
        printf("%s UNKNOWN\n", id);
        return 2;
    }
    if (strcmp(verb, "status") == 0 && strcmp(fields[0], "STATE") == 0)
        return print_state(fields, count);
    if (strcmp(verb, "cancel") == 0 && count == 2) {
        if (strcmp(fields[0], "CANCELLED") == 0) {
            printf("%s CANCELLED\n", id);
            return ferror(stdout) ? 1 : 0;
        }
        if (strcmp(fields[0], "ALREADY_FINISHED") == 0) {
            printf("%s ALREADY FINISHED\n", id);
            return 1;
        }
    }
    if (strcmp(verb, "fetch") == 0 &&
        strcmp(fields[0], "NOT_FINISHED") == 0 && count == 2) {
        fprintf(stderr, "%s NOT FINISHED\n", id);
        return 1;
    }
    return protocol_error();
}

int main(int argc, char **argv)
{
    const char *verb;
    const char *id = NULL;
    char *request = NULL;
    int port;
    int descriptor;
    int result;

    if (argc < 5 || !*argv[1] ||
        !parse_int_range(argv[2], 1, 65535, &port))
        return usage();
    verb = argv[3];
    if (strcmp(verb, "submit") == 0) {
        int timeout;
        int priority = 0;
        char *command;
        size_t capacity;

        if ((argc != 6 && argc != 7) || strlen(argv[4]) > JOB_COMMAND_LIMIT ||
            !parse_int_range(argv[5], 1, INT_MAX, &timeout) ||
            (argc == 7 && !parse_int_range(argv[6], 0, 9, &priority)))
            return usage();
        command = hex_encode((const unsigned char *)argv[4], strlen(argv[4]));
        if (!command) {
            fputs("client: out of memory\n", stderr);
            return 1;
        }
        capacity = strlen(command) + 64;
        request = malloc(capacity);
        if (request)
            snprintf(request, capacity, "SUBMIT\t%d\t%d\t%s\n",
                     timeout, priority, command);
        free(command);
    } else if (strcmp(verb, "status") == 0 || strcmp(verb, "cancel") == 0 ||
               strcmp(verb, "fetch") == 0) {
        const char *wire_verb;
        size_t capacity;

        if (argc != 5 || !valid_id(argv[4]))
            return usage();
        id = argv[4];
        wire_verb = strcmp(verb, "status") == 0 ? "STATUS" :
                    strcmp(verb, "cancel") == 0 ? "CANCEL" : "FETCH";
        capacity = strlen(id) + 16;
        request = malloc(capacity);
        if (request)
            snprintf(request, capacity, "%s\t%s\n", wire_verb, id);
    } else {
        return usage();
    }
    if (!request) {
        fputs("client: out of memory\n", stderr);
        return 1;
    }
    descriptor = net_connect(argv[1], argv[2], CLIENT_IO_TIMEOUT_MS);
    if (descriptor < 0) {
        fprintf(stderr, "client: cannot connect to %s:%s\n", argv[1], argv[2]);
        free(request);
        return 3;
    }
    if (net_write_all(descriptor, request, strlen(request),
                      CLIENT_IO_TIMEOUT_MS) < 0) {
        fputs("client: could not send request\n", stderr);
        result = 1;
    } else {
        result = handle_response(descriptor, verb, id);
    }
    free(request);
    close(descriptor);
    if (fflush(stdout) == EOF)
        result = 1;
    return result;
}
