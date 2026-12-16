#define _POSIX_C_SOURCE 200809L
#include "protocol.h"

#include <errno.h>
#include <netdb.h>
#include <poll.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

static int wait_connect(int fd)
{
    for (;;) {
        struct pollfd pfd = { .fd = fd, .events = POLLOUT };
        int rc = poll(&pfd, 1, -1);
        if (rc < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        int err = 0;
        socklen_t len = sizeof err;
        if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &len) < 0) return -1;
        if (err != 0) { errno = err; return -1; }
        return 0;
    }
}

int protocol_connect(const char *host, int port)
{
    if (!host || !*host || port <= 0 || port > 65535) {
        errno = EINVAL;
        return -1;
    }
    char port_str[16];
    snprintf(port_str, sizeof port_str, "%d", port);

    struct addrinfo hints;
    memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;

    struct addrinfo *res = NULL;
    int gai = getaddrinfo(host, port_str, &hints, &res);
    if (gai != 0) {
        errno = (gai == EAI_SYSTEM && errno != 0) ? errno : EHOSTUNREACH;
        return -1;
    }

    int last_err = ECONNREFUSED;
    int connected_fd = -1;
    for (struct addrinfo *rp = res; rp != NULL; rp = rp->ai_next) {
        int fd = socket(rp->ai_family, rp->ai_socktype, rp->ai_protocol);
        if (fd < 0) {
            last_err = errno;
            continue;
        }
        int rc = connect(fd, rp->ai_addr, rp->ai_addrlen);
        if (rc < 0 && errno == EINTR) rc = wait_connect(fd);
        if (rc == 0) {
            connected_fd = fd;
            break;
        }
        last_err = errno;
        close(fd);
    }

    freeaddrinfo(res);
    if (connected_fd < 0) errno = last_err;
    return connected_fd;
}

int protocol_send_all(int fd, const void *data, size_t length)
{
    if (length == 0) return 0;
    if (!data) { errno = EINVAL; return -1; }
    const char *p = data;
    while (length) {
        ssize_t n = send(fd, p, length, MSG_NOSIGNAL);
        if (n < 0 && errno == ENOTSOCK) n = write(fd, p, length);
        if (n > 0) { p += n; length -= (size_t)n; }
        else if (n < 0 && errno == EINTR) continue;
        else return -1;
    }
    return 0;
}

int protocol_send_line(int fd, const char *line)
{
    if (!line) { errno = EINVAL; return -1; }
    size_t len = strlen(line);
    if (len == 0) { errno = EINVAL; return -1; }

    bool has_nl = (line[len - 1] == '\n');
    size_t body_len = has_nl ? len - 1 : len;
    if (memchr(line, '\n', body_len) || memchr(line, '\r', len)) {
        errno = EINVAL;
        return -1;
    }
    if (body_len >= PROTOCOL_FRAME_MAX) {
        errno = EMSGSIZE;
        return -1;
    }
    if (has_nl) return protocol_send_all(fd, line, len);

    char frame[PROTOCOL_FRAME_MAX];
    memcpy(frame, line, body_len);
    frame[body_len] = '\n';
    return protocol_send_all(fd, frame, body_len + 1);
}

int protocol_send_frame(int fd, const char *format, ...)
{
    if (!format) { errno = EINVAL; return -1; }
    char frame[PROTOCOL_FRAME_MAX + 1];
    va_list args;
    va_start(args, format);
    int n = vsnprintf(frame, sizeof frame, format, args);
    va_end(args);
    if (n < 0) { errno = EINVAL; return -1; }
    if ((size_t)n > PROTOCOL_FRAME_MAX) { errno = EMSGSIZE; return -1; }
    return protocol_send_line(fd, frame);
}

/* Reads byte-by-byte up to '\n' without over-reading, so any binary payload
 * immediately following the header line (e.g. OUTPUT <len>\n<bytes>) stays
 * aligned at the start of the next read on fd. */
int protocol_read_line(int fd, char *buffer, size_t capacity)
{
    if (!buffer || capacity < 2) { errno = EINVAL; return -1; }
    size_t used = 0;
    while (used + 1 < capacity) {
        char c;
        ssize_t n = read(fd, &c, 1);
        if (n == 0) {
            buffer[used] = '\0';
            if (used == 0) return 0;
            errno = ECONNRESET;
            return -1;
        }
        if (n < 0) {
            if (errno == EINTR) continue;
            buffer[used] = '\0';
            return -1;
        }
        if (c == '\n') {
            buffer[used] = '\0';
            return (int)(used ? used : 1);
        }
        if (c == '\0') {
            buffer[used] = '\0';
            errno = EPROTO;
            return -1;
        }
        buffer[used++] = c;
    }
    buffer[used] = '\0';
    errno = EMSGSIZE;
    return -1;
}

int protocol_read_exact(int fd, void *buffer, size_t length)
{
    if (length == 0) return 0;
    if (!buffer) { errno = EINVAL; return -1; }
    char *p = buffer;
    while (length) {
        ssize_t n = read(fd, p, length);
        if (n > 0) { p += n; length -= (size_t)n; }
        else if (n == 0) { errno = ECONNRESET; return -1; }
        else if (errno != EINTR) return -1;
    }
    return 0;
}

int protocol_copy_exact(int input_fd, int output_fd, uint64_t length)
{
    char buffer[65536];
    while (length) {
        size_t want = sizeof buffer;
        if (length < (uint64_t)want) want = (size_t)length;
        ssize_t n = read(input_fd, buffer, want);
        if (n == 0) { errno = ECONNRESET; return -1; }
        if (n < 0) { if (errno == EINTR) continue; return -1; }
        size_t written = 0;
        while (written < (size_t)n) {
            ssize_t m = write(output_fd, buffer + written, (size_t)n - written);
            if (m > 0) written += (size_t)m;
            else if (m < 0 && errno == EINTR) continue;
            else return -1;
        }
        length -= (uint64_t)n;
    }
    return 0;
}

bool protocol_parse_uint(const char *text, uint64_t max, uint64_t *out)
{
    if (!text || !*text || !out) return false;
    uint64_t value = 0;
    for (const char *p = text; *p; ++p) {
        if (*p < '0' || *p > '9') return false;
        unsigned digit = (unsigned)(*p - '0');
        if (value > max / 10 || (value == max / 10 && digit > max % 10)) return false;
        value = value * 10 + digit;
    }
    *out = value;
    return true;
}

bool protocol_valid_job_id(const char *id)
{
    if (!id || !*id) return false;
    size_t len = strlen(id);
    if (len >= PROTOCOL_JOB_ID_MAX) return false;
    for (size_t i = 0; i < len; ++i) {
        unsigned char c = (unsigned char)id[i];
        if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
              (c >= '0' && c <= '9') || c == '-' || c == '_'))
            return false;
    }
    return true;
}

bool protocol_valid_command(const char *command)
{
    if (!command || !*command) return false;
    size_t len = strlen(command);
    if (len > PROTOCOL_COMMAND_MAX) return false;
    return strpbrk(command, "\r\n") == NULL;
}

int protocol_encode_submit(char *buf, size_t capacity,
                           uint64_t timeout_s, uint64_t priority,
                           const char *command)
{
    if (!buf || timeout_s == 0 || priority > PROTOCOL_PRIORITY_MAX ||
        !protocol_valid_command(command)) {
        errno = EINVAL;
        return -1;
    }
    int n = snprintf(buf, capacity, "SUBMIT %llu %llu %s\n",
                     (unsigned long long)timeout_s,
                     (unsigned long long)priority,
                     command);
    if (n < 0 || (size_t)n >= capacity) {
        errno = EMSGSIZE;
        return -1;
    }
    return n;
}

int protocol_encode_job_verb(char *buf, size_t capacity,
                             const char *verb, const char *job_id)
{
    if (!buf || !verb || !*verb || !protocol_valid_job_id(job_id)) {
        errno = EINVAL;
        return -1;
    }
    int n = snprintf(buf, capacity, "%s %s\n", verb, job_id);
    if (n < 0 || (size_t)n >= capacity) {
        errno = EMSGSIZE;
        return -1;
    }
    return n;
}

protocol_reply_kind_t protocol_parse_reply(char *line, protocol_reply_t *out)
{
    protocol_reply_t parsed = { .kind = PROTO_REPLY_INVALID, .output_length = 0, .detail = "" };
    if (!line || !*line) {
        if (out) *out = parsed;
        return parsed.kind;
    }

    if (strncmp(line, "OK SUBMIT ", 10) == 0 && protocol_valid_job_id(line + 10)) {
        parsed.kind = PROTO_REPLY_OK_SUBMIT;
        parsed.detail = line + 10;
    } else if (strcmp(line, "STATUS QUEUED") == 0) {
        parsed.kind = PROTO_REPLY_STATUS_QUEUED;
    } else if (strcmp(line, "STATUS RUNNING") == 0) {
        parsed.kind = PROTO_REPLY_STATUS_RUNNING;
    } else if (strncmp(line, "STATUS FINISHED ", 16) == 0 && line[16] != '\0') {
        parsed.kind = PROTO_REPLY_STATUS_FINISHED;
        parsed.detail = line + 16;
    } else if (strcmp(line, "OK CANCELLED") == 0) {
        parsed.kind = PROTO_REPLY_OK_CANCELLED;
    } else if (strcmp(line, "OK CANCEL REQUESTED") == 0) {
        parsed.kind = PROTO_REPLY_OK_CANCEL_REQUESTED;
    } else if (strncmp(line, "OUTPUT ", 7) == 0 &&
               protocol_parse_uint(line + 7, UINT64_MAX, &parsed.output_length)) {
        parsed.kind = PROTO_REPLY_OUTPUT;
    } else if (strcmp(line, "ERR NOT FOUND") == 0) {
        parsed.kind = PROTO_REPLY_ERR_NOT_FOUND;
    } else if (strcmp(line, "ERR NOT READY") == 0) {
        parsed.kind = PROTO_REPLY_ERR_NOT_READY;
    } else if (strcmp(line, "ERR FINISHED") == 0) {
        parsed.kind = PROTO_REPLY_ERR_FINISHED;
    } else if (strcmp(line, "ERR") == 0) {
        parsed.kind = PROTO_REPLY_ERR_OTHER;
        parsed.detail = "";
    } else if (strncmp(line, "ERR ", 4) == 0) {
        parsed.kind = PROTO_REPLY_ERR_OTHER;
        parsed.detail = line + 4;
    }

    if (out) *out = parsed;
    return parsed.kind;
}
