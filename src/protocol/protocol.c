#define _POSIX_C_SOURCE 200809L
#include "protocol.h"

#include <errno.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

int protocol_send_all(int fd, const void *data, size_t length)
{
    const char *p = data;
    while (length) {
        ssize_t n = send(fd, p, length, MSG_NOSIGNAL);
        if (n > 0) { p += n; length -= (size_t)n; }
        else if (n < 0 && errno == EINTR) continue;
        else return -1;
    }
    return 0;
}

int protocol_send_line(int fd, const char *line)
{
    if (!line) { errno = EINVAL; return -1; }
    return protocol_send_all(fd, line, strlen(line));
}

int protocol_read_line(int fd, char *buffer, size_t capacity)
{
    if (!buffer || capacity < 2) { errno = EINVAL; return -1; }
    size_t used = 0;
    while (used + 1 < capacity) {
        char c;
        ssize_t n = read(fd, &c, 1);
        if (n == 0) { buffer[used] = '\0'; return used ? (int)used : 0; }
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (c == '\n') { buffer[used] = '\0'; return (int)(used ? used : 1); }
        if (c == '\0') { errno = EPROTO; return -1; }
        buffer[used++] = c;
    }
    buffer[used] = '\0';
    errno = EMSGSIZE;
    return -1;
}

int protocol_read_exact(int fd, void *buffer, size_t length)
{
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
