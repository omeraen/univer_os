// Person 1: Implement message encoding, decoding, and TCP framing.

#ifndef _POSIX_C_SOURCE
#define _POSIX_C_SOURCE 200809L
#endif

#include "protocol.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <netdb.h>
#include <poll.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

long long monotonic_millis(void)
{
    struct timespec now;

    if (clock_gettime(CLOCK_MONOTONIC, &now) < 0)
        return -1;
    return (long long)now.tv_sec * 1000 + now.tv_nsec / 1000000;
}

static long long make_deadline(int timeout_ms)
{
    long long now;

    if (timeout_ms < 0) {
        errno = EINVAL;
        return -1;
    }
    now = monotonic_millis();
    return now < 0 ? -1 : now + timeout_ms;
}

static int remaining_time(long long deadline)
{
    long long now = monotonic_millis();
    long long remaining;

    if (now < 0)
        return -1;
    remaining = deadline - now;
    if (remaining <= 0) {
        errno = ETIMEDOUT;
        return -1;
    }
    return remaining > INT_MAX ? INT_MAX : (int)remaining;
}

static int await_socket(int fd, short events, long long deadline)
{
    struct pollfd descriptor = { .fd = fd, .events = events };

    for (;;) {
        int remaining = remaining_time(deadline);
        int result;

        if (remaining < 0)
            return -1;
        result = poll(&descriptor, 1, remaining);
        if (result > 0) {
            if (descriptor.revents & POLLNVAL) {
                errno = EBADF;
                return -1;
            }
            /* Let send/recv expose errors and EOF, including POLLHUP. */
            return 0;
        }
        if (result == 0) {
            errno = ETIMEDOUT;
            return -1;
        }
        if (errno != EINTR)
            return -1;
    }
}

static int close_on_exec(int fd)
{
    int flags = fcntl(fd, F_GETFD);

    return flags < 0 ? -1 : fcntl(fd, F_SETFD, flags | FD_CLOEXEC);
}

int net_set_nonblocking(int fd)
{
    int flags = fcntl(fd, F_GETFL);

    return flags < 0 ? -1 : fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

int net_listen(const char *port)
{
    struct addrinfo hints;
    struct addrinfo *addresses = NULL;
    struct addrinfo *address;
    int descriptor = -1;
    int saved_error = EADDRNOTAVAIL;

    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE | AI_NUMERICSERV;
    if (getaddrinfo(NULL, port, &hints, &addresses) != 0) {
        errno = EINVAL;
        return -1;
    }
    for (address = addresses; address; address = address->ai_next) {
        int enabled = 1;

        descriptor = socket(address->ai_family, address->ai_socktype,
                            address->ai_protocol);
        if (descriptor < 0) {
            saved_error = errno;
            continue;
        }
        if (close_on_exec(descriptor) == 0 &&
            setsockopt(descriptor, SOL_SOCKET, SO_REUSEADDR,
                       &enabled, sizeof(enabled)) == 0 &&
            bind(descriptor, address->ai_addr, address->ai_addrlen) == 0 &&
            listen(descriptor, 128) == 0)
            break;
        saved_error = errno;
        close(descriptor);
        descriptor = -1;
    }
    freeaddrinfo(addresses);
    if (descriptor < 0)
        errno = saved_error;
    return descriptor;
}

int net_connect(const char *host, const char *port, int timeout_ms)
{
    struct addrinfo hints;
    struct addrinfo *addresses = NULL;
    struct addrinfo *address;
    long long deadline = make_deadline(timeout_ms);
    int descriptor = -1;
    int saved_error = ECONNREFUSED;

    if (deadline < 0)
        return -1;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_NUMERICSERV;
    if (getaddrinfo(host, port, &hints, &addresses) != 0) {
        errno = EHOSTUNREACH;
        return -1;
    }
    for (address = addresses; address; address = address->ai_next) {
        int flags;
        int result;

        if (remaining_time(deadline) < 0) {
            saved_error = errno;
            break;
        }
        descriptor = socket(address->ai_family, address->ai_socktype,
                            address->ai_protocol);
        if (descriptor < 0) {
            saved_error = errno;
            continue;
        }
        flags = fcntl(descriptor, F_GETFL);
        if (flags < 0 || close_on_exec(descriptor) < 0 ||
            fcntl(descriptor, F_SETFL, flags | O_NONBLOCK) < 0) {
            saved_error = errno;
            close(descriptor);
            descriptor = -1;
            continue;
        }
        result = connect(descriptor, address->ai_addr, address->ai_addrlen);
        if (result < 0 && errno == EINPROGRESS) {
            if (await_socket(descriptor, POLLOUT, deadline) == 0) {
                int socket_error = 0;
                socklen_t length = sizeof(socket_error);

                if (getsockopt(descriptor, SOL_SOCKET, SO_ERROR,
                               &socket_error, &length) == 0) {
                    if (socket_error == 0)
                        result = 0;
                    else
                        errno = socket_error;
                }
            }
        }
        if (result == 0 && fcntl(descriptor, F_SETFL, flags) == 0)
            break;
        saved_error = errno;
        close(descriptor);
        descriptor = -1;
    }
    freeaddrinfo(addresses);
    if (descriptor < 0)
        errno = saved_error;
    return descriptor;
}

int net_write_all(int fd, const void *buffer, size_t length, int timeout_ms)
{
    const unsigned char *bytes = buffer;
    long long deadline = make_deadline(timeout_ms);
    size_t sent = 0;

    if (deadline < 0)
        return -1;
    while (sent < length) {
        ssize_t count;

        if (remaining_time(deadline) < 0)
            return -1;
        count = send(fd, bytes + sent, length - sent,
                     MSG_DONTWAIT | MSG_NOSIGNAL);
        if (count > 0) {
            sent += (size_t)count;
            continue;
        }
        if (count == 0) {
            errno = EPIPE;
            return -1;
        }
        if (errno == EINTR)
            continue;
        if (errno != EAGAIN && errno != EWOULDBLOCK)
            return -1;
        if (await_socket(fd, POLLOUT, deadline) < 0)
            return -1;
    }
    return 0;
}

int net_read_exact(int fd, void *buffer, size_t length, int timeout_ms)
{
    unsigned char *bytes = buffer;
    long long deadline = make_deadline(timeout_ms);
    size_t received = 0;

    if (deadline < 0)
        return -1;
    while (received < length) {
        ssize_t count;

        if (remaining_time(deadline) < 0)
            return -1;
        count = recv(fd, bytes + received, length - received, MSG_DONTWAIT);
        if (count > 0) {
            received += (size_t)count;
            continue;
        }
        if (count == 0) {
            errno = ECONNRESET;
            return -1;
        }
        if (errno == EINTR)
            continue;
        if (errno != EAGAIN && errno != EWOULDBLOCK)
            return -1;
        if (await_socket(fd, POLLIN, deadline) < 0)
            return -1;
    }
    return 0;
}

ssize_t net_read_line(int fd, char *buffer, size_t capacity, int timeout_ms)
{
    long long deadline = make_deadline(timeout_ms);
    size_t used = 0;

    if (!buffer || capacity == 0) {
        errno = EINVAL;
        return -1;
    }
    buffer[0] = '\0';
    if (deadline < 0)
        return -1;
    for (;;) {
        unsigned char byte;
        ssize_t count;

        if (remaining_time(deadline) < 0)
            return -1;
        count = recv(fd, &byte, 1, MSG_DONTWAIT);
        if (count == 1) {
            if (byte == '\n') {
                buffer[used] = '\0';
                return (ssize_t)used;
            }
            if (byte == '\0') {
                errno = EPROTO;
                return -1;
            }
            if (used + 1 >= capacity) {
                errno = EMSGSIZE;
                return -1;
            }
            buffer[used++] = (char)byte;
            continue;
        }
        if (count == 0) {
            errno = ECONNRESET;
            return -1;
        }
        if (errno == EINTR)
            continue;
        if (errno != EAGAIN && errno != EWOULDBLOCK)
            return -1;
        if (await_socket(fd, POLLIN, deadline) < 0)
            return -1;
    }
}

char *hex_encode(const unsigned char *data, size_t length)
{
    static const char digits[] = "0123456789abcdef";
    char *encoded;
    size_t index;

    if ((!data && length != 0) || length > (SIZE_MAX - 1) / 2) {
        errno = EINVAL;
        return NULL;
    }
    if (length == 0) {
        encoded = malloc(2);
        if (encoded)
            memcpy(encoded, "-", 2);
        return encoded;
    }
    encoded = malloc(length * 2 + 1);
    if (!encoded)
        return NULL;
    for (index = 0; index < length; ++index) {
        encoded[index * 2] = digits[data[index] >> 4];
        encoded[index * 2 + 1] = digits[data[index] & 15];
    }
    encoded[length * 2] = '\0';
    return encoded;
}

static int hex_digit(unsigned char digit)
{
    if (digit >= '0' && digit <= '9')
        return digit - '0';
    if (digit >= 'a' && digit <= 'f')
        return digit - 'a' + 10;
    if (digit >= 'A' && digit <= 'F')
        return digit - 'A' + 10;
    return -1;
}

unsigned char *hex_decode(const char *encoded, size_t *length)
{
    size_t encoded_length;
    size_t index;
    unsigned char *decoded;

    if (!encoded || !length) {
        errno = EINVAL;
        return NULL;
    }
    *length = 0;
    if (strcmp(encoded, "-") == 0)
        return calloc(1, 1);
    encoded_length = strlen(encoded);
    if (encoded_length == 0 || encoded_length % 2 != 0) {
        errno = EINVAL;
        return NULL;
    }
    decoded = malloc(encoded_length / 2 + 1);
    if (!decoded)
        return NULL;
    for (index = 0; index < encoded_length / 2; ++index) {
        int high = hex_digit((unsigned char)encoded[index * 2]);
        int low = hex_digit((unsigned char)encoded[index * 2 + 1]);

        if (high < 0 || low < 0) {
            free(decoded);
            errno = EINVAL;
            return NULL;
        }
        decoded[index] = (unsigned char)((high << 4) | low);
    }
    *length = encoded_length / 2;
    decoded[*length] = '\0';
    return decoded;
}

int parse_int_range(const char *text, int minimum, int maximum, int *value)
{
    const char *digit;
    char *end;
    long parsed;

    if (!text || !value || minimum > maximum || !*text) {
        errno = EINVAL;
        return 0;
    }
    digit = text;
    if (*digit == '-' && minimum < 0)
        ++digit;
    if (!*digit) {
        errno = EINVAL;
        return 0;
    }
    for (; *digit; ++digit) {
        if (*digit < '0' || *digit > '9') {
            errno = EINVAL;
            return 0;
        }
    }
    errno = 0;
    parsed = strtol(text, &end, 10);
    if (errno == ERANGE || *end || parsed < minimum || parsed > maximum) {
        errno = EINVAL;
        return 0;
    }
    *value = (int)parsed;
    return 1;
}
