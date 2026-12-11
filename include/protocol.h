#ifndef OS_JOB_RUNNER_PROTOCOL_H
#define OS_JOB_RUNNER_PROTOCOL_H

#include <stddef.h>
#include <stdint.h>

/* LF-delimited control messages plus explicit-length binary payloads. */
int protocol_send_all(int fd, const void *data, size_t length);
int protocol_send_line(int fd, const char *line);
int protocol_read_line(int fd, char *buffer, size_t capacity);
int protocol_read_exact(int fd, void *buffer, size_t length);
int protocol_copy_exact(int input_fd, int output_fd, uint64_t length);

#endif
