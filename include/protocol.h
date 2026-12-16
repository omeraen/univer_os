#ifndef OS_JOB_RUNNER_PROTOCOL_H
#define OS_JOB_RUNNER_PROTOCOL_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

enum {
    PROTOCOL_FRAME_MAX = 4096,
    PROTOCOL_COMMAND_MAX = 3968,
    PROTOCOL_JOB_ID_MAX = 64,
    PROTOCOL_PRIORITY_MAX = 9
};

/* Connect to a TCP host and port without terminating the process on failure. */
int protocol_connect(const char *host, int port);

/* LF-delimited control messages plus explicit-length binary payloads. */
int protocol_send_all(int fd, const void *data, size_t length);
int protocol_send_line(int fd, const char *line);
int protocol_send_frame(int fd, const char *format, ...)
    __attribute__((format(printf, 2, 3)));
int protocol_read_line(int fd, char *buffer, size_t capacity);
int protocol_read_exact(int fd, void *buffer, size_t length);
int protocol_copy_exact(int input_fd, int output_fd, uint64_t length);

/* Field validation and parsing helpers. */
bool protocol_parse_uint(const char *text, uint64_t max, uint64_t *out);
bool protocol_valid_job_id(const char *id);
bool protocol_valid_command(const char *command);

/* Client wire request encoders (write LF-terminated frame into buf). */
int protocol_encode_submit(char *buf, size_t capacity,
                           uint64_t timeout_s, uint64_t priority,
                           const char *command);
int protocol_encode_job_verb(char *buf, size_t capacity,
                             const char *verb, const char *job_id);

/* Parsed server response for client requests. */
typedef enum {
    PROTO_REPLY_OK_SUBMIT,
    PROTO_REPLY_STATUS_QUEUED,
    PROTO_REPLY_STATUS_RUNNING,
    PROTO_REPLY_STATUS_FINISHED,
    PROTO_REPLY_OK_CANCELLED,
    PROTO_REPLY_OK_CANCEL_REQUESTED,
    PROTO_REPLY_OUTPUT,
    PROTO_REPLY_ERR_NOT_FOUND,
    PROTO_REPLY_ERR_NOT_READY,
    PROTO_REPLY_ERR_FINISHED,
    PROTO_REPLY_ERR_OTHER,
    PROTO_REPLY_INVALID
} protocol_reply_kind_t;

typedef struct {
    protocol_reply_kind_t kind;
    uint64_t output_length;
    const char *detail;
} protocol_reply_t;

protocol_reply_kind_t protocol_parse_reply(char *line, protocol_reply_t *out);

#endif
