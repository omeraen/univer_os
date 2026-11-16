// Person 1: Define shared message formats and protocol functions.

#ifndef UNIVER_PROTOCOL_H
#define UNIVER_PROTOCOL_H

#include <stddef.h>
#include <sys/types.h>

#define JOB_COMMAND_LIMIT 8192U
#define JOB_OUTPUT_LIMIT (64U * 1024U)
#define WORKER_SLOT_LIMIT 64
#define PROTOCOL_MAX_LINE (2U * JOB_OUTPUT_LIMIT + 2U * JOB_COMMAND_LIMIT + 1024U)

/* All control messages end in '\n' and use tab-separated fields.
 * Commands and reports encode arbitrary bytes as hexadecimal; '-' means empty.
 *
 * Client -> server:
 *   SUBMIT\ttimeout\tpriority\thex-command
 *   STATUS\tid | CANCEL\tid | FETCH\tid
 * Server -> client (one response, then close):
 *   ID\tid
 *   STATE\tid\tQUEUED|RUNNING|CANCELLED
 *   STATE\tid\tDONE\texit-code
 *   STATE\tid\tKILLED\tTIMEOUT
 *   STATE\tid\tKILLED\tSIGNAL\tsignal-number
 *   CANCELLED\tid | ALREADY_FINISHED\tid | UNKNOWN\tid
 *   NOT_FINISHED\tid | ERROR\tmessage
 *   DATA\tbyte-count\n followed by exactly byte-count unencoded bytes.
 *
 * Worker -> server: HELLO\tK, REPORT\tid\tresult\tcode\thex-output, BYE
 *   result is DONE, TIMEOUT, CANCELLED, or SIGNAL; code is 0 when unused.
 * Server -> worker: WELCOME, JOB\tid\ttimeout\thex-command, STOP\tid
 */

/* File descriptors have close-on-exec set. Connect returns a blocking socket. */
int net_listen(const char *port);
int net_connect(const char *host, const char *port, int timeout_ms);
int net_set_nonblocking(int fd);

/* These helpers use one overall monotonic deadline, including partial I/O.
 * Return 0 on success, -1 on error/EOF. Ignore SIGPIPE on socket writes.
 */
int net_write_all(int fd, const void *buffer, size_t length, int timeout_ms);
int net_read_exact(int fd, void *buffer, size_t length, int timeout_ms);

/* Client-side line reader: bytes excluding '\n', or -1 on error/EOF/overflow.
 * It consumes no bytes after the newline (fetch may contain raw bytes).
 */
ssize_t net_read_line(int fd, char *buffer, size_t capacity, int timeout_ms);

/* Allocated return values belong to the caller. Decode appends a spare NUL. */
char *hex_encode(const unsigned char *data, size_t length);
unsigned char *hex_decode(const char *encoded, size_t *length);
/* Returns 1 on a valid integer in range, 0 otherwise. */
int parse_int_range(const char *text, int minimum, int maximum, int *value);
long long monotonic_millis(void);

#endif
