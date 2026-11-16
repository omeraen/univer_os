// Person 4: Define job records, states, and job management interfaces.

#ifndef UNIVER_JOBS_H
#define UNIVER_JOBS_H

#include <stddef.h>

#define JOB_TABLE_LIMIT 4096U
#define JOB_ID_SIZE 64U

typedef enum {
    JOB_QUEUED, JOB_RUNNING, JOB_DONE, JOB_TIMEOUT, JOB_SIGNAL, JOB_CANCELLED
} job_state_t;

typedef struct {
    char id[JOB_ID_SIZE];
    char *command;
    int timeout;
    int priority;
    long long queued_at;
    unsigned long sequence;
    job_state_t state;
    int code;
    int worker;
    int output_ready;
    unsigned char *output;
    size_t output_length;
} job_t;

typedef struct {
    job_t items[JOB_TABLE_LIMIT];
    size_t count;
    unsigned long next_sequence;
} job_table_t;

void jobs_init(job_table_t *table);
void jobs_destroy(job_table_t *table);
job_t *jobs_add(job_table_t *table, const char *command, int timeout,
                int priority, long long now);
job_t *jobs_find(job_table_t *table, const char *id);
void job_set_state(job_t *job, job_state_t state, int code);
void job_assign(job_t *job, int worker);
int job_cancel(job_t *job);
int job_report(job_t *job, job_state_t state, int code,
               const unsigned char *output, size_t length);
void jobs_worker_lost(job_table_t *table, int worker);

/* A newline-terminated, hex-safe snapshot record for future persistence.
 * Deserialization deliberately preserves states; restart recovery is Phase 2.
 */
char *job_serialize(const job_t *job);
int job_deserialize(const char *record, job_t *job);

#endif
