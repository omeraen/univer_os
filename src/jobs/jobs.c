// Person 4: Track job states, handle cancellation, and process worker disconnections.

#include "jobs.h"
#include "protocol.h"

#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifndef TEAM_NUMBER
#define TEAM_NUMBER 0
#endif

void jobs_init(job_table_t *table)
{
    memset(table, 0, sizeof(*table));
    table->next_sequence = 1;
}

void jobs_destroy(job_table_t *table)
{
    for (size_t i = 0; i < table->count; ++i) {
        free(table->items[i].command);
        free(table->items[i].output);
    }
    memset(table, 0, sizeof(*table));
}

/* This is the sole writer of state and exit/signal code. */
void job_set_state(job_t *job, job_state_t state, int code)
{
    job->state = state;
    job->code = code;
}

job_t *jobs_add(job_table_t *table, const char *command, int timeout,
                int priority, long long now)
{
    if (table->count >= JOB_TABLE_LIMIT) {
        errno = ENOSPC;
        return NULL;
    }
    char *copy = strdup(command);
    if (!copy)
        return NULL;
    job_t *job = &table->items[table->count++];
    memset(job, 0, sizeof(*job));
    job->sequence = table->next_sequence++;
    snprintf(job->id, sizeof(job->id), "T%d-%lu", TEAM_NUMBER, job->sequence);
    job->command = copy;
    job->timeout = timeout;
    job->priority = priority;
    job->queued_at = now;
    job->worker = -1;
    job_set_state(job, JOB_QUEUED, 0);
    return job;
}

job_t *jobs_find(job_table_t *table, const char *id)
{
    for (size_t i = 0; i < table->count; ++i)
        if (strcmp(table->items[i].id, id) == 0)
            return &table->items[i];
    return NULL;
}

void job_assign(job_t *job, int worker)
{
    job->worker = worker;
    job_set_state(job, JOB_RUNNING, 0);
}

int job_cancel(job_t *job)
{
    if (job->state != JOB_QUEUED && job->state != JOB_RUNNING)
        return 0;
    job_set_state(job, JOB_CANCELLED, 0);
    if (job->worker < 0)
        job->output_ready = 1;
    return 1;
}

int job_report(job_t *job, job_state_t state, int code,
               const unsigned char *output, size_t length)
{
    if (length > JOB_OUTPUT_LIMIT)
        return -1;
    unsigned char *copy = NULL;
    if (length) {
        copy = malloc(length);
        if (!copy)
            return -1;
        memcpy(copy, output, length);
    }
    free(job->output);
    job->output = copy;
    job->output_length = length;
    job->output_ready = 1;
    job->worker = -1;
    if (job->state != JOB_CANCELLED)
        job_set_state(job, state, code);
    return 0;
}

void jobs_worker_lost(job_table_t *table, int worker)
{
    for (size_t i = 0; i < table->count; ++i) {
        job_t *job = &table->items[i];
        if (job->worker == worker) {
            job->worker = -1;
            job->output_ready = 1;
            if (job->state != JOB_CANCELLED)
                job_set_state(job, JOB_SIGNAL, 9);
        }
    }
}

char *job_serialize(const job_t *job)
{
    char *command = hex_encode((const unsigned char *)job->command,
                               strlen(job->command));
    char *output = hex_encode(job->output, job->output_length);
    if (!command || !output) {
        free(command);
        free(output);
        return NULL;
    }
    size_t size = strlen(command) + strlen(output) + JOB_ID_SIZE + 160;
    char *record = malloc(size);
    if (record)
        snprintf(record, size, "%s\t%d\t%d\t%d\t%d\t%d\t%s\t%s\n",
                 job->id, job->timeout, job->priority, (int)job->state,
                 job->code, job->output_ready, command, output);
    free(command);
    free(output);
    return record;
}

int job_deserialize(const char *record, job_t *job)
{
    char *copy = strdup(record);
    if (!copy)
        return -1;
    char *fields[8];
    char *save = NULL;
    size_t count = 0;
    char *token = strtok_r(copy, "\t\n", &save);
    while (token && count < 8) {
        fields[count++] = token;
        token = strtok_r(NULL, "\t\n", &save);
    }
    job_t decoded;
    memset(&decoded, 0, sizeof(decoded));
    decoded.worker = -1;
    int state;
    size_t command_length = 0;
    if (count != 8 || token || strlen(fields[0]) >= JOB_ID_SIZE ||
        !parse_int_range(fields[1], 1, INT_MAX, &decoded.timeout) ||
        !parse_int_range(fields[2], 0, 9, &decoded.priority) ||
        !parse_int_range(fields[3], JOB_QUEUED, JOB_CANCELLED, &state) ||
        !parse_int_range(fields[4], 0, 255, &decoded.code) ||
        !parse_int_range(fields[5], 0, 1, &decoded.output_ready)) {
        free(copy);
        return -1;
    }
    decoded.command = (char *)hex_decode(fields[6], &command_length);
    decoded.output = hex_decode(fields[7], &decoded.output_length);
    if (!decoded.command || !decoded.output || command_length > JOB_COMMAND_LIMIT ||
        decoded.output_length > JOB_OUTPUT_LIMIT ||
        memchr(decoded.command, '\0', command_length)) {
        free(decoded.command);
        free(decoded.output);
        free(copy);
        return -1;
    }
    snprintf(decoded.id, sizeof(decoded.id), "%s", fields[0]);
    int code = decoded.code;
    job_set_state(&decoded, (job_state_t)state, code);
    *job = decoded;
    free(copy);
    return 0;
}
