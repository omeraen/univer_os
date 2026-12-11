#ifndef OS_JOB_RUNNER_RECOVERY_H
#define OS_JOB_RUNNER_RECOVERY_H

#include "dispatch.h"

/* Replay durable admission/completion records. Incomplete attempts are queued
 * again; their uncommitted output files are removed. */
int recovery_replay(const char *journal_path, dispatcher_t *dispatcher,
                    int output_directory_fd);

#endif
