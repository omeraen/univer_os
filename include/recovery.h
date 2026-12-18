#ifndef OS_JOB_RUNNER_RECOVERY_H
#define OS_JOB_RUNNER_RECOVERY_H

#include "dispatch.h"

/* Replay into a fresh dispatcher. Incomplete attempts are queued again in
 * submission order. next_id is zero if the counter is exhausted. On error
 * destroy the dispatcher, which may contain partially restored jobs. */
int recovery_replay(const char *journal_path, dispatcher_t *dispatcher,
                    int output_directory_fd, uint64_t *next_id);

#endif
