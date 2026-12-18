#ifndef OS_JOB_RUNNER_JOBS_H
#define OS_JOB_RUNNER_JOBS_H

#define JOB_ID_PREFIX "T1-"

/* Durable metadata records. Output bytes are stored separately in out/<id>.out. */
int jobs_journal_submit(int journal_fd, const char *id, unsigned timeout_s,
                         unsigned priority, const char *command);
int jobs_journal_finish(int journal_fd, const char *id, const char *outcome);
int jobs_journal_drop(int journal_fd, const char *id);

#endif
