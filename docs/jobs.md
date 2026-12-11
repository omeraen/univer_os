# Durability and Recovery — Otabek

The job table (`include/jobs.h`, `src/jobs/jobs.c`) is the authoritative owner
of job IDs, states and outputs. Recovery (`include/recovery.h`,
`src/jobs/recovery.c`) rebuilds it from the journal after a restart. Both use
the supplied `src/journal.h` unchanged.

## Guarantees

- **Journal first.** Every change is appended and `fsync`'ed before it is applied
  in memory. `jobs_submit()` returns only when the record is on disk, so the
  issued ID can be given to the client.
- **Output before final state.** `jobs_finish()` writes `out/<id>.out`
  (temp file, `fsync`, `rename`, directory `fsync`) and only then journals
  `FINISH`. If the output cannot be saved the job stays `RUNNING`.
- **One mutex.** All transitions go through the `jobs_*` functions.
- **IDs never repeat.** IDs are `<prefix><n>` (for example `T12-7`); after a
  restart the counter continues above the highest issued number.

## States

`QUEUED -> RUNNING -> DONE | KILLED | CANCELLED`, with `RUNNING -> QUEUED`
(worker lost) and `QUEUED -> CANCELLED`. The worker's outcome text is stored as
is: `DONE <code>`, `KILLED TIMEOUT`, `KILLED SIGNAL <n>`, `CANCELLED`.

## Journal records

```
SUBMIT <id> <timeout_s> <priority> <command...>
START <id>
REQUEUE <id>
FINISH <id> <output_bytes> <truncated 0|1> <outcome...>
```

## Recovery

`recovery_open()` reads the journal (a torn last line is ignored and cut off),
restores IDs, queued and finished jobs, and puts jobs that were `RUNNING` at the
crash back to `QUEUED`. Replay never writes to the journal, so restarting any
number of times adds no records. `recovery_repopulate()` then feeds the queued
jobs, oldest first, to the dispatcher (`dispatcher_enqueue`).

## Connecting it to the other components

| Where | Call |
| --- | --- |
| server start | `recovery_open("jobs.log", "out", "T<team>-", &jobs, &r)` then `recovery_repopulate(jobs, d, &n)` |
| client `submit` | `jobs_submit(...)`, then `dispatcher_enqueue(d, id, ...)`; answer the client with the ID. Check `jobs_count(QUEUED)+jobs_count(RUNNING)` against the dispatcher's 4,096 limit first |
| job handed to a worker | `jobs_mark_running(jobs, id)` after `dispatcher_next()` |
| worker `FINISH` | `jobs_finish(jobs, id, outcome, output, len, truncated)` **before** `dispatcher_finish()` and before replying `OK FINISH` |
| worker disconnect | `jobs_requeue(jobs, id)` for each job returned by `dispatcher_disconnect()` |
| client `status` / `fetch` | `jobs_get()` / `jobs_fetch_output()` |
| client `cancel` | `jobs_cancel()`; if `needs_worker`, tell the worker, and record `CANCELLED` with `jobs_finish()` |

The worker process runs on another machine, so its captured output (see
`handle_output()` in `src/worker/worker.c`) has to travel to the server over the
protocol before `FINISH` is acknowledged. That message is part of Person 4's
protocol; the server then passes the bytes to `jobs_finish()`.
The dispatcher has no queued-cancel call yet, so a cancelled queued job also
needs removing from the dispatcher by its owner.

## Tests

```sh
./tests/test_jobs.sh                 # SANITIZE=1 adds address + undefined behaviour checks
```

It covers validation, transitions, binary output, output-before-state, crash
recovery (a child process dies without cleanup), torn journal tails, malformed
lines, repopulating the real dispatcher, and 8 threads submitting concurrently.
