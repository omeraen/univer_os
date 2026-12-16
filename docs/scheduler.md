# Distributed Job Runner — server, scheduler, and wire protocol

## Components

- `src/server.c`: nonblocking IPv4 TCP listener, client protocol, worker
  registration, dispatch loop, cancellation forwarding, output storage, and
  journal/recovery integration.
- `src/scheduler/scheduler.c`: priority queue, aging, FIFO tie-breaking,
  capacity reservations, and queued cancellation.
- `src/scheduler/dispatch.c`: job IDs, worker registrations, exact OFFER sets,
  per-worker slots, attempt tickets, status, cancellation state, and reconnect
  handling.
- `src/worker/worker.c`: Worker CLI, offer registration and local validation,
  task threads, request/reply serialization, cancellation, and graceful exit.
- `src/worker/executor.c`: `/bin/sh -c` execution in a dedicated process group,
  timeout, SIGKILL cancellation, child reaping, and combined output capture.
- `src/jobs/` and `src/protocol/`: durable metadata/recovery and client-side
  byte-exact stream helpers.

## Start-up and CLI

```sh
./server 5000
./worker 192.0.2.10 5000       # K defaults to 1
./worker 192.0.2.10 5000 4    # at most 4 concurrent jobs
```

Worker accepts `./worker <host> <port> [K]`; valid port range is 1–65535 and
valid K range is 1–256. `--help` displays usage. Worker loads up to 128 exact
command strings from `worker.offers`, or from the path in
`UNIVER_OS_OFFERS_FILE`. Every offer is sent to the server during registration.
Each `JOB` is then checked locally with an exact string comparison. A job that
does not match is rejected with `REQUEUE <id> <ticket>`; it is not executed.

The server binds all IPv4 addresses by default. `UNIVER_OS_BIND_ADDR` can
restrict the bind address. Port `0` asks the OS for an available port and the
server prints the selected port. `UNIVER_OS_JOURNAL` and
`UNIVER_OS_OUTPUT_DIR` select the journal and result directory; defaults are
`jobs.log` and `out/`.

## Client commands

```sh
./client <host> <port> submit "<command>" <timeout-seconds> [priority-0..9]
./client <host> <port> status <job-id>
./client <host> <port> cancel <job-id>
./client <host> <port> fetch  <job-id>
```

Commands submitted by the client must exactly match an OFFER from at least one
connected worker. A submitted command is journaled before it is admitted to
the dispatch queue and before the client receives `OK SUBMIT <id>`. `QUEUE`
is retained only as a loopback test handoff with caller-provided IDs.

## Wire protocol

Frames are newline-terminated UTF-8/ASCII headers (up to 4,095 bytes before LF).
`OUTPUT` is the one binary payload: its header is followed by exactly the
specified number of raw bytes. NUL bytes and embedded newlines in the payload
have no framing meaning.

### Worker to server

| Message | Meaning | Response |
| --- | --- | --- |
| `WORKER <K>` | Register worker capacity | `OK WORKER` |
| `OFFER <exact command>` | Register one supported command | `OK OFFER` |
| `OUTPUT <id> <ticket> <byte-count>\n<bytes>` | Transfer captured output for this attempt | `OK OUTPUT` |
| `FINISH <id> <ticket> <outcome>` | Commit terminal result and release slot | `OK FINISH` |
| `REQUEUE <id> <ticket>` | Reject an assignment and release its reservation | `OK REQUEUE` |

Allowed terminal outcomes include `DONE <exit-code>`, `CANCELLED`,
`KILLED TIMEOUT`, and `KILLED SIGNAL <number>`. The server validates that the
worker owns the current ID/ticket. An old ticket or a different worker cannot
finish or requeue an assignment.

### Server to worker

| Message | Meaning |
| --- | --- |
| `JOB <id> <ticket> <timeout> <base-priority> <command>` | Assignment of one attempt |
| `CANCEL <id> <ticket>` | Stop the matching active attempt |

The server never relies solely on a job ID to identify a running attempt: the
monotonically assigned ticket must also match. Worker maps active executor
objects by both values. Queued jobs can be cancelled at the server. For a
running job, the server forwards `CANCEL`; Worker calls `exec_job_cancel()` on
the corresponding executor object, which sends SIGKILL to the process group
and reaps the child. The Worker then transfers output and sends FINISH with
`CANCELLED`. Duplicate cancellation requests are idempotently acknowledged
while the first cancellation is in flight; cancellation of terminal jobs is
rejected. If the owning worker disconnects during cancellation, its reservation
is released and the job returns to the queue with a fresh ticket.

### Client to server

| Message | Meaning | Response |
| --- | --- | --- |
| `SUBMIT <timeout> <priority> <command>` | Create a server-ID job | `OK SUBMIT <id>` |
| `STATUS <id>` | Read in-memory/recovered status | `STATUS QUEUED`, `STATUS RUNNING`, or `STATUS FINISHED <outcome>` |
| `CANCEL <id>` | Cancel queued or running job | `OK CANCELLED` or `OK CANCEL REQUESTED` |
| `FETCH <id>` | Fetch a finished result | `OUTPUT <byte-count>\n<bytes>` |

`FETCH` is available only after the job has a terminal status. Client copies
exactly the announced length to standard output, so output may be binary.

## Output commit and crash recovery

Worker captures stdout and stderr through the executor's combined pipe. It
sends `OUTPUT` before `FINISH`; output uses an explicit 64-bit byte count and
may span many TCP reads/writes. The server writes the payload to a temporary
file in the configured output directory, validates ID and ticket, fsyncs it,
and atomically renames it to `<id>.out`. Only after this commit does the server
append the durable FINISH record, mark the job terminal, release the worker
slot, and acknowledge FINISH. The default and maximum retained output size is
256 MiB per job.

The server stores output separately from journal metadata. IDs are restricted
to alphanumeric characters, `-`, and `_`; output files are opened relative to
a pre-opened directory with `O_NOFOLLOW`. Temporary files use the job ID and
attempt ticket and are committed with `renameat`, preventing path traversal and
cross-job filename collisions.

On startup the journal is replayed. Accepted jobs with a FINISH record are
restored as terminal and keep their saved output. Accepted jobs without FINISH
are restored to the queue; an uncommitted output file for such a job is
removed. Abandoned ticket-specific temporary transfer files are cleaned during
startup as well. This covers interrupted assignments and requeues them for
another worker. Journal admission is recorded before acknowledging SUBMIT.

## Worker shutdown

On SIGINT or SIGTERM, Worker stops dispatching new work. Every active executor
is cancelled via `exec_job_cancel()`; this kills the entire process group with
SIGKILL and waits for the child to be reaped. Jobs received but not yet started
are sent back with REQUEUE. For each active job, Worker sends OUTPUT followed
by `FINISH ... KILLED SIGNAL 9` and waits for server acknowledgements. The TCP
connection remains open until all in-flight results are acknowledged. If the
connection is already lost, Worker does not attempt to send FINISH; the server
requeues outstanding assignments when it observes the disconnect.

## Scheduling policy and bounds

The scheduling policy is non-preemptive **Priority with Aging**:

```text
effective_priority = min(9, base_priority + floor(wait_ms / aging_interval_ms))
```

Higher values run first. Equal effective priorities preserve FIFO submission
order. The default aging interval is 5,000 ms and waiting time uses a monotonic
clock. Selection recalculates aging when a worker slot becomes available;
aging never overrides an OFFER compatibility constraint.

Current limits: 128 TCP peers, 128 offers per worker, 256 worker slots per
connection, 4,096 queued/running jobs, 3,968 bytes for command text, and
256 MiB of retained output per job. Completed job metadata and result files are
retained so STATUS and FETCH continue to work after completion and server
restart.

## Tests

```sh
make clean && make -j3 && make check
SANITIZE=1 ./tests/test_scheduler.sh
```

`make check` runs:

1. Eight deterministic/concurrent scheduler component scenarios, including
   aging, FIFO, cancellation, capacity adjustment, wakeups, and 200 jobs from
   concurrent producers/consumers.
2. Five TCP dispatch scenarios covering priority/FIFO, K=1/K=2, exact offers,
   stale/foreign tickets, disconnect/reassignment, fragmented input, silent
   peers, concurrent submissions, descriptor cleanup, and port reuse.
3. Integrated Worker/Server/Client checks for both CLI forms, invalid input,
   byte-exact stdout/stderr and binary FETCH, multi-megabyte transfer, parallel
   K-limited execution, queued/running/repeated cancellation, worker disconnect
   during cancellation, SIGTERM completion, independent OFFER rejection, and
   journal recovery for finished and unfinished jobs.
4. Executor tests for command exit codes, stderr, pipelines, timeout, process
   group cleanup, cancellation before/during run, large output, API misuse, and
   repeated executions without descriptor or child leaks.
