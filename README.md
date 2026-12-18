# SOC 3010 Operating Systems — Distributed Job Runner

**Team 1 (T1)** · **Team leader** — Ulugbek Boytemirov (U2410057)

## Component ownership

| Component | Owner | Student ID | Responsibilities |
| --- | --- | --- | --- |
| Server and scheduling | Ulugbek Boytemirov | U2410057 | TCP server, job queue, dispatch and scheduling policy |
| Worker and execution | Rustambek Alijonov | U2410024 | Process groups, command execution, timeouts and output capture |
| Persistence and recovery | Otabek Abdullaxayev | U2410009 | Durable job records, output storage and crash recovery |
| Client and wire helpers | Shoxrux Akromjonov | U2410021 | Client CLI, message formats and TCP framing |
| Operations and report | Ulugbek Boytemirov | U2410057 | Builds, repository, tests, load checks and report |

## Overview

A small distributed command runner implemented in C. When a worker has a free
slot, the server selects a job using Priority Scheduling with Aging and tracks
the assignment with a unique attempt ticket. Workers execute commands in separate
process groups, transfer their captured output, and report a terminal outcome.
The client supports submission, status, cancellation, and result retrieval.

The server's single `poll()` loop owns the dispatcher and scheduler. The
dispatcher tracks slots per worker and asks the scheduler for a job only when
a slot is free. The scheduler breaks priority ties in submission order and
preserves each job's original queue time on retry. Each worker uses POSIX
threads to run jobs concurrently and synchronizes access to its queue and socket.

## Build

```sh
make clean
make -j3
make check
```

`make check` runs the scheduler component tests, TCP dispatch tests, integrated
Worker/Server/Client tests, and executor/process-cleanup tests. The scripts
`tests/self_check.sh` and `tests/load.sh` run the full clean-build suite and the
TCP/integration suites respectively.

The build uses the system C compiler, POSIX threads, and Linux APIs. The source
files `src/net.h` and `src/journal.h` are instructor-provided and are not
modified.

## Run

Use a trusted, isolated lab network. **Anyone who can reach the server port
can submit shell commands that run with the worker account's permissions.**
For a single-machine test, use `UNIVER_OS_BIND_ADDR=127.0.0.1 ./server 5000`.
For a two-machine test, start the server on the first machine.

```sh
./server 5000
```

On the second machine, replace `192.168.1.23` with the server's IP from `ip a`.
For a local test, use `127.0.0.1` instead.

```sh
./worker 192.168.1.23 5000
```

The worker syntax is `./worker <host> <port> [K]`. `K` is the maximum number of
concurrent tasks and defaults to `1` (range 1–256). Each worker registers its
capacity with `WORKER <K>` and runs commands through `/bin/sh -c`, preserving
quotes, spaces and pipelines.
After connecting, it prints `worker: connected to 192.168.1.23:5000, K=1`.

Run these commands on the server machine. Use the ID printed by `submit`.

```sh
./client 127.0.0.1 5000 submit "echo hello" 10
./client 127.0.0.1 5000 status T1-1
./client 127.0.0.1 5000 fetch T1-1
```

The client syntax is `./client <host> <port> <verb> ...`. For `submit`, the
arguments are `"<command>" <timeout-seconds> [priority 0..9]` (`priority`
defaults to `0`). Jobs wait in the queue until a worker has a free
slot. A fresh journal starts at `T1-1`. The server continues after the highest
recorded Team 1 ID when it restarts.

To cancel a queued or running job, use its ID.

```sh
./client 127.0.0.1 5000 submit "sleep 30" 60
./client 127.0.0.1 5000 cancel T1-2
```

`fetch` writes the raw stored output to standard output. Redirect it to a file
when the result is binary or should be retained:

```sh
./client 127.0.0.1 5000 fetch T1-1 > result.bin
```

The worker reads stdout and stderr from a shared pipe into a temporary file
in `/tmp`. It sends a 64-bit byte count followed by the file in chunks.
This preserves embedded NUL bytes and the order in which the pipe delivered
the data. Large results need space on the worker and the server. The server
saves the output before recording and acknowledging the final status.

## Runtime data and configuration

By default, the server stores durable job metadata in `jobs.log` and output
files in `out/<job-id>.out` relative to its working directory. Configure paths
with `UNIVER_OS_JOURNAL` and `UNIVER_OS_OUTPUT_DIR`. The server listens on all
IPv4 interfaces by default. `UNIVER_OS_BIND_ADDR` selects a specific IPv4 address.

Clients and workers can connect from any machine that can reach the server.
The protocol has no authentication or encryption.

The journal records accepted submissions and terminal outcomes. Commands must
fit on one protocol line. When a submission exceeds one journal line, the
server writes a `BEGIN` record with its byte count followed by `PART` records.
Recovery ignores incomplete submissions. On restart,
finished jobs and their saved results remain fetchable. Jobs without a durable
FINISH record return to the queue in submission order. The server removes
uncommitted output and abandoned temporary files from incomplete transfers.
It writes each result to a temporary file, then renames it atomically.

A graceful `SIGINT` or `SIGTERM` to a worker stops new assignments, kills each
active process group with `SIGKILL`, sends its output and `FINISH` outcome
`KILLED SIGNAL 9`, waits for server acknowledgements, then closes the TCP
connection. Jobs held locally but not started are returned to the server queue.
A server-side `cancel` request for a running job is forwarded to its owning
worker; queued jobs can be cancelled directly.

`QUEUE` remains a loopback-only protocol handoff intended for the dispatch test
suite. Normal client submissions use `SUBMIT` and receive a server-generated
job ID.

## Implementation areas

| Area | Files |
| --- | --- |
| Server and scheduling | `src/server.c`, `src/scheduler/dispatch.c`, `src/scheduler/scheduler.c`, `include/dispatch.h`, `include/scheduler.h` |
| Worker and execution | `src/worker/worker.c`, `src/worker/executor.c`, `include/executor.h` |
| Persistence and recovery | `src/jobs/jobs.c`, `src/jobs/recovery.c`, `include/jobs.h`, `include/recovery.h` |
| Client and wire helpers | `src/client/client.c`, `src/protocol/protocol.c`, `include/protocol.h` |
| Operations and report | `Makefile`, `README.md`, `tests/` |
