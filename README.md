# SOC 3010 Operating Systems — Distributed Job Runner

A small distributed command runner implemented in C. The server accepts jobs,
selects an eligible worker using Priority Scheduling with Aging, and tracks each
assignment with a unique attempt ticket. Workers execute commands in separate
process groups, transfer their captured output, and report a terminal outcome.
The client supports submission, status, cancellation, and result retrieval.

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

Start the server:

```sh
./server 5000
```

Start one or more workers on the server's address:

```sh
./worker 127.0.0.1 5000
./worker 127.0.0.1 5000 2
```

The worker syntax is `./worker <host> <port> [K]`. `K` is the maximum number of
concurrent tasks and defaults to `1` (allowed range: 1–256). A worker loads its
exact supported command lines from `worker.offers`, one command per line. Blank
lines and lines beginning with `#` are ignored. Set `UNIVER_OS_OFFERS_FILE` to
select another offer file. The default file is searched in the working
directory and, when applicable, next to the worker executable. The worker
registers every configured command with the server and independently checks
each received `JOB` against the same local allow-list.

Submit a job from a client machine:

```sh
./client 127.0.0.1 5000 submit "echo Hello" 30 5
```

The client syntax is `./client <host> <port> <verb> ...`. For `submit`, the
arguments are `"<command>" <timeout-seconds> [priority 0..9]` (`priority`
defaults to `0`). The command text must exactly match an OFFER registered by at
least one connected worker.

Inspect, cancel, and fetch a job:

```sh
./client 127.0.0.1 5000 status J1234-1
./client 127.0.0.1 5000 cancel J1234-1
./client 127.0.0.1 5000 fetch J1234-1
```

`fetch` writes the raw stored output to standard output. Redirect it to a file
when the result is binary or should be retained:

```sh
./client 127.0.0.1 5000 fetch J1234-1 > result.bin
```

Worker stdout and stderr are captured through a shared pipe and stored as one
byte stream, preserving the byte order observed by the executor. Results may
contain NUL bytes and are transferred using an explicit 64-bit length, not a
NUL-terminated string. The maximum retained result is 256 MiB per job. Output is
committed before a final status is journaled and acknowledged.

## Runtime data and configuration

By default, the server stores durable job metadata in `jobs.log` and output
files in `out/<job-id>.out` relative to its working directory. Configure paths
with `UNIVER_OS_JOURNAL` and `UNIVER_OS_OUTPUT_DIR`. The server listens on all
IPv4 interfaces by default; `UNIVER_OS_BIND_ADDR` selects a specific IPv4
address. Use firewall rules and a trusted network when exposing the listener.

The journal records accepted submissions and terminal outcomes. On restart,
finished jobs and their saved results remain fetchable. Jobs without a durable
FINISH record are restored to the queue; uncommitted final output and abandoned
temporary files from incomplete transfers are removed. The output directory uses per-job filenames,
non-following file opens, and atomic rename of completed temporary files.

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
| Worker and execution | `src/worker/worker.c`, `src/worker/executor.c`, `include/executor.h`, `worker.offers` |
| Persistence and recovery | `src/jobs/jobs.c`, `src/jobs/recovery.c`, `include/jobs.h`, `include/recovery.h` |
| Client and wire helpers | `src/client/client.c`, `src/protocol/protocol.c`, `include/protocol.h` |
| Tests | `tests/test_scheduler.c`, `tests/test_dispatch.py`, `tests/test_executor.c`, `tests/test_worker.py` |

For the network message formats and state transitions, see
[docs/scheduler.md](docs/scheduler.md).
