// Person 5: Document the team number, leader, component owners, build steps, and usage.

# Operating Systems: job runner MVP

Three C programs communicate over TCP: the client submits shell commands to the
server, and workers connect to the server and execute queued jobs. The server
keeps job records and captured output in memory.

## Team

Replace the placeholders below with the registered team details before submission.
The initial source comments identify component assignments and remain unchanged.

| Role / component | Owner |
| --- | --- |
| Team number | To be filled; build default is `0` |
| Team leader | To be filled; also owns a component |
| Protocol and client | Person 1 |
| Scheduler and policy | Person 2 |
| Worker and limits | Person 3 |
| Durability and recovery | Person 4 |
| Operations, report, testing and load | Person 5 |

For six members, assign testing and load to Person 6. Actual names and the team
number must be recorded by the team; this MVP does not rewrite existing history.

## Build

The programs require Linux, a C compiler and Make (`build-essential` on Ubuntu
22.04 or 24.04). There are no third-party runtime dependencies.

```sh
make
# After assigning the team number, rebuild with that number:
make clean
make TEAM_NUMBER=12
```

The root executables are `server`, `worker` and `client`. `make clean` removes
them. IDs look like `T12-1` when built with `TEAM_NUMBER=12`.

## Run

In separate terminals:

```sh
./server 5000
./worker 127.0.0.1 5000 2
./client 127.0.0.1 5000 submit 'printf "hello\\n"; printf "error\\n" >&2' 10
# Use the ID returned by submit:
./client 127.0.0.1 5000 status T12-1
./client 127.0.0.1 5000 fetch T12-1
./client 127.0.0.1 5000 submit 'sleep 30' 60 9
./client 127.0.0.1 5000 cancel T12-2
```

Replace the example IDs with the actual IDs, including `T0-...` for a default
build. Omit the last worker argument for `K=1`; otherwise choose `K` from 1 to 64.
Start additional workers with the same host and port to add capacity. For two
physical laptops, run the server on one laptop and pass its LAN address to the
worker on the other. The server listens on all interfaces. The fair requires
two physical laptops.

Each client sends one request and exits. Successful requests return exit code 0;
already-finished cancellation and unfinished fetch return 1; an unknown ID returns
2; connection failure returns 3. `fetch` emits only the captured bytes, including
binary data. Its unfinished-job error goes to stderr.

Send `SIGTERM` (or press Ctrl+C) to stop a program. Workers kill entire job process
groups, reap children and try to report `KILLED SIGNAL 9` before exiting. A lost
server connection also triggers worker cleanup. Worker restart/reconnection is
manual in this phase.

## Scheduling and job lifecycle

The default policy is priority with aging. Submission priority is 0 through 9,
defaulting to 0; every five seconds in the queue adds one effective priority point,
up to 9. The oldest submission wins ties. Scheduling is non-preemptive and respects
each worker's announced `K`. The server logs dispatches for an inspectable trace.

For a FIFO baseline, start the server with:

```sh
SCHEDULER_POLICY=fifo ./server 5000
```

Jobs move from `QUEUED` to `RUNNING` and then to `DONE <exit-code>`,
`KILLED TIMEOUT`, `KILLED SIGNAL <number>`, or `CANCELLED`. Queued cancellation
finishes immediately. Running cancellation becomes visible immediately; its
output becomes fetchable once the worker has killed and reaped the task and
returned its report. Worker disconnection finishes its outstanding jobs rather
than leaving them permanently running.

Workers execute `/bin/sh -c <command>`. Both output streams share one pipe, and
the first 65,536 bytes are retained; excess output is drained and discarded.
Timeouts start when the worker actually launches the job. Process groups ensure
timeout and cancellation also kill descendants. Background descendants are
cleaned up when the command's shell exits.

## Protocol and limits

The exact control-message contract is documented in `include/protocol.h`.
Messages are newline-terminated with tab-separated fields. Commands and worker
output are hex encoded, with `-` representing an empty value, so embedded tabs,
newlines and zero bytes do not corrupt framing. A fetch response is a `DATA`
header containing a byte count followed by exactly that many raw bytes.
Both endpoints handle partial reads and writes.

MVP limits: 8,192 command bytes, 65,536 captured output bytes per job, 64 slots per
worker, 128 simultaneous server connections and 4,096 retained jobs. Commands run
with the worker's user, environment and working directory. Use this runner with
trusted commands on the project's LAN. Jobs and output are not persisted across
server restarts; persistence and automatic recovery belong to the next phase.

## Verification

```sh
make test
make load
# Optional load configuration:
JOBS=200 CLIENTS=8 WORKER_SLOTS=4 bash tests/load.sh
```

The tests are Bash scripts and use standard Linux tools (`timeout`, `pgrep`, `ps`,
`cmp` and `/proc`). Invoke them through Bash to preserve the original first-line
assignment comments. They start their own loopback server and worker, use a
temporary directory for logs and clean up their processes on exit. Override
`PORT` to choose a port and `TEST_ARTIFACT_DIR` to choose the log directory.

`self_check.sh` covers the twelve scenarios from section 5.4 and additional
checks for queue cancellation, binary output, truncation, multiple slots,
scheduling and CLI errors. `load.sh` exercises concurrent submissions and checks
descriptor counts before and after a batch. Passing loopback checks still leaves
the required two-laptop demonstration and the final report to the team.
