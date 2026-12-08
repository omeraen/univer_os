# Server and Scheduler — Ulugbek

The queue ranks job IDs. The dispatcher associates each reservation with a
connected worker and its exact command. The TCP server delivers that assignment
and receives a completion for the same attempt.

## Implemented files

- `include/scheduler.h`: public opaque scheduler interface.
- `src/scheduler/scheduler.c`: queue, aging, synchronization and local capacity.
- `include/dispatch.h` and `src/scheduler/dispatch.c`: worker registrations,
  per-worker slots, assignment ownership and disconnect handling.
- `src/server.c`: TCP listener, framing, dispatch loop and shutdown.
- `tests/test_scheduler.c`: deterministic and concurrent component checks.
- `tests/test_scheduler.sh`: standalone build and test script.
- `tests/test_dispatch.py`: TCP integration checks with recording worker peers.

## Running the server

```sh
make server
./server 5000
```

The listener binds all IPv4 interfaces by default. Set `UNIVER_OS_BIND_ADDR` to
select an interface. Port 0 selects an available port and prints it in the startup
line. `SIGTERM` wakes the event loop and closes the listener and connections.

## Dispatch protocol for team integration

The worker opens one TCP connection and declares its capacity with `WORKER K`.
It advertises each exact command it accepts with `OFFER`. Offers belong to that
connection. The server preserves the command text, including quotes, pipes and
repeated spaces. Each message ends in LF. The command occupies the rest of its
line after the numeric fields.

| Sender | Message | Response |
| --- | --- | --- |
| Worker | `WORKER <K>` | `OK WORKER` |
| Registered worker | `OFFER <exact command>` | `OK OFFER`, including repeated offers |
| Local producer | `QUEUE <issued-id> <timeout-seconds> <priority> <command>` | `OK QUEUE`, then the connection closes |
| Server, when a slot is free | `JOB <id> <ticket> <timeout-seconds> <base-priority> <command>` | Worker reports the outcome using the same ID and ticket |
| Worker owning the attempt | `FINISH <id> <ticket> <outcome>` | `OK FINISH` and one slot becomes available |

Outcomes are `DONE <exit-code>`, `CANCELLED`, `KILLED TIMEOUT` and
`KILLED SIGNAL <number>`. A stale ticket or a completion from another
connection receives `ERR STALE`. A duplicate queued or active ID receives
`ERR DUPLICATE`. Malformed fields receive `ERR INVALID`.

For example, a worker sends `WORKER 1` and `OFFER echo hello`. After a local
producer sends `QUEUE T12-7 10 0 echo hello`, the worker receives a line such
as `JOB T12-7 1 10 0 echo hello`. It returns `FINISH T12-7 1 DONE 0` using the
actual ticket from that line.

At startup the dispatch capacity is zero. For each free slot the queue picks the
highest effective priority among the commands that worker accepts. Equal
priorities preserve FIFO order. The event loop rotates among compatible workers
with free slots. Disconnecting returns that connection's outstanding jobs to
the queue with their original age and order. A new attempt gets a fresh ticket.
A lost completion can therefore cause another attempt. A worker can start
again by reconnecting and registering its offers.

`QUEUE` is a loopback-only handoff to exercise the dispatcher with IDs already
issued by the job table. Its acknowledgement confirms admission to this
in-memory dispatcher. For the final client `submit` path, the job-table owner
must journal acceptance first, supply the issued ID to `dispatcher_enqueue` and
repopulate queued work during recovery. The current `FINISH` path logs the
outcome and releases the slot. Persistent output, terminal states, routing a
running cancellation, and client `status`/`fetch` require the job-table and
protocol integration. The worker owner supplies the executor for received jobs.

Frames are bounded at 4 KiB, including LF. The command can occupy up to 3,968
bytes. One process supports 128 peer connections, 128 exact command offers per
worker and 4,096 queued plus active jobs. A free worker can receive further
assignments while its earlier jobs run, up to its declared `K`.

## Policy

The policy is non-preemptive **Priority with Aging**:

```text
effective_priority = min(9, base_priority + floor(wait_ms / aging_interval_ms))
```

Higher numbers run first. Equal effective priorities are selected in FIFO
submission order. The default aging interval is 5,000 ms; a monotonic clock
measures waiting time. Priorities are recalculated at selection time, so there
is no background polling thread. The selection scans the pending list in O(n)
time.

A persistent stream of new priority-9 labels cannot continually jump ahead of
an older label after it reaches priority 9. This is the reason for both the
aging and the FIFO tie-breaking rule.

## Data and concurrency

```text
                    mutex
     pending labels ----- atomically select ----- active local tickets
           ^                                          |
           |                                          v
        enqueue                                 finish / free slot
                          condition variable
```

- Pending and active lists contain only bounded IDs and priority metadata.
- A mutex protects both lists, counts, and the adjustable local capacity limit.
- Selection and reserving a local slot happen in the same critical section,
  preventing duplicate selections and overbooking.
- A local ticket is different from a persistent job ID. Releasing an old ticket
  a second time returns `SCHED_NOT_FOUND` and does not change capacity.
- `scheduler_requeue(ticket)` reverses a local reservation. It keeps the
  original queue order and waiting timestamp, frees the local slot, and
  invalidates the old ticket. This is different from finishing and enqueueing
  a new label.
- `scheduler_set_capacity()` changes the process-local slot limit. An explicit
  zero pauses selection; reductions never revoke existing tickets. When active
  tickets exceed the reduced limit, free slots are reported as zero.
- `scheduler_wait_take()` waits on a condition variable while the queue is empty
  or all local slots are occupied. Enqueue, finish, rollback, capacity changes
  and stop can wake waiters; the predicate is rechecked in a loop every time.
- Cancelling a pending label removes it from the queue. An already-selected
  label returns `SCHED_BUSY`; this scheduler does not control processes.
- `scheduler_stop()` wakes waiting threads and prevents new selections.
  Call it from ordinary thread context; it is not async-signal-safe.
  Existing tickets can be released or returned during local cleanup. Destroy
  the object only after all its users have exited.

The capacity is an adjustable, process-local limit, not a network worker
registry. A zero capacity in the creation configuration still means the
default (one); use `scheduler_set_capacity(s, 0)` for an explicit pause.
The durable job table remains separate and is the authoritative owner of
persistent job IDs and states.

## Independent tests

On Linux, run:

```sh
./tests/test_scheduler.sh
# Optional checks (require the corresponding sanitizer runtime):
SANITIZE=address ./tests/test_scheduler.sh
SANITIZE=1 ./tests/test_scheduler.sh  # address + undefined behavior
```

The script uses only a C compiler, POSIX threads and standard Linux utilities.
It compiles into a temporary directory with strict warnings and exercises:

1. Higher-priority selection, FIFO ties and aging.
2. Local capacity, pending cancellation and stale-ticket rejection.
3. Dynamic capacity, including shrinking below the active count and an
   explicit zero-capacity pause.
4. Local reservation rollback with preserved aging and FIFO ordering.
5. Invalid inputs, duplicate labels and stopping.
6. Condition-variable wakeup on enqueue, available capacity, capacity changes,
   rollback and stop.
7. 200 distinct mock labels from eight concurrent producers and four consumers,
   under a three-slot local limit.

The policy test uses an artificially accelerated 1,000 ms aging interval and
a deterministic clock. Its real component-test trace includes:

```text
aging trace: at 8000 ms, old-low base=1 effective=9 selected before the newer priority-9 label
```

This trace demonstrates the algorithm, not the completed distributed system.
Run `make check-dispatch` for the TCP suite. It checks priority and FIFO order,
per-worker capacity, exact command delivery, stale and foreign reports,
disconnect and reassignment, eight simultaneous client connections, fragmented
frames, a silent peer, descriptor counts over 100 jobs, and port reuse after shutdown. The workers in
this suite record received frames and report test outcomes. The final course
trace uses the integrated client, worker and durable job table.
