# SOC 3010 Operating Systems — Job Runner

- **Team number:** TBD
- **Team leader:** TBD
- **Team size:** 4

The team is building a distributed job runner for Ubuntu. The four members own the five required components below. Ulugbek, Rustam and Otabek are identified below; Person 4 is a placeholder for the remaining team member's name.

## Component ownership

| Required component | Owner | Files and responsibilities |
| --- | --- | --- |
| Scheduler and policy (Server & Scheduler) | **Ulugbek** | `src/server.c`, `src/scheduler/`, `include/scheduler.h`, `include/dispatch.h`: server lifecycle, concurrent connections, job dispatch, worker slots and scheduling policy. |
| Worker and limits | **Rustam** | `src/worker/worker.c`, `src/worker/executor.c`, `include/executor.h`: worker communication, execution, output capture, timeouts, cancellation and process cleanup. |
| Durability and recovery | **Otabek** | `src/jobs/jobs.c`, `src/jobs/recovery.c`, `include/jobs.h`, `include/recovery.h`: job table, state transitions, unique IDs, persistence and crash recovery. |
| Protocol and client | Person 4 | `src/client/client.c`, `src/protocol/protocol.c`, `include/protocol.h`: shared wire format and exact client CLI. |
| Operations and report | Person 4 | `Makefile`, `README.md`, `tests/`, final `report.pdf`: builds, all 13 checks (including load and cleanup), repository and report. |

`src/net.h` and `src/journal.h` are the instructor-provided helpers, kept unchanged. The journal is owned by Durability and recovery; the networking helper is shared.

Build the server with `make server` and run its TCP integration tests with
`make check-dispatch`. [Server and worker dispatch protocol](docs/scheduler.md)

## Working independently

- Agree on the message format, shared interfaces and state-transition API before implementing the modules.
- Ulugbek owns server orchestration and scheduling; the job-table module is the only place that changes job states.
- Rustam owns worker execution and its limits, and reports results through the agreed protocol.
- Otabek owns persistence and recovery. Output must be stored before a final state is recorded, and journal records must persist before a change is applied or acknowledged.
- Person 4 owns protocol and client behavior, build/test tooling, and report assembly. Each component owner must supply real run logs and be able to explain or change their own code during the fair.

## Final delivery checklist

- `make` in the repository root builds `server`, `worker` and `client` on fresh Ubuntu 22.04 or 24.04 with `build-essential`; `make clean` removes the build outputs.
- All 13 required checks pass. Run the server and worker on separate machines or virtual machines before the fair.
- `src/journal.h` remains unchanged; runtime `jobs.log` and `out/` are ignored by Git.
- Fill in the team number, leader and remaining owners above; prepare a root `report.pdf` of at most four pages using the six headings from Details 2.
