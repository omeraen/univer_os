# Distributed Job Runner

SOC 3010 Operating Systems · Inha University in Tashkent · Fall 2026

The client submits shell commands to a server, which assigns them to available
workers in priority order. Waiting jobs gain priority over time. Each worker
enforces the time limit and returns the command's output and exit status.

## Team 1 (T1)

| Component               | Owner                            | Student ID |
| ----------------------- | -------------------------------- | ---------- |
| Protocol and client     | Shoxrux Akromjonov               | U2410021   |
| Scheduler and policy    | Ulugbek Boytemirov (team leader) | U2410057   |
| Worker and limits       | Rustambek Alijonov               | U2410024   |
| Durability and recovery | Otabek Abdullaxayev              | U2410009   |
| Operations and report   | Ulugbek Boytemirov               | U2410057   |

## Build and run

On both Ubuntu machines or VMs, install `build-essential` and run `make` in the
project root to build the three C programs. Run `make check` for local tests
(requires Python 3).

Use a trusted network. Anyone who can reach the server can run commands under
the worker's account.

Start the server on the first machine.

```sh
./server 5000
```

On the second machine, replace `192.168.1.23` with the server's IP address.

```sh
./worker 192.168.1.23 5000
```

In another terminal on the server, submit `hostname` with a 10-second timeout.

```sh
job=$(./client 127.0.0.1 5000 submit "hostname" 10)
./client 127.0.0.1 5000 status "$job"
```

Check `status` until it shows `DONE 0`, then fetch the worker's hostname.

```sh
./client 127.0.0.1 5000 fetch "$job"
```

To cancel a queued or running job, use `./client 127.0.0.1 5000 cancel "$job"`.

## Recovery

After a crash, restart the server from the same directory, then start the
worker again. The server restores the queue from `jobs.log` and keeps completed
results in `out/`. Interrupted commands run again from the beginning.
