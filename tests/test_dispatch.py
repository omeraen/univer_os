"""TCP integration tests for the server, using workers that record deliveries."""

import os
from pathlib import Path
import re
import select
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, contextmanager
from typing import NamedTuple


class Job(NamedTuple):
    id: str
    ticket: str
    timeout: int
    priority: int
    command: str


class Peer:
    def __init__(self, port):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=2)
        self.buffer = bytearray()

    def close(self):
        self.sock.close()

    def send(self, line):
        self.sock.sendall((line + "\n").encode())

    def read(self):
        while b"\n" not in self.buffer:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise AssertionError("server closed the connection before sending a frame")
            self.buffer.extend(chunk)
        line, _, self.buffer = self.buffer.partition(b"\n")
        return line.decode()

    def expect(self, expected):
        line = self.read()
        assert line == expected, (line, expected)

    def job(self):
        verb, job_id, ticket, timeout, priority, command = self.read().split(" ", 5)
        assert verb == "JOB"
        return Job(job_id, ticket, int(timeout), int(priority), command)

    def finish(self, job, *, outcome="DONE 0", expected="OK FINISH"):
        self.send(f"FINISH {job.id} {job.ticket} {outcome}")
        self.expect(expected)

    def offer(self, command):
        self.send("OFFER " + command)
        self.expect("OK OFFER")

    def barrier(self, command):
        # Repeating a previously accepted OFFER is an idempotent round trip.
        self.offer(command)


class Service:
    def __init__(self, port, pid, stack):
        self.port = port
        self.pid = pid
        self.stack = stack

    def peer(self):
        peer = Peer(self.port)
        self.stack.callback(peer.close)
        return peer

    def worker(self, k, *commands):
        peer = self.peer()
        peer.send(f"WORKER {k}")
        peer.expect("OK WORKER")
        for command in commands:
            peer.offer(command)
        return peer

    def queue(self, job_id, command, priority=0, timeout=10, expected="OK QUEUE"):
        peer = Peer(self.port)
        try:
            peer.send(f"QUEUE {job_id} {timeout} {priority} {command}")
            peer.sock.shutdown(socket.SHUT_WR)
            peer.expect(expected)
        finally:
            peer.close()


@contextmanager
def server(binary, port=0):
    with tempfile.TemporaryFile() as log, tempfile.TemporaryDirectory(prefix="job-runner-") as data_dir, ExitStack() as connections:
        env = {**os.environ, "UNIVER_OS_BIND_ADDR": "127.0.0.1",
               "UNIVER_OS_JOURNAL": os.path.join(data_dir, "jobs.log"),
               "UNIVER_OS_OUTPUT_DIR": os.path.join(data_dir, "out")}
        proc = subprocess.Popen([binary, str(port)], stdout=log, stderr=subprocess.STDOUT, env=env)
        try:
            deadline = time.monotonic() + 3
            while True:
                output = os.pread(log.fileno(), 4096, 0)
                ready = re.match(rb"server: listening on port (\d+)\n", output)
                if ready:
                    break
                if proc.poll() is not None or time.monotonic() >= deadline:
                    raise AssertionError(f"server startup failed: {output!r}")
                time.sleep(0.01)
            yield Service(int(ready[1]), proc.pid, connections)
        finally:
            if proc.poll() is None:
                proc.terminate()
            try:
                status = proc.wait(timeout=2)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise AssertionError("SIGTERM took more than two seconds") from None
            if status:
                raise AssertionError(os.pread(log.fileno(), 16384, 0).decode(errors="replace"))


def capacity_and_policy(binary):
    common = "echo hello"
    literal = """printf '%s\\n' "a  b" | wc -c"""
    with server(binary) as s:
        s.peer()  # Idle client must not block other connections.
        s.queue("T7-1", literal, priority=9)
        for job_id, priority in [("T7-2", 2), ("T7-3", 9), ("T7-4", 5), ("T7-5", 5)]:
            s.queue(job_id, common, priority=priority, timeout=17)
        s.queue("T7-3", common, expected="ERR DUPLICATE")

        a = s.worker(1, common)
        first = a.job()
        assert (first.id, first.timeout, first.priority, first.command) == ("T7-3", 17, 9, common)
        a.barrier(common)
        b = s.worker(2, common)
        second, third = b.job(), b.job()
        assert (second.id, third.id) == ("T7-4", "T7-5")
        b.barrier(common)
        b.finish(first, expected="ERR STALE")
        a.finish(first, outcome="KILLED SIGNAL9", expected="ERR INVALID")
        a.finish(first, outcome="KILLED SIGNAL 9")
        assert a.job().id == "T7-2"
        a.finish(first, expected="ERR STALE")

        b.offer(literal)
        b.finish(second, outcome="KILLED TIMEOUT")
        last = b.job()
        assert (last.id, last.command) == ("T7-1", literal)
        assert len({first.ticket, second.ticket, third.ticket, last.ticket}) == 4
        b.finish(third, outcome="CANCELLED")
    print("PASS real TCP dispatch, exact command bytes, priority/FIFO, K=1 and K=2, owner checks")


def disconnect_and_retry(binary):
    command = "sleep 4"
    with server(binary) as s:
        a = s.worker(2, command)
        for i in range(2):
            s.queue(f"T7-{i}", command)
        originals = [a.job(), a.job()]
        b = s.worker(2, "echo own")
        s.queue("T7-own", "echo own")
        own = b.job()
        b.offer(command)
        a.close()
        for old in originals:
            retried = b.job()
            assert retried.id == old.id and retried.ticket != old.ticket
            b.finish(old, expected="ERR STALE")
            b.barrier(command)
            b.finish(retried)
        b.finish(own)
    print("PASS disconnect requeues only outstanding tickets, preserves FIFO, rejects stale completions")


def concurrency_and_framing(binary):
    command = "echo concurrent"
    with server(binary) as s:
        port = s.port
        slow = s.peer()
        slow.sock.sendall(b"WOR")
        clients = [s.peer() for _ in range(8)]
        for i, client in enumerate(clients):
            client.sock.sendall(f"QUEUE T9-{i} 10 0 ".encode())
        for client in clients:
            client.send(command)
        for client in clients:
            client.expect("OK QUEUE")
        slow.sock.sendall(f"KER 8\nOFFER {command}\n".encode())
        slow.expect("OK WORKER")
        slow.expect("OK OFFER")
        jobs = [slow.job() for _ in range(8)]
        assert {j.id for j in jobs} == {f"T9-{i}" for i in range(8)}
        assert len({j.ticket for j in jobs}) == 8
        for job in jobs:
            slow.finish(job)
        s.queue("T9-invalid", command, priority=10, expected="ERR INVALID")
        s.queue("T9-incomplete", command, timeout=0, expected="ERR INVALID")
        s.queue("T9-unknown", command + " extra")
        slow.barrier(command)
        slow.sock.sendall(b"OFFER " + (b"x" * 4096))
        slow.expect("ERR FRAME")
    with server(binary, port):
        pass
    print("PASS eight TCP producers, idle and fragmented input, frame limits, SIGTERM and port reuse")


def fair_free_workers(binary):
    command = "echo balance"
    with server(binary) as s:
        workers = [s.worker(1, command), s.worker(1, command)]
        sequence = []
        for i in range(6):
            s.queue(f"T1-{i}", command)
            ready, _, _ = select.select([p.sock for p in workers], [], [], 2)
            assert len(ready) == 1
            index = next(i for i, peer in enumerate(workers) if peer.sock == ready[0])
            worker = workers[index]
            job = worker.job()
            assert job.id == f"T1-{i}"
            worker.finish(job)
            sequence.append(index)
        assert sequence[::2] == [sequence[0]] * 3
        assert sequence[1::2] == [1 - sequence[0]] * 3
    print("PASS alternating assignments when both compatible workers have free slots")


def descriptor_cleanup(binary):
    command = "echo count"
    with server(binary) as s:
        worker = s.worker(1, command)
        fds = Path(f"/proc/{s.pid}/fd")
        before = len(list(fds.iterdir()))
        for i in range(100):
            s.queue(f"T4-{i}", command)
            job = worker.job()
            assert job.id == f"T4-{i}"
            worker.finish(job)
        worker.barrier(command)
        after = len(list(fds.iterdir()))
        assert after == before, (before, after)
    print(f"PASS 100 handoffs and completions, server descriptors {before} before and {after} after")


if __name__ == "__main__":
    executable = str(Path(sys.argv[1]).resolve())
    for check in (capacity_and_policy, disconnect_and_retry, concurrency_and_framing,
                  fair_free_workers, descriptor_cleanup):
        check(executable)
