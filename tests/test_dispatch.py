"""TCP integration tests for the server, using workers that record deliveries."""

import os
from pathlib import Path
import re
import select
import signal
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


def submitted_id(reply):
    match = re.fullmatch(r"OK SUBMIT (T1-[1-9][0-9]*)", reply)
    assert match, reply
    return match[1]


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

    def finish_only(self, job, *, expected, outcome="DONE 0"):
        self.send(f"FINISH {job.id} {job.ticket} {outcome}")
        self.expect(expected)

    def finish(self, job, *, outcome="DONE 0"):
        self.send(f"OUTPUT {job.id} {job.ticket} 0")
        self.expect("OK OUTPUT")
        self.finish_only(job, outcome=outcome, expected="OK FINISH")


class Service:
    def __init__(self, port, pid, stack):
        self.port = port
        self.pid = pid
        self.stack = stack

    def peer(self):
        peer = Peer(self.port)
        self.stack.callback(peer.close)
        return peer

    def worker(self, k):
        peer = self.peer()
        peer.send(f"WORKER {k}")
        peer.expect("OK WORKER")
        return peer

    def request(self, line, expected=None):
        peer = Peer(self.port)
        try:
            peer.send(line)
            peer.sock.shutdown(socket.SHUT_WR)
            if expected is None:
                return peer.read()
            peer.expect(expected)
        finally:
            peer.close()

    def submit(self, command, priority=0, timeout=10):
        return submitted_id(self.request(f"SUBMIT {timeout} {priority} {command}"))


@contextmanager
def server(binary, port=0, *, data_dir=None):
    with tempfile.TemporaryFile() as log, ExitStack() as connections:
        if data_dir is None:
            data_dir = connections.enter_context(tempfile.TemporaryDirectory(prefix="job-runner-"))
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
        literal_id = s.submit(literal, priority=9)
        low, high, mid1, mid2 = [s.submit(common, priority=p, timeout=17) for p in (2, 9, 5, 5)]
        assert len({literal_id, low, high, mid1, mid2}) == 5

        a = s.worker(1)
        first = a.job()
        assert (first.id, first.timeout, first.priority, first.command) == (literal_id, 10, 9, literal)
        b = s.worker(2)
        second, third = b.job(), b.job()
        assert (second.id, third.id) == (high, mid1)
        assert (second.timeout, second.priority, second.command) == (17, 9, common)
        b.finish_only(first, expected="ERR STALE")
        a.finish_only(first, outcome="KILLED SIGNAL9", expected="ERR INVALID")
        a.finish(first, outcome="KILLED SIGNAL 9")
        fourth = a.job()
        assert (fourth.id, fourth.command) == (mid2, common)
        a.finish_only(first, expected="ERR STALE")

        b.finish(second, outcome="KILLED TIMEOUT")
        last = b.job()
        assert (last.id, last.command) == (low, common)
        assert len({job.ticket for job in (first, second, third, fourth, last)}) == 5
        b.finish(third, outcome="CANCELLED")
        a.finish(fourth)
        b.finish(last)
    print("PASS real TCP dispatch, exact command bytes, priority/FIFO, K=1 and K=2, owner checks")


def output_before_finish(binary):
    with tempfile.TemporaryDirectory(prefix="job-output-") as data, server(binary, data_dir=data) as s:
        s.request("QUEUE manual 10 0 true", "ERR VERB")
        job_id = s.submit("true")
        worker = s.worker(1)
        job = worker.job()
        assert job.id == job_id == "T1-1"
        worker.finish_only(job, expected="ERR OUTPUT")
        s.request(f"STATUS {job_id}", "STATUS RUNNING")
        assert not (Path(data) / "out" / f"{job_id}.out").exists()

        # A saved file from a previous attempt cannot satisfy the new ticket.
        worker.send(f"OUTPUT {job_id} {job.ticket} 3")
        worker.sock.sendall(b"old")
        worker.expect("OK OUTPUT")
        worker.send(f"REQUEUE {job_id} {job.ticket}")
        worker.expect("OK REQUEUE")
        retry = worker.job()
        assert retry.id == job_id and retry.ticket != job.ticket
        worker.finish_only(retry, expected="ERR OUTPUT")
        s.request(f"FETCH {job_id}", "ERR NOT READY")
        assert (Path(data) / "jobs.log").read_text().splitlines() == [
            f"SUBMIT {job_id} 10 0 true", f"STATE {job_id} RUNNING",
            f"STATE {job_id} QUEUED", f"STATE {job_id} RUNNING"]
        worker.finish(retry)
        s.request(f"FETCH {job_id}", "OUTPUT 0")
    print("PASS server-generated IDs and mandatory OUTPUT for each attempt, including empty output")


def disconnect_and_retry(binary):
    command = "sleep 4"
    with tempfile.TemporaryDirectory() as data, server(binary, data_dir=data) as s:
        a = s.worker(2)
        ids = [s.submit(command) for _ in range(2)]
        originals = [a.job(), a.job()]
        assert [job.id for job in originals] == ids
        b = s.worker(2)
        own_id = s.submit("echo own")
        own = b.job()
        assert own.id == own_id
        a.close()
        for old in originals:
            retried = b.job()
            assert retried.id == old.id and retried.ticket != old.ticket
            b.finish_only(old, expected="ERR STALE")
            b.finish(retried)
        b.finish(own)
        records = (Path(data) / "jobs.log").read_text().splitlines()
        assert sorted(r for r in records if r.endswith(" QUEUED")) == [
            f"STATE {job_id} QUEUED" for job_id in ids]
    print("PASS disconnect requeues only outstanding tickets, preserves FIFO, rejects stale completions")


def concurrent_cancel(binary):
    with server(binary) as s:
        worker = s.worker(2)
        for _ in range(2):
            s.submit("sleep 30")
        jobs = [worker.job(), worker.job()]
        clients = [s.peer(), s.peer()]
        # The STATUS connection is accepted after both cancellation sockets.
        # Make both requests readable in the same poll cycle.
        s.request(f"STATUS {jobs[0].id}", "STATUS RUNNING")
        os.kill(s.pid, signal.SIGSTOP)
        try:
            assert os.WIFSTOPPED(os.waitpid(s.pid, os.WUNTRACED)[1])
            for client, job in zip(clients, jobs):
                client.send(f"CANCEL {job.id}")
        finally:
            os.kill(s.pid, signal.SIGCONT)
        for client in clients:
            client.expect("OK CANCEL REQUESTED")
        assert {worker.read(), worker.read()} == {
            f"CANCEL {job.id} {job.ticket}" for job in jobs
        }
        for job in jobs:
            worker.finish(job, outcome="CANCELLED")
            s.request(f"STATUS {job.id}", "STATUS FINISHED CANCELLED")

        # Completion can win the race with cancellation. Repeated requests
        # must not send a second CANCEL or report a successful kill.
        s.submit("true")
        job = worker.job()
        waiting = s.peer()
        waiting.send(f"CANCEL WAIT {job.id}")
        worker.expect(f"CANCEL {job.id} {job.ticket}")
        s.request(f"CANCEL {job.id}", "OK CANCEL REQUESTED")
        s.request(f"STATUS {job.id}", "STATUS RUNNING")
        worker.finish(job)
        waiting.expect("ERR FINISHED")

        s.submit("sleep 30")
        job = worker.job()
        waiting = s.peer()
        waiting.send(f"CANCEL WAIT {job.id}")
        worker.expect(f"CANCEL {job.id} {job.ticket}")
        worker.close()
        waiting.expect("OK CANCELLED")
        s.request(f"STATUS {job.id}", "STATUS FINISHED CANCELLED")
        s.request(f"FETCH {job.id}", "OUTPUT 0")
    print("PASS simultaneous K=2 cancels, competing completion and worker loss during CANCEL WAIT")


def concurrency_and_framing(binary):
    command = "echo concurrent"
    with server(binary) as s:
        port = s.port
        slow = s.peer()
        slow.sock.sendall(b"WOR")
        for _ in range(130):
            s.peer()  # Keep idle connections open while other peers do work.
        clients = [s.peer() for _ in range(8)]
        for client in clients:
            client.sock.sendall(b"SUBMIT 10 0 ")
        for client in clients:
            client.send(command)
        ids = {submitted_id(client.read()) for client in clients}
        assert len(ids) == len(clients)
        slow.sock.sendall(b"KER 8\n")
        slow.expect("OK WORKER")
        jobs = [slow.job() for _ in range(8)]
        assert {j.id for j in jobs} == ids
        assert len({j.ticket for j in jobs}) == 8
        for job in jobs:
            slow.finish(job)
        s.request(f"SUBMIT 10 10 {command}", "ERR INVALID")
        s.request(f"SUBMIT 0 0 {command}", "ERR INVALID")
        extra_id = s.submit(command + " extra")
        extra = slow.job()
        assert (extra.id, extra.command) == (extra_id, command + " extra")
        slow.finish(extra)
        slow.sock.sendall(b"x" * 4096)
        slow.expect("ERR FRAME")
    with server(binary, port):
        pass
    print("PASS 130 idle peers, eight TCP producers, fragmented input, invalid header, SIGTERM and port reuse")


def fair_free_workers(binary):
    command = "echo balance"
    with server(binary) as s:
        workers = [s.worker(1), s.worker(1)]
        sequence = []
        for _ in range(6):
            job_id = s.submit(command)
            ready, _, _ = select.select([p.sock for p in workers], [], [], 2)
            assert len(ready) == 1
            index = next(i for i, peer in enumerate(workers) if peer.sock == ready[0])
            worker = workers[index]
            job = worker.job()
            assert job.id == job_id
            worker.finish(job)
            sequence.append(index)
        assert sequence[::2] == [sequence[0]] * 3
        assert sequence[1::2] == [1 - sequence[0]] * 3
    print("PASS alternating assignments when both workers have free slots")


def journal_replay(binary):
    with tempfile.TemporaryDirectory(prefix="job-replay-") as data:
        out = Path(data) / "out"
        out.mkdir()
        (out / "T1-8.out").write_bytes(b"stale")
        (out / "T1-2.out").write_bytes(b"saved")
        journal = Path(data) / "jobs.log"
        invalid_ids = ("J1234-1", "manual_label", "T7-9999", "T1-", "T1-0",
                       "T1-09999", "T1-9999x", "T1-18446744073709551616")
        with journal.open("w") as log:
            log.write("FINISH T1-8 DONE 1\nDROP T1-8\n"
                      "SUBMIT T1-8 12 3 echo first\n"
                      "SUBMIT T1-2 10 9 echo done\n"
                      "SUBMIT T1-2000 10 9 echo dropped\n")
            for job_id in invalid_ids:
                log.write(f"SUBMIT {job_id} 10 9 echo invalid\n")
            for i in range(1000, 2000):
                log.write(f"SUBMIT T1-{i} 10 9 true\n")
            for i in range(1000, 2000):
                log.write(f"FINISH T1-{i} DONE {i % 256}\n")
            log.write("SUBMIT T1-8 20 9 echo duplicate\n"
                      "FINISH T1-8 DONE 256\n"
                      "FINISH T1-2 DONE 0\nFINISH T1-2 CANCELLED\n"
                      "DROP T1-2000\nSUBMIT T1-2000 10 9 echo duplicate\nFINISH T1-2000 DONE 0\n"
                      "SUBMIT T1-4 10 3 echo second\n"
                      "STATE T1-4 RUNNING\nSTATE T1-4 QUEUED\n"
                      "SUBMIT T1-5000 0 1 invalid\n"
                      "SUBMIT T1-5 10 8 echo urgent\n")
        size = journal.stat().st_size
        with server(binary, data_dir=data) as s:
            assert journal.stat().st_size == size
            assert not (out / "T1-8.out").exists()
            assert (out / "T1-2.out").read_bytes() == b"saved"
            s.request("STATUS T1-8", "STATUS QUEUED")
            s.request("STATUS T1-2", "STATUS FINISHED CANCELLED")
            s.request("STATUS T1-2000", "ERR NOT FOUND")
            for job_id in invalid_ids:
                s.request(f"STATUS {job_id}", "ERR NOT FOUND")
            for i in (1000, 1512, 1999):
                s.request(f"STATUS T1-{i}", f"STATUS FINISHED DONE {i % 256}")
            s.request("SUBMIT 10 0 echo new", "OK SUBMIT T1-2001")
            worker = s.worker(4)
            jobs = [worker.job() for _ in range(4)]
            assert [j.id for j in jobs] == ["T1-5", "T1-8", "T1-4", "T1-2001"]
            assert (jobs[1].timeout, jobs[1].priority, jobs[1].command) == (12, 3, "echo first")
            for job in jobs:
                worker.finish(job)
            next_id = s.submit("echo next")
            assert next_id == "T1-2002"
            assert worker.job().id == next_id

        journal.write_text("SUBMIT T1-18446744073709551615 1 0 true\n")
        with server(binary, data_dir=data) as s:
            s.request("SUBMIT 10 0 echo new", "ERR ID_EXHAUSTED")
    print("PASS journal replay preserves outcomes, DROP, priority/FIFO, output and ID sequence")


def descriptor_cleanup(binary):
    command = "echo count"
    with server(binary) as s:
        worker = s.worker(1)
        fds = Path(f"/proc/{s.pid}/fd")
        before = len(list(fds.iterdir()))
        for _ in range(100):
            job_id = s.submit(command)
            job = worker.job()
            assert job.id == job_id
            worker.finish(job)
        after = len(list(fds.iterdir()))
        assert after == before, (before, after)
    print(f"PASS 100 handoffs and completions, server descriptors {before} before and {after} after")


if __name__ == "__main__":
    executable = str(Path(sys.argv[1]).resolve())
    for check in (capacity_and_policy, output_before_finish, disconnect_and_retry, concurrent_cancel,
                  concurrency_and_framing, fair_free_workers, journal_replay, descriptor_cleanup):
        check(executable)
