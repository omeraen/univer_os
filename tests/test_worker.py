#!/usr/bin/env python3
import os
import re
import shlex
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import contextmanager
from pathlib import Path

SERVER, WORKER = sys.argv[1], sys.argv[2]
CLIENT = sys.argv[3] if len(sys.argv) > 3 else "./client"
ROOT = Path(__file__).resolve().parent.parent


class Proc:
    def __init__(self, argv, env):
        self.p = subprocess.Popen(argv, cwd=ROOT, env=env, stdout=subprocess.PIPE,
                                  stderr=subprocess.STDOUT, text=True, bufsize=1)
        self.lines, self.cv = [], threading.Condition()
        threading.Thread(target=self._pump, daemon=True).start()

    def _pump(self):
        for line in self.p.stdout:
            with self.cv:
                self.lines.append(line.rstrip("\n"))
                self.cv.notify_all()

    def wait_line(self, pattern, timeout=10):
        end = time.monotonic() + timeout
        with self.cv:
            while True:
                for line in self.lines:
                    if re.search(pattern, line):
                        return line
                left = end - time.monotonic()
                if left <= 0:
                    return None
                self.cv.wait(left)

    def stop(self, sig=signal.SIGTERM, timeout=8):
        if self.p.poll() is None:
            self.p.send_signal(sig)
        return self.p.wait(timeout=timeout)

    def text(self):
        with self.cv:
            return "\n".join(self.lines)


def check(condition, message):
    print(("  ok   " if condition else "  FAIL ") + message)
    if not condition:
        raise AssertionError(message)


def client(env, *args, raw=False, timeout=35):
    result = subprocess.run([CLIENT, *map(str, args)], cwd=ROOT, env=env,
                            capture_output=True, timeout=timeout)
    if raw:
        return result
    return result.returncode, result.stdout.decode(errors="replace").strip(), result.stderr.decode(errors="replace")


def make_env(data_dir):
    env = os.environ.copy()
    env.update({
        "LC_ALL": "C",
        "UNIVER_OS_BIND_ADDR": "127.0.0.1",
        "UNIVER_OS_JOURNAL": str(Path(data_dir) / "jobs.log"),
        "UNIVER_OS_OUTPUT_DIR": str(Path(data_dir) / "out"),
    })
    return env


def start_server(env, port=0):
    server = Proc([SERVER, str(port)], env)
    first = server.wait_line(r"server: listening on port \d+", timeout=5)
    assert first, server.text()
    port = int(re.search(r"port (\d+)", first).group(1))
    return server, port


def start_worker(env, port, k=None):
    argv = [WORKER, "127.0.0.1", str(port)]
    if k is not None:
        argv.append(str(k))
    worker = Proc(argv, env)
    line = worker.wait_line(r"worker: registered", timeout=8)
    assert line, worker.text()
    expected = f"worker: connected to 127.0.0.1:{port}, K={k if k is not None else 1}"
    assert worker.lines[0] == expected, (worker.lines[0], expected)
    return worker, line


def submit(env, port, command, timeout=20, priority=None):
    args = ["127.0.0.1", port, "submit", command, timeout]
    if priority is not None:
        args.append(priority)
    rc, output, error = client(env, *args)
    assert rc == 0 and re.fullmatch(r"T1-[1-9][0-9]*", output), (rc, output, error)
    return output


def status(env, port, job_id):
    rc, output, error = client(env, "127.0.0.1", port, "status", job_id)
    assert rc == 0 and output.startswith(f"{job_id} "), (rc, output, error)
    return output


def fetch(env, port, job_id):
    result = client(env, "127.0.0.1", port, "fetch", job_id, raw=True)
    assert result.returncode == 0, (job_id, result.returncode, result.stderr)
    return result.stdout


def wait_finished(env, port, job_id, timeout=20):
    end = time.monotonic() + timeout
    latest = ""
    while time.monotonic() < end:
        latest = status(env, port, job_id)
        if not latest.endswith(" QUEUED") and not latest.endswith(" RUNNING"):
            return latest
        time.sleep(0.05)
    raise AssertionError(f"{job_id} did not finish: {latest}")


def read_line(sock):
    buf = bytearray()
    while not buf.endswith(b"\n"):
        chunk = sock.recv(1)
        if not chunk:
            raise AssertionError("mock worker closed connection")
        buf.extend(chunk)
    return bytes(buf[:-1]).decode()


@contextmanager
def paused(proc):
    proc.p.send_signal(signal.SIGSTOP)
    try:
        assert os.WIFSTOPPED(os.waitpid(proc.p.pid, os.WUNTRACED)[1])
        yield
    finally:
        proc.p.send_signal(signal.SIGCONT)


@contextmanager
def worker_pair():
    with tempfile.TemporaryDirectory(prefix="worker-stall-") as data:
        env = make_env(data)
        server, port = start_server(env)
        worker = None
        try:
            worker, _ = start_worker(env, port)
            yield env, server, port, worker
        finally:
            server.stop()
            if worker:
                worker.stop()


def check_cancel_timeout():
    with worker_pair() as (env, server, port, worker):
        print("== CANCEL while the worker is paused")
        job = submit(env, port, "exec sleep 30", timeout=40)
        assert worker.wait_line(rf"start id={job} ")
        assert server.wait_line(rf"job assigned id={job} ")
        with paused(worker):
            before = server.text().count("client connected")
            rc, out, err = client(env, "127.0.0.1", port, "cancel", job, timeout=4)
            check(rc == 1 and not out and "TIMEOUT" in err,
                  "no success is reported without a confirmed cancellation")
            check(server.text().count("client connected") == before + 1,
                  "cancel uses exactly one connection")
            check(status(env, port, job) == f"{job} RUNNING", "unconfirmed job is still RUNNING")
        check(wait_finished(env, port, job, 3) == f"{job} CANCELLED",
              "the original request still reaches the resumed worker")


def check_shutdown_timeout(output_bytes):
    with worker_pair() as (env, server, port, worker):
        print(f"== SIGTERM while the server is paused ({output_bytes} output bytes)")
        pidfile = Path(env["UNIVER_OS_JOURNAL"]).with_name("child.pid")
        command = f"echo $$ > {shlex.quote(str(pidfile))} && exec sleep 30"
        if output_bytes:
            command = f"head -c {output_bytes} /dev/zero && " + command
        job = submit(env, port, command, timeout=40)
        deadline = time.monotonic() + 5
        while not pidfile.exists() or not pidfile.stat().st_size:
            if time.monotonic() >= deadline:
                raise AssertionError(f"{job} did not start")
            time.sleep(0.01)
        child = Path("/proc") / pidfile.read_text().strip()
        assert child.exists()
        with paused(server):
            start = time.monotonic()
            rc = worker.stop(timeout=2)
            elapsed = time.monotonic() - start
            check(rc == 0 and elapsed < 2 and not child.exists(),
                  f"worker reaps the child and exits without server replies ({elapsed:.3f}s)")
        if not output_bytes:
            check(wait_finished(env, port, job, 3) == f"{job} KILLED SIGNAL 9",
                  "the worker sent FINISH before giving up on acknowledgements")


def check_default_worker():
    print("== Default command execution and Team 1 IDs")
    with tempfile.TemporaryDirectory(prefix="worker-default-") as data:
        env = make_env(data)
        server, port = start_server(env)
        worker = None
        try:
            worker, line = start_worker(env, port)
            check(line == "worker: registered K=1", "./worker host port defaults to K=1")
            a = submit(env, port, "exit 3", 10)
            b = submit(env, port, "ls /nonexistent", 10)
            check((a, b) == ("T1-1", "T1-2"), "new journal starts with consecutive Team 1 IDs")
            check(wait_finished(env, port, a, 4) == f"{a} DONE 3", "shell exit code is preserved")
            check(wait_finished(env, port, b, 4) == f"{b} DONE 2" and
                  b"No such file" in fetch(env, port, b),
                  "failed command captures stderr")
            pipeline = submit(env, port, "printf '%s' 'a b' | tr a-z A-Z", 10)
            check(wait_finished(env, port, pipeline, 4) == f"{pipeline} DONE 0" and
                  fetch(env, port, pipeline) == b"A B",
                  "commands preserve quotes, spaces and pipelines")
            long_job = submit(env, port, "sleep 100", 2)
            check(wait_finished(env, port, long_job, 4) == f"{long_job} KILLED TIMEOUT",
                  "sleep 100 times out on the default worker")
        finally:
            if worker:
                worker.stop()
            server.stop()


def check_crash_recovery():
    print("== Row 13: restart on the same port after SIGKILL")
    with tempfile.TemporaryDirectory(prefix="worker-crash-") as data:
        env = make_env(data)
        server, port = start_server(env)
        worker = None
        try:
            worker, _ = start_worker(env, port, 1)
            a = submit(env, port, "echo a", 10)
            assert wait_finished(env, port, a, 2) == f"{a} DONE 0"
            b = submit(env, port, "sleep 4", 20)
            c = submit(env, port, "echo c", 10)
            assert worker.wait_line(rf"start id={b} ", timeout=2)
            check(status(env, port, b) == f"{b} RUNNING" and status(env, port, c) == f"{c} QUEUED",
                  "one completed, one running and one queued when the server dies")
            journal = Path(env["UNIVER_OS_JOURNAL"])
            before = [f"SUBMIT {a} 10 0 echo a", f"STATE {a} RUNNING", f"FINISH {a} DONE 0",
                      f"SUBMIT {b} 20 0 sleep 4", f"STATE {b} RUNNING", f"SUBMIT {c} 10 0 echo c"]
            check(journal.read_text().splitlines() == before,
                  "the live journal distinguishes the running job from the queued job")
            server.stop(signal.SIGKILL)
            worker.stop()
            server, _ = start_server(env, port)
            check(all(status(env, port, j) == f"{j} QUEUED" for j in (b, c)),
                  "both unfinished jobs return to the queue")
            check(journal.read_text().splitlines() == before + [f"STATE {b} QUEUED"],
                  "restart records only the interrupted attempt's return to the queue")
            worker, _ = start_worker(env, port, 1)
            first = worker.wait_line(r"worker: start id=", timeout=2)
            check(first and first.startswith(f"worker: start id={b} "),
                  "replay preserves FIFO order for equal priorities")
            for job in (a, b, c):
                check(wait_finished(env, port, job, 12) == f"{job} DONE 0", f"{job} completed")
            for job, expected in ((a, b"a\n"), (c, b"c\n")):
                check(fetch(env, port, job) == expected, f"{job} output restored")
            d = submit(env, port, "echo d", 10)
            check((a, b, c, d) == ("T1-1", "T1-2", "T1-3", "T1-4"),
                  "next ID continues the sequence after SIGKILL")
            assert wait_finished(env, port, d, 2) == f"{d} DONE 0"
        finally:
            if worker:
                worker.stop()
            server.stop()


def main():
    check_default_worker()
    check_crash_recovery()
    check_cancel_timeout()
    check_shutdown_timeout(0)
    check_shutdown_timeout(16 * 1024 * 1024)
    with tempfile.TemporaryDirectory(prefix="worker-tests-") as data:
        env = make_env(data)

        print("== Worker CLI contract")
        bad_port = subprocess.run([WORKER, "127.0.0.1", "0"], cwd=ROOT, env=env, capture_output=True)
        bad_k = subprocess.run([WORKER, "127.0.0.1", "5000", "0"], cwd=ROOT, env=env, capture_output=True)
        bad_k_text = subprocess.run([WORKER, "127.0.0.1", "5000", "abc"], cwd=ROOT, env=env, capture_output=True)
        bad_k_range = subprocess.run([WORKER, "127.0.0.1", "5000", "257"], cwd=ROOT, env=env, capture_output=True)
        help_result = subprocess.run([WORKER, "--help"], cwd=ROOT, env=env, capture_output=True, text=True)
        extra_arg = subprocess.run([WORKER, "127.0.0.1", "5000", "1", "extra"],
                                   cwd=ROOT, env=env, capture_output=True)
        check(extra_arg.returncode == 2, "worker rejects arguments after K")
        check(bad_port.returncode == 2, "invalid port rejected")
        check(bad_k.returncode == 2 and bad_k_text.returncode == 2 and bad_k_range.returncode == 2,
              "invalid K rejected")
        check(help_result.returncode == 0 and "[K]" in help_result.stdout, "--help documents optional K")

        print("== Client CLI contract checks")
        closed_sock = socket.socket()
        closed_sock.bind(("127.0.0.1", 0))
        closed_port = closed_sock.getsockname()[1]
        closed_sock.close()
        conn_fail = client(env, "127.0.0.1", closed_port, "status", "T12-1", raw=True)
        check(conn_fail.returncode == 3 and conn_fail.stdout == b"" and
              f"client: cannot connect to 127.0.0.1:{closed_port}" in conn_fail.stderr.decode(),
              "cannot connect prints required stderr message and exits with 3")
        client_help = subprocess.run([CLIENT, "--help"], cwd=ROOT, env=env, capture_output=True, text=True)
        check(client_help.returncode == 0 and "submit" in client_help.stdout, "client --help succeeds")
        bad_client = subprocess.run([CLIENT, "127.0.0.1", "0", "status", "T12-1"],
                                    cwd=ROOT, env=env, capture_output=True)
        check(bad_client.returncode == 2, "client rejects invalid port with exit 2")

        print("== Unknown IDs and cancellation before a worker connects")
        server, port = start_server(env)
        unk_status = client(env, "127.0.0.1", port, "status", "T12-99999", raw=True)
        unk_cancel = client(env, "127.0.0.1", port, "cancel", "T12-99999", raw=True)
        unk_fetch = client(env, "127.0.0.1", port, "fetch", "T12-99999", raw=True)
        check(unk_status.returncode == 2 and unk_status.stdout.decode().strip() == "T12-99999 UNKNOWN" and
              unk_cancel.returncode == 2 and unk_cancel.stdout.decode().strip() == "T12-99999 UNKNOWN" and
              unk_fetch.returncode == 2 and unk_fetch.stdout.decode().strip() == "T12-99999 UNKNOWN",
              "unknown job ID prints <id> UNKNOWN and exits with 2 across verbs")
        queued = submit(env, port, "echo waiting")
        check(status(env, port, queued) == f"{queued} QUEUED", "job waits while no worker is connected")
        unfinished_fetch = client(env, "127.0.0.1", port, "fetch", queued, raw=True)
        check(unfinished_fetch.returncode == 1 and unfinished_fetch.stdout == b"" and
              unfinished_fetch.stderr.decode().strip() == f"{queued} NOT FINISHED",
              "fetch on unfinished job prints <id> NOT FINISHED to stderr and nothing to stdout")
        rc, output, _ = client(env, "127.0.0.1", port, "cancel", queued)
        check(rc == 0 and output == f"{queued} CANCELLED", "queued job can be cancelled")
        check(status(env, port, queued) == f"{queued} CANCELLED", "queued cancellation is terminal")

        print("== Worker registration, parallel slots and priority queue")
        idle, _ = start_worker(env, port)
        check(idle.stop() == 0, "idle worker shuts down cleanly")

        release = Path(data) / "release"
        hold = f"while [ ! -f {shlex.quote(str(release))} ]; do sleep 0.05; done"
        high = submit(env, port, hold, priority=9)
        hello = submit(env, port, "echo Hello")
        mid = submit(env, port, hold, priority=3)
        worker, worker_line = start_worker(env, port, 2)
        check("K=2" in worker_line, "./worker host port 2 registers K=2")
        try:
            for job, priority in ((high, 9), (mid, 3)):
                line = worker.wait_line(rf"worker: start id={job} ", timeout=5)
                check(line and f" priority={priority} " in line,
                      f"K=2 starts {job} with priority {priority}")
            check(status(env, port, hello) == f"{hello} QUEUED",
                  "priority 0 stays queued while both higher-priority jobs run")
        finally:
            release.touch()
        for job in (high, mid):
            check(wait_finished(env, port, job) == f"{job} DONE 0", f"{job} completes after release")

        print("== Output/FETCH end-to-end")
        check(wait_finished(env, port, hello) == f"{hello} DONE 0", "echo Hello reaches DONE 0")
        check(fetch(env, port, hello) == b"Hello\n", "fetch returns byte-exact stdout")

        both = submit(env, port, "printf 'out\\n'; printf 'err\\n' >&2")
        check(wait_finished(env, port, both) == f"{both} DONE 0", "stdout and stderr task completed")
        check(fetch(env, port, both) == b"out\nerr\n", "fetch preserves stdout and stderr bytes in write order")

        binary = submit(env, port, "printf 'A\\000B'")
        check(wait_finished(env, port, binary) == f"{binary} DONE 0" and
              fetch(env, port, binary) == b"A\x00B", "binary NUL bytes survive OUTPUT and FETCH")

        big = submit(env, port, "head -c 3000000 /dev/zero | tr '\\0' x", timeout=30)
        check(wait_finished(env, port, big, timeout=30) == f"{big} DONE 0", "multi-megabyte result finishes")
        check(fetch(env, port, big) == b"x" * 3_000_000,
              "3 MB result crosses multiple TCP reads and is fetched intact")

        print("== CANCEL of a running process")
        cancel_id = submit(env, port, "sleep 30", timeout=40)
        check(worker.wait_line(rf"start id={re.escape(cancel_id)}", timeout=5) is not None,
              "running task reached executor")
        rc, output, _ = client(env, "127.0.0.1", port, "cancel", cancel_id)
        check(rc == 0 and output == f"{cancel_id} CANCELLED", "server forwards CANCEL and client settles on CANCELLED")
        check(status(env, port, cancel_id) == f"{cancel_id} CANCELLED", "worker kills process and reports CANCELLED")
        rc, output, _ = client(env, "127.0.0.1", port, "cancel", cancel_id)
        check(rc == 1 and output == f"{cancel_id} ALREADY FINISHED", "repeated cancel of completed task is rejected")

        print("== Worker disconnect during cancellation")
        check(worker.stop() == 0, "real Worker is stopped before the disconnect scenario")
        disconnect_peer = socket.create_connection(("127.0.0.1", port), timeout=5)
        disconnect_peer.sendall(b"WORKER 1\n")
        check(read_line(disconnect_peer) == "OK WORKER", "mock cancellation peer registered")
        disconnect_cancel_id = submit(env, port, "sleep 30", timeout=40)
        assignment = read_line(disconnect_peer)
        check(assignment.startswith(f"JOB {disconnect_cancel_id} "),
              "mock peer received the cancellation test assignment")
        raw_cancel = socket.create_connection(("127.0.0.1", port), timeout=5)
        raw_cancel.sendall(f"CANCEL {disconnect_cancel_id}\n".encode())
        check(read_line(raw_cancel) == "OK CANCEL REQUESTED", "Server accepted cancellation before disconnect")
        raw_cancel.close()
        cancel_frame = read_line(disconnect_peer)
        check(cancel_frame.startswith(f"CANCEL {disconnect_cancel_id} "),
              "Server forwarded CANCEL to the owning peer")
        disconnect_peer.close()
        end = time.monotonic() + 5
        disconnected_status = ""
        while time.monotonic() < end:
            disconnected_status = status(env, port, disconnect_cancel_id)
            if disconnected_status == f"{disconnect_cancel_id} QUEUED":
                break
            time.sleep(0.05)
        check(disconnected_status == f"{disconnect_cancel_id} QUEUED",
              "disconnect during CANCEL releases reservation and requeues the task")
        rc, output, _ = client(env, "127.0.0.1", port, "cancel", disconnect_cancel_id)
        check(rc == 0 and output == f"{disconnect_cancel_id} CANCELLED",
              "requeued task remains cancellable after Worker disconnect")
        worker, _ = start_worker(env, port, 2)

        print("== Graceful Worker SIGTERM reports KILLED SIGNAL 9")
        shutdown_id = submit(env, port, "sleep 30", timeout=40)
        check(worker.wait_line(rf"start id={re.escape(shutdown_id)}", timeout=5) is not None,
              "shutdown test task is executing")
        worker_rc = worker.stop(signal.SIGTERM, timeout=2)
        check(worker_rc == 0, "Worker exits cleanly after sending final results")
        final_status = wait_finished(env, port, shutdown_id)
        check(final_status == f"{shutdown_id} KILLED SIGNAL 9", "Server commits KILLED SIGNAL 9")

        spare, _ = start_worker(env, port, 1)
        time.sleep(0.4)
        check(status(env, port, shutdown_id) == f"{shutdown_id} KILLED SIGNAL 9",
              "shutdown task is not requeued to another Worker")
        check(spare.wait_line(rf"start id={re.escape(shutdown_id)}", timeout=0.2) is None,
              "no second Worker executes the killed task")
        spare.stop()

        print("== Journal recovery and persistent FETCH")
        server.stop()
        server, port = start_server(env)
        check(status(env, port, hello) == f"{hello} DONE 0", "completed status survives Server restart")
        check(fetch(env, port, hello) == b"Hello\n", "saved output survives Server restart")

        interrupted_worker, _ = start_worker(env, port, 2)
        interrupted = submit(env, port, "sleep 30", timeout=40)
        check(interrupted_worker.wait_line(rf"start id={re.escape(interrupted)}", timeout=5) is not None,
              "job is running when Server is shut down")
        server.stop()
        interrupted_worker.p.wait(timeout=8)
        check(interrupted_worker.p.returncode != 0,
              "Worker detects Server shutdown and stops without sending FINISH")

        orphan_temp = Path(env["UNIVER_OS_OUTPUT_DIR"]) / ".orphan-123.tmp"
        orphan_temp.write_bytes(b"partial output from an interrupted transfer")
        server, port = start_server(env)
        check(not orphan_temp.exists(), "startup recovery removes abandoned OUTPUT temporary files")
        check(status(env, port, interrupted) == f"{interrupted} QUEUED",
              "unfinished running job is restored to queue after Server restart")
        recovery_worker, _ = start_worker(env, port, 1)
        check(recovery_worker.wait_line(rf"start id={re.escape(interrupted)}", timeout=5) is not None,
              "recovered interrupted job is reassigned")
        rc, output, _ = client(env, "127.0.0.1", port, "cancel", interrupted)
        check(rc == 0 and output == f"{interrupted} CANCELLED",
              "recovered running job accepts cancellation")
        check(status(env, port, interrupted) == f"{interrupted} CANCELLED",
              "recovered running job completes cancellation")
        recovery_worker.stop()

        pending = submit(env, port, "echo recovered")
        text = "abc  def " * 1600
        large = submit(env, port, f"printf '%s' '{text}'")
        check(status(env, port, pending) == f"{pending} QUEUED", "new job is queued without a connected Worker")
        server.stop()
        # Simulate an incomplete long submission at the end of the journal.
        with open(env["UNIVER_OS_JOURNAL"], "ab") as log:
            log.write(b"BEGIN 9000\nPART SUBMIT T1-99999 10 0 echo incomplete\n")
        server, port = start_server(env)
        rc, output, _ = client(env, "127.0.0.1", port, "status", "T1-99999")
        check(rc == 2 and output == "T1-99999 UNKNOWN",
              "recovery ignores an incomplete submission")
        check(status(env, port, pending) == f"{pending} QUEUED",
              "unfinished queued job is restored from journal after Server restart")
        recovery_worker, _ = start_worker(env, port, 1)
        check(wait_finished(env, port, pending) == f"{pending} DONE 0",
              "recovered queued job is assigned and completed")
        check(fetch(env, port, pending) == b"recovered\n",
              "output from recovered queued job is fetchable")
        check(wait_finished(env, port, large) == f"{large} DONE 0" and
              fetch(env, port, large) == text.encode(),
              "a multi-record command survives restart and runs byte-for-byte")
        recovery_worker.stop()
        server.stop()

    print("ALL WORKER/CLIENT INTEGRATION CHECKS PASSED")


if __name__ == "__main__":
    main()
