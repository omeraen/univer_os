#!/usr/bin/env python3
"""Worker (Person 2) tests against the REAL ./server plus a mock server for frames
the real server never produces. Usage: tests/test_worker.py ./server ./worker"""
import os, re, signal, socket, subprocess, sys, threading, time

SERVER, WORKER = sys.argv[1], sys.argv[2]
failures = 0

def check(cond, msg):
    global failures
    print(("  ok   " if cond else "  FAIL ") + msg)
    if not cond:
        failures += 1

def free_port():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p

class Proc:
    """A subprocess whose stdout is collected line by line."""
    def __init__(self, argv):
        self.p = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
        self.lines, self.cv = [], threading.Condition()
        threading.Thread(target=self._pump, daemon=True).start()
    def _pump(self):
        for line in self.p.stdout:
            with self.cv:
                self.lines.append(line.rstrip("\n")); self.cv.notify_all()
    def wait_line(self, pattern, timeout=15, start=0):
        end = time.time() + timeout
        with self.cv:
            while True:
                for l in self.lines[start:]:
                    m = re.search(pattern, l)
                    if m: return m
                left = end - time.time()
                if left <= 0: return None
                self.cv.wait(left)

def start_server():
    port = free_port()
    s = Proc([SERVER, str(port)])
    assert s.wait_line(r"listening on port")
    return s, port

def queue(port, job_id, timeout, prio, cmd):
    c = socket.create_connection(("127.0.0.1", port), 3)
    c.sendall(f"QUEUE {job_id} {timeout} {prio} {cmd}\n".encode())
    reply = c.makefile().readline().strip(); c.close()
    assert reply == "OK QUEUE", reply

def outcome(server, job_id, timeout=15):
    m = server.wait_line(rf"job finished id={re.escape(job_id)} worker=\d+ (.*)$", timeout)
    return m.group(1) if m else None

def pids(cmdline):  # exact command-line match
    r = subprocess.run(["pgrep", "-xf", cmdline], capture_output=True, text=True)
    return [int(x) for x in r.stdout.split()]

def live(pid):
    try:
        return open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()[0] not in "ZX"
    except OSError:
        return False

def fd_count(pid): return len(os.listdir(f"/proc/{pid}/fd"))
def zombies_of(pid):
    out = subprocess.run(["ps", "-o", "stat=", "--ppid", str(pid)], capture_output=True, text=True).stdout
    return sum(1 for l in out.split() if l.startswith("Z"))

# ---------------------------------------------------------------- real server
print("== real server: outcomes")
server, port = start_server()
BIG = "head -c 30000000 /dev/zero | tr '\\0' x | wc -c"
cmds = ["echo Hello", "exit 5", "sleep 2", "sleep 20", "kill -9 $$", "echo abc | tr a-z A-Z",
        "echo err >&2; echo out", BIG, "sleep 300 & sleep 300", 'echo "quoted  two  spaces"']
worker = Proc([WORKER, "127.0.0.1", str(port), "2"] + cmds)
check(worker.wait_line(r"registered K=2 offers=10") is not None, "worker registered K=2 with 10 offers")
for i, (cmd, t, want) in enumerate([
        ("echo Hello", 5, "DONE 0"), ("exit 5", 5, "DONE 5"), ("sleep 2", 5, "DONE 0"),
        ("sleep 20", 2, "KILLED TIMEOUT"), ("kill -9 $$", 5, "KILLED SIGNAL 9"),
        ("echo abc | tr a-z A-Z", 5, "DONE 0"), ("echo err >&2; echo out", 5, "DONE 0"),
        (BIG, 30, "DONE 0"), ('echo "quoted  two  spaces"', 5, "DONE 0")]):
    jid = f"T{i}"
    t0 = time.time(); queue(port, jid, t, 0, cmd)
    got = outcome(server, jid, 40)
    check(got == want, f"{cmd[:40]!r} timeout={t} -> {got} (want {want}, {time.time()-t0:.1f}s)")
check(worker.wait_line(r"output id=T6 ticket=\d+ bytes=8$") is not None, "stdout+stderr captured (8 bytes)")
check(worker.wait_line(r"output id=T7 ticket=\d+ bytes=\d+$") is not None, "30 MB pipeline job output counted")
check(worker.wait_line(r"output id=T8 ticket=\d+ bytes=20$") is not None, "exact quoting/spaces preserved (20 bytes)")
check(not pids("sleep 20"), "no 'sleep 20' left after timeout")

print("== real server: timeout kills the whole group (shell + descendants)")
queue(port, "G1", 2, 0, "sleep 300 & sleep 300"); time.sleep(0.5)
before = pids("sleep 300")
got = outcome(server, "G1"); time.sleep(0.3)
check(len(before) == 2 and got == "KILLED TIMEOUT", f"2 sleeps started, outcome {got}")
check(not [p for p in before if live(p)], "both descendants are dead")

print("== real server: concurrency limit K=2 with 3 jobs")
worker.p.terminate(); worker.p.wait(); 
worker = Proc([WORKER, "127.0.0.1", str(port), "2", "sleep 3.31"])
worker.wait_line(r"registered")
for n in range(3): queue(port, f"C{n}", 20, 0, "sleep 3.31")
peak, t_end = 0, time.time() + 4.5
while time.time() < t_end:
    peak = max(peak, len([p for p in pids("sleep 3.31") if live(p)])); time.sleep(0.02)
check(peak == 2, f"peak simultaneous jobs = {peak}")
check(all(outcome(server, f"C{n}", 15) == "DONE 0" for n in range(3)), "all three jobs finished DONE 0")

print("== real server: repeated jobs, no fd/zombie/memory growth")
worker.p.terminate(); worker.p.wait()
worker = Proc([WORKER, "127.0.0.1", str(port), "2", "echo rep; sleep 0 &", "echo x | cat"])
worker.wait_line(r"registered"); wp = worker.p.pid
fd0 = fd_count(wp)
for n in range(300):
    queue(port, f"R{n}", 5, n % 10, ["echo rep; sleep 0 &", "echo x | cat"][n % 2])
res = [outcome(server, f"R{n}", 60) for n in range(300)]
check(all(r is not None for r in res), "300 jobs finished")
time.sleep(0.3)
rss = int(re.search(r"VmRSS:\s+(\d+)", open(f"/proc/{wp}/status").read()).group(1))
check(fd_count(wp) == fd0, f"worker fds {fd0} -> {fd_count(wp)}")
check(zombies_of(wp) == 0, "no zombie children")
check(rss < 20000, f"worker RSS {rss} kB")
check(all(r == "DONE 0" for r in res), "every job DONE 0")

print("== real server: SIGTERM while a job runs")
worker.p.terminate(); worker.p.wait()
worker = Proc([WORKER, "127.0.0.1", str(port), "1", "sleep 31"]); worker.wait_line(r"registered")
queue(port, "S1", 60, 0, "sleep 31"); worker.wait_line(r"start id=S1"); time.sleep(0.3)
sp = pids("sleep 31"); worker.p.send_signal(signal.SIGTERM)
rc = worker.p.wait(10)
check(rc == 0, f"worker exit code {rc}")
check(sp and not [p for p in sp if live(p)], "job process killed and reaped")
check(worker.wait_line(r"stopped") is not None, "clean 'stopped' message")
check(server.wait_line(r"worker disconnected") is not None, "server saw the disconnect")
print("== real server: job requeued after disconnect runs on another worker")
w2 = Proc([WORKER, "127.0.0.1", str(port), "1", "sleep 31"]); w2.wait_line(r"registered")
check(w2.wait_line(r"start id=S1") is not None, "S1 reassigned to a new worker with a fresh ticket")
w2.p.terminate(); w2.p.wait()

print("== real server: SIGINT")
w3 = Proc([WORKER, "127.0.0.1", str(port), "1", "sleep 31"]); w3.wait_line(r"registered"); w3.wait_line(r"start id=S1")
w3.p.send_signal(signal.SIGINT); check(w3.p.wait(10) == 0, "SIGINT exits cleanly")

print("== real server: server disappears during execution")
server.p.terminate(); server.p.wait(); server, port = start_server()
w4 = Proc([WORKER, "127.0.0.1", str(port), "1", "sleep 32"]); w4.wait_line(r"registered")
queue(port, "D1", 60, 0, "sleep 32"); w4.wait_line(r"start id=D1"); time.sleep(0.3)
sp = pids("sleep 32"); server.p.send_signal(signal.SIGTERM)
rc = w4.p.wait(10)
check(rc == 1, f"worker exit code {rc} (1 = connection lost)")
check(sp and not [p for p in sp if live(p)], "processes stopped and reaped after server loss")
check(w4.wait_line(r"server closed the connection") is not None, "reports the lost connection")
check(not w4.wait_line(r"finished id=D1", 0.2), "no FINISH sent for a job of a lost connection")
server.p.terminate(); server.p.wait()

print("== CLI validation")
for argv, label in [([], "no args"), (["h", "5000", "0", "x"], "K=0"), (["h", "5000", "999", "x"], "K too big"),
                    (["h", "0", "1", "x"], "port 0"), (["h", "5000", "1"], "no commands"),
                    (["h", "5000", "1", ""], "empty command"), (["h", "5000", "1", "a\nb"], "newline in command")]:
    r = subprocess.run([WORKER] + argv, capture_output=True, text=True, timeout=5)
    check(r.returncode == 2, f"{label}: exit {r.returncode}")
r = subprocess.run([WORKER, "--help"], capture_output=True, text=True)
check(r.returncode == 0 and "Usage" in r.stdout, "--help")

# ---------------------------------------------------------------- mock server
class Mock:
    def __init__(self):
        self.l = socket.socket(); self.l.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.l.bind(("127.0.0.1", 0)); self.l.listen(1); self.port = self.l.getsockname()[1]
    def accept(self):
        self.c, _ = self.l.accept(); self.c.settimeout(15); self.buf = b""; return self
    def read(self):
        while b"\n" not in self.buf:
            d = self.c.recv(4096)
            if not d: return None
            self.buf += d
        line, _, self.buf = self.buf.partition(b"\n"); return line.decode()
    def send(self, s): self.c.sendall(s.encode())

print("== mock server: malformed frames, local limit, fragmentation, ERR STALE")
m = Mock()
w = Proc([WORKER, "127.0.0.1", str(m.port), "2", "sleep 2.71", "echo hi"])
m.accept()
check(m.read() == "WORKER 2", "sends WORKER 2"); m.send("OK WORKER\n")
check(m.read() == "OFFER sleep 2.71", "OFFER keeps exact text"); m.send("OK OFFER\n")
check(m.read() == "OFFER echo hi", "second OFFER"); m.send("OK OFFER\n")
w.wait_line(r"registered")
for bad in ["JOB", "JOB a", "JOB a b", "JOB x notnum 5 0 echo hi", "JOB x 1 0 0 echo hi", "JOB x 1 5 zz echo hi",
            "JOB x 1 5 0 ", "JOB x 1 5 0", "JOB  1 5 0 echo hi", "JOB x 99999999999999999999999 5 0 echo hi",
            "GARBAGE", "OK"]:
    m.send(bad + "\n")
m.send("JOB " + "i" * 70 + " 1 5 0 echo hi\n")
time.sleep(0.3)
check(w.p.poll() is None, "worker survived 13 malformed frames")
check(w.wait_line(r"malformed JOB") is not None, "malformed JOB frames reported and ignored")
for n in range(3): m.send(f"JOB J{n} {100+n} 30 0 sleep 2.71\n")
peak, t_end = 0, time.time() + 3
while time.time() < t_end:
    peak = max(peak, len([p for p in pids("sleep 2.71") if live(p)])); time.sleep(0.02)
check(peak == 2, f"3 jobs sent at once with K=2 -> peak {peak} simultaneous")
first = [m.read() for _ in range(2)]
check(sorted(x.rsplit(" ", 1)[0] for x in first) == ["FINISH J0 100 DONE", "FINISH J1 101 DONE"][:0] or
      all(re.fullmatch(r"FINISH J[012] 10[012] DONE 0", x) for x in first), f"FINISH frames {first}")
m.send("OK FINISH\n"); m.send("ERR STALE\n")           # one acknowledged, one rejected
third = m.read()
check(re.fullmatch(r"FINISH J[012] 10[012] DONE 0", third or ""), f"third FINISH {third}")
ids = {x.split()[1]: x.split()[2] for x in first + [third]}
check(ids == {"J0": "100", "J1": "101", "J2": "102"}, f"IDs and tickets match the JOB frames {ids}")
m.send("OK FINISH\n")
for byte in "JOB F1 7 5 0 echo hi\n": m.send(byte); time.sleep(0.002)   # one byte per write
check(m.read() == "FINISH F1 7 DONE 0", "byte-by-byte JOB frame handled")
m.send("JOB F2 8 5 0 echo hi\nJOB F3 9 5 0 echo hi\n")                  # two frames in one segment
got = sorted([m.read(), m.read()])
check(got == ["FINISH F2 8 DONE 0", "FINISH F3 9 DONE 0"], f"two frames in one TCP segment {got}")
check(w.p.poll() is None, "worker still alive after ERR STALE")
m.c.close()
check(w.p.wait(10) == 1, "closing the mock server ends the worker with code 1")

print("== mock server: registration errors")
m = Mock(); w = Proc([WORKER, "127.0.0.1", str(m.port), "1", "echo hi"]); m.accept(); m.read(); m.send("OK WORKER\n"); m.read(); m.send("OK OFFER\n")
w.wait_line(r"registered"); m.send("OK FINISH\n")
check(w.p.wait(10) == 1, "unsolicited OK (no request pending) -> worker exits 1")
for reply, label in [("ERR FULL\n", "ERR FULL on WORKER"), ("ERR VERB\n", "ERR VERB on WORKER")]:
    m = Mock(); w = Proc([WORKER, "127.0.0.1", str(m.port), "1", "echo hi"]); m.accept(); m.read(); m.send(reply)
    check(w.p.wait(10) == 1, f"{label} -> worker exits 1")
m = Mock(); w = Proc([WORKER, "127.0.0.1", str(m.port), "1", "echo hi"]); m.accept(); m.read(); m.send("OK WORKER\n"); m.read(); m.send("ERR INVALID\n")
check(w.p.wait(10) == 1, "ERR INVALID on OFFER -> worker exits 1")
m = Mock(); w = Proc([WORKER, "127.0.0.1", str(m.port), "1", "echo hi"]); m.accept(); m.read(); m.send("OK OFFER\n")
check(w.p.wait(10) == 1, "mismatched reply (OK OFFER for WORKER) -> worker exits 1")
m = Mock(); w = Proc([WORKER, "127.0.0.1", str(m.port), "1", "echo hi"]); m.accept(); m.read(); m.send("OK WORKER\n"); m.read(); m.send("OK OFFER\n")
w.wait_line(r"registered"); m.send("JOB X 1 5 0 " + "a" * 5000 + "\n")
check(w.p.wait(10) == 1, "oversized frame -> worker exits 1")

print("FAILED: %d" % failures if failures else "ALL PASSED")
sys.exit(1 if failures else 0)
