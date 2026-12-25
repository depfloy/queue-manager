"""The checks of test/e2e/compiled/run.sh, inside its container."""
import gzip, http.server, json, os, signal, subprocess, sys, threading, time

RT = sys.argv[1]
BASE = "/srv/app"
CONFIG = f"{BASE}/shared/depfloy-queue.json"
JOBS = f"{BASE}/shared/jobs.log"
batches, results = [], []


class Ingest(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        batches.append(json.loads(gzip.decompress(body) if self.headers.get("Content-Encoding") == "gzip" else body))
        self.send_response(200); self.end_headers(); self.wfile.write(b"{}")

    def log_message(self, *a): pass


server = http.server.ThreadingHTTPServer(("127.0.0.1", 18099), Ingest)
threading.Thread(target=server.serve_forever, daemon=True).start()


def check(cid, name, ok, detail=""):
    results.append(ok)
    print(f"{'PASS' if ok else 'FAIL'} {cid} {name}" + (f"  [{detail}]" if detail != "" else ""), flush=True)


def wait(seconds, probe):
    end = time.time() + seconds
    while True:
        value = probe()
        if value or time.time() > end:
            return value
        time.sleep(0.25)


def workers(match="queue:work"):
    """{pid: (command line, working directory)} of the app's live queue workers."""
    found = {}
    for pid in filter(str.isdigit, os.listdir("/proc")):
        try:
            argv = open(f"/proc/{pid}/cmdline").read().split("\0")
            if "queue:work" in argv and match in " ".join(argv) and open(f"/proc/{pid}/stat").read().split(") ")[1][0] != "Z":
                found[int(pid)] = (" ".join(argv).strip(), os.readlink(f"/proc/{pid}/cwd"))
        except OSError:
            pass
    return found


def jobs(kind):
    try:
        return [l.split() for l in open(JOBS) if l.startswith(kind)]
    except FileNotFoundError:
        return []


def dispatch(count, ms):
    open(JOBS, "w").close()
    p = subprocess.run(["./bin/app", "pool:dispatch", f"--count={count}", f"--ms={ms}"], cwd=f"{BASE}/current", stdin=subprocess.DEVNULL, capture_output=True, text=True)
    if p.returncode:
        sys.exit(f"ABORT dispatch: {(p.stdout + p.stderr)[-1500:]}")


pool = json.load(open(f"/in/pool-{RT}.json"))
pools = [pool]


def write():
    tmp = CONFIG + ".tmp"
    with open(tmp, "w") as f:
        json.dump({"project_dir": f"{BASE}/current", "runtime": RT, "console": ["./bin/app"], "socket": f"{BASE}/shared/depfloy-queue.sock",
                   "endpoint": "http://127.0.0.1:18099/ingest", "token": "e2e", "stats_interval": 5, "memory_reserve_mb": 64, "pools": pools}, f)
    os.chmod(tmp, 0o600)
    os.rename(tmp, CONFIG)


def apply(**changes):
    pool.update(changes)
    write()
    manager.send_signal(signal.SIGHUP)


def live(pid="1"):
    for b in reversed(batches):
        for p in b.get("pools") or []:
            if p["id"] == pid:
                return p


log = open("/build/manager.log", "w")
pool.update(processes=2, concurrency=2, sleep=1)
write()
manager = subprocess.Popen(["/in/depfloy-queue", "--config", CONFIG], stdout=log, stderr=log)

w = wait(20, lambda: (x := workers()) and len(x) == 2 and x) or workers()
time.sleep(12)
stay = workers()
check("C1", "two workers start and stay", len(w) == 2 and set(stay) == set(w), " | ".join(c for c, _ in w.values()) or open("/build/manager.log").read()[-600:])
check("C1", "in the live release", all(d.endswith("releases/1") for _, d in w.values()))

dispatch(4, 4000)
ok = wait(12, lambda: len(jobs("start")) == 4)
check("C2", "2 workers × concurrency 2 run 4 jobs at once", ok and len(jobs("done")) == 0, f"{len(jobs('start'))} started, {len(jobs('done'))} done")
check("C2", "all finish", wait(10, lambda: len(jobs("done")) == 4))

before = set(workers())
apply(processes=4)
grown = wait(10, lambda: len(workers()) == 4)
check("C3", "grows to 4, the first two untouched", grown and before <= set(workers()), len(workers()))

dispatch(8, 8000)
wait(12, lambda: len(jobs("start")) == 8)
apply(processes=1)
time.sleep(2)
mid = len(workers())
one = wait(30, lambda: len(workers()) == 1)
check("C4", "shrinks to 1 only after the jobs", mid == 4 and one, f"{mid} right after, {len(workers())} at the end")
check("C4", "no job cut short or run twice", len(jobs("done")) == 8 and len(jobs("start")) == 8, f"{len(jobs('start'))} started, {len(jobs('done'))} done")

apply(paused=True, processes=2)
check("C5", "paused: no workers", wait(20, lambda: not workers()))
dispatch(3, 100)
time.sleep(4)
check("C5", "paused: jobs wait", len(jobs("start")) == 0)
apply(paused=False)
check("C5", "resumed: they run", wait(20, lambda: len(jobs("done")) == 3))

wait(10, lambda: len(workers()) == 2)
old = set(workers())
dispatch(2, 10000)
wait(10, lambda: len(jobs("start")) == 2)
os.symlink("releases/2", f"{BASE}/next"); os.rename(f"{BASE}/next", f"{BASE}/current")
manager.send_signal(signal.SIGHUP)
fresh = wait(8, lambda: any(d.endswith("releases/2") for _, d in workers().values()))
check("C6", "a worker of the new release starts at once", fresh)
moved = wait(30, lambda: len(workers()) == 2 and all(d.endswith("releases/2") for _, d in workers().values()))
check("C6", "all move to it", moved and not (old & set(workers())), " | ".join(d for _, d in workers().values()))
check("C6", "the running jobs finish on the old one", {l[2] for l in jobs("done")} <= {str(p) for p in old} and len(jobs("done")) == 2, jobs("done"))

old = set(workers())
dispatch(2, 6000)
wait(10, lambda: len(jobs("start")) == 2)
apply(concurrency=3)
ok = wait(30, lambda: len(workers("--concurrency=3")) == 2 and len(workers()) == 2)
check("C7", "a concurrency change replaces the workers", ok and not (old & set(workers())))
check("C7", "without losing the running jobs", len(jobs("done")) == 2 and len(jobs("start")) == 2, f"{len(jobs('start'))} started, {len(jobs('done'))} done")

apply(processes=1, concurrency=1, max_jobs=3)
wait(20, lambda: len(workers("--max-jobs=3")) == 1)
dispatch(12, 50)
check("C7", "12 jobs through workers of 3 jobs each", wait(40, lambda: len(jobs("done")) == 12) and len({l[2] for l in jobs("done")}) >= 4, f"{len(jobs('done'))} jobs, {len({l[2] for l in jobs('done')})} processes")
time.sleep(17)
check("C7", "not a crash", live()["state"] == "running" and sum(p["crashes"] for b in batches for p in b.get("pools") or []) == 0, live()["state"])

pool.update(max_jobs=0)
apply(mode="auto", min=1, max=4, target_wait_seconds=5)
time.sleep(5)
dispatch(120, 700)
peak, end = 0, time.time() + 90
while time.time() < end and len(jobs("done")) < 120:
    peak = max(peak, len(workers())); time.sleep(0.5)
check("C8", "grows under load, not past the maximum", 1 < peak <= 4, f"peak {peak}")
check("C8", "every job once", len(jobs("done")) == 120 and len(jobs("start")) == 120, f"{len(jobs('start'))} started, {len(jobs('done'))} done")
check("C8", "back to the minimum", wait(300, lambda: len(workers()) == 1), len(workers()))
time.sleep(16)
decisions = [s for b in batches for s in b.get("scaling") or []]
check("C8", "decisions carry a reason", {"idle"} < {s["reason"] for s in decisions}, sorted({s["reason"] for s in decisions}))

pools.append({**pool, "id": "2", "name": "broken", "connection": "nope", "mode": "manual", "processes": 1})
apply()
check("C9", "an unknown connection is a crashing pool", wait(90, lambda: (live("2") or {}).get("state") == "crashing"), json.dumps({k: (live("2") or {}).get(k) for k in ("state", "last_exit", "crashes")}))
check("C9", "the other pool keeps its worker", len(workers("queue:work redis")) == 1)
pools.pop()

apply(mode="manual", processes=2)
wait(15, lambda: len(workers()) == 2)


def failed(name, *args):
    """depfloy:queue-failed exactly as the platform runs it; run.sh reads the raw output with the platform's parser."""
    words = " ".join(f"'{a}'" for a in ("./bin/app", *args))
    out = subprocess.run(["sh", "-c", f"cd '{BASE}/current' && {words} </dev/null 2>&1"], capture_output=True, text=True).stdout
    open(f"/out/{RT}-{name}.txt", "w").write(out)
    for line in reversed(out.splitlines()):
        if line.strip().startswith("{"):
            return json.loads(line)
    return {}


dispatch(2, 1)
wait(15, lambda: len(jobs("start")) == 2)
time.sleep(2)
rows = failed("list", "depfloy:queue-failed", "list", "--limit=50").get("jobs") or []
check("C12", "both failed jobs are listed", len(rows) == 2, json.dumps(rows[:1]))
ids = [str(r["id"]) for r in rows] + ["none", "none"]
failed("show", "depfloy:queue-failed", "show", ids[0])
open(f"{BASE}/shared/fixed", "w").close()
retry = failed("retry", "depfloy:queue-failed", "retry", ids[0])
check("C12", "a retried job runs", retry.get("done") == 1 and wait(15, lambda: len(jobs("done")) == 1), json.dumps(retry))
failed("forget", "depfloy:queue-failed", "forget", ids[1])
failed("missing", "depfloy:queue-failed", "show", ids[1])
failed("unknown", "depfloy:queue-nope", "list")

dispatch(2, 6000)
wait(10, lambda: len(jobs("start")) == 2)
manager.send_signal(signal.SIGTERM)
code = manager.wait(60)
check("C10", "the manager waits for the jobs and exits 0", code == 0 and len(jobs("done")) == 2, f"exit {code}, {len(jobs('done'))} done")
check("C10", "no worker left", not workers())
total = sum(j.get("succeeded", 0) for b in batches for j in b.get("jobs") or [])
check("C10", "every finished job was reported", total == 4 + 8 + 3 + 2 + 2 + 12 + 120 + 2 + 1, f"{total} of 154")

manager = subprocess.Popen(["/in/depfloy-queue", "--config", CONFIG], stdout=log, stderr=log)
up = wait(20, lambda: len(workers()) == 2)
manager.kill(); manager.wait()
check("C11", "kill -9 of the manager leaves no worker", up and wait(20, lambda: not workers()), len(workers()))

bad = results.count(False)
print(f"\nRESULT {RT}: {len(results) - bad} passed, {bad} failed")
if bad:
    print(open("/build/manager.log").read()[-3000:])
sys.exit(1 if bad else 0)
