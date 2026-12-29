package e2e

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// Pools run against the queue on disk in fakeconsole/work.go. Production
// intervals are cut by about ten.
var poolFlags = []string{
	"--pool-tick=100ms", "--scale-interval=500ms", "--scale-window=4s", "--scale-up-cooldown=1s",
	"--scale-down-cooldown=1s", "--scale-down-after=4s", "--scale-sample-max-age=4s",
	"--worker-healthy-after=1s", "--worker-warmup=1s", "--freeze-max-age=6s",
}

type poolRig struct {
	*manager
	p    *platform
	qdir string
	n    int
}

type poolRow struct {
	ID        string  `json:"id"`
	State     string  `json:"state"`
	Running   int     `json:"running"`
	Draining  int     `json:"draining"`
	Target    int     `json:"target"`
	Wanted    int     `json:"wanted"`
	LimitedBy *string `json:"limited_by"`
	Frozen    bool    `json:"frozen"`
	RSS       int64   `json:"rss_bytes"`
	Started   int64   `json:"started"`
	Crashes   int64   `json:"crashes"`
	Killed    int64   `json:"killed"`
	LastExit  *string `json:"last_exit"`
	Workers   []struct {
		PID   int    `json:"pid"`
		State string `json:"state"`
	} `json:"workers"`
}

type scaleRow struct {
	TS        int64  `json:"ts"`
	Pool      string `json:"pool"`
	From      int    `json:"from"`
	To        int    `json:"to"`
	Reason    string `json:"reason"`
	LimitedBy string `json:"limited_by"`
}

type poolBatch struct {
	Release string     `json:"release"`
	Held    bool       `json:"held"`
	Pools   []poolRow  `json:"pools"`
	Scaling []scaleRow `json:"scaling"`
	Workers struct {
		Processes int `json:"processes"`
	} `json:"workers"`
}

func manual(id, queue string, n int) map[string]any {
	return map[string]any{"id": id, "name": id, "connection": "sim", "queues": []string{queue}, "mode": "manual",
		"processes": n, "sleep": 1, "tries": 1, "timeout": 60, "memory": 128, "stop_wait_seconds": 20}
}

func auto(id, queue string, lo, hi, target int) map[string]any {
	p := manual(id, queue, 0)
	delete(p, "processes")
	p["mode"], p["min"], p["max"], p["target_wait_seconds"] = "auto", lo, hi, target
	return p
}

func newPoolRig(t *testing.T, scenario string, flags []string, pools ...map[string]any) *poolRig {
	t.Helper()
	p := newPlatform(t, always(200))
	q := tempDir(t)
	m := newManager(t, scenario, mgrOpts{platformURL: p.URL(), interval: 1, skipStart: true,
		flags: append(slices.Clone(poolFlags), flags...)})
	r := &poolRig{manager: m, p: p, qdir: q}
	r.release("r1")
	current := filepath.Join(m.dir, "current")
	m.env = []string{"FAKE_QDIR=" + q, "FAKE_CURRENT=" + current}
	m.cfg["project_dir"] = current
	r.setPools(pools...)
	return r
}

// release points `current` at another directory the way a deploy does.
func (r *poolRig) release(name string) {
	dir := filepath.Join(r.dir, name)
	os.MkdirAll(dir, 0o755)
	tmp := filepath.Join(r.dir, "current.tmp")
	os.Symlink(dir, tmp)
	if err := os.Rename(tmp, filepath.Join(r.dir, "current")); err != nil {
		r.t.Fatal(err)
	}
}

func (r *poolRig) setPools(pools ...map[string]any) {
	for _, p := range pools {
		for _, q := range p["queues"].([]string) {
			for _, s := range []string{"pending", "reserved", "done"} {
				os.MkdirAll(filepath.Join(r.qdir, q, s), 0o755)
			}
		}
	}
	r.cfg["pools"] = pools
	r.writeConfig(r.cfg)
}

func (r *poolRig) reload(pools ...map[string]any) {
	r.setPools(pools...)
	r.signal(syscall.SIGHUP)
}

func (r *poolRig) behave(queue, b string) {
	os.WriteFile(filepath.Join(r.qdir, queue, "behaviour"), []byte(b), 0o644)
}

func (r *poolRig) push(queue string, n int, d time.Duration) {
	for range n {
		r.n++
		name := fmt.Sprintf("%06d", r.n)
		tmp := filepath.Join(r.qdir, queue, "."+name)
		os.WriteFile(tmp, []byte(fmt.Sprint(d.Milliseconds())), 0o644)
		os.Rename(tmp, filepath.Join(r.qdir, queue, "pending", name))
	}
}

func (r *poolRig) count(queue, state string) int {
	e, _ := os.ReadDir(filepath.Join(r.qdir, queue, state))
	return len(e)
}

func (r *poolRig) workers(queue string) []int {
	var out []int
	for _, e := range r.workEvents("work", queue) {
		if pidAlive(e.Pid) {
			out = append(out, e.Pid)
		}
	}
	return out
}

type workEvent struct {
	Event, Queue, Job, Release string
	Pid                        int
	TimeMs                     int64    `json:"time_ms"`
	Argv                       []string `json:"argv"`
}

func (r *poolRig) workEvents(kind, queue string) []workEvent {
	b, _ := os.ReadFile(r.fakeLog)
	var out []workEvent
	for _, l := range strings.Split(string(b), "\n") {
		var e workEvent
		if json.Unmarshal([]byte(l), &e) == nil && e.Event == kind && e.Queue == queue {
			out = append(out, e)
		}
	}
	return out
}

func (r *poolRig) batches() []poolBatch {
	var out []poolBatch
	for _, q := range r.p.Requests() {
		var b poolBatch
		if json.Unmarshal(q.Raw, &b) == nil {
			out = append(out, b)
		}
	}
	return out
}

func (r *poolRig) last(id string) poolRow {
	b := r.batches()
	for i := len(b) - 1; i >= 0; i-- {
		for _, p := range b[i].Pools {
			if p.ID == id {
				return p
			}
		}
	}
	return poolRow{}
}

func (r *poolRig) decisions(id string) []scaleRow {
	var out []scaleRow
	for _, b := range r.batches() {
		for _, s := range b.Scaling {
			if s.Pool == id {
				out = append(out, s)
			}
		}
	}
	return out
}

func (r *poolRig) want(id string, queue string, n int, within time.Duration) bool {
	ok := waitFor(within, func() bool { return len(r.workers(queue)) == n })
	rec.check(r.t, id, ok, "%d worker(s), want %d", len(r.workers(queue)), n)
	return ok
}

func (r *poolRig) finish() {
	checkBatches(r.t, r.scenario, r.p.Requests(), r.token)
	r.stop(25 * time.Second)
}

func TestPoolManual(t *testing.T) {
	t.Parallel()
	r := newPoolRig(t, "pool_manual", nil, manual("a", "mail", 2))
	r.start()
	r.want("pool.start", "mail", 2, 5*time.Second)
	before := r.workers("mail")
	argv := strings.Join(r.workEvents("work", "mail")[0].Argv[1:], " ")
	rec.check(t, "pool.argv", argv == "queue:work sim --queue=mail --sleep=1 --tries=1 --timeout=60 --memory=128", "%s", argv)

	r.reload(manual("a", "mail", 5))
	r.want("pool.grow", "mail", 5, 5*time.Second)
	after := r.workers("mail")
	kept := !slices.ContainsFunc(before, func(p int) bool { return !slices.Contains(after, p) })
	rec.check(t, "pool.grow_keeps_pids", kept, "before %v after %v", before, after)

	r.push("mail", 5, 3*time.Second)
	waitFor(3*time.Second, func() bool { return r.count("mail", "reserved") == 5 })
	r.reload(manual("a", "mail", 2))
	time.Sleep(time.Second)
	rec.check(t, "pool.shrink_waits", len(r.workers("mail")) == 5, "%d workers alive one second into their 3 s jobs", len(r.workers("mail")))
	waitFor(3*time.Second, func() bool { return r.last("a").Draining == 3 })
	rec.check(t, "pool.shrink_reported", r.last("a").Draining == 3 && r.last("a").Running == 2, "%+v", r.last("a"))
	r.want("pool.shrink", "mail", 2, 6*time.Second)
	waitFor(3*time.Second, func() bool { return r.count("mail", "done") == 5 })
	rec.check(t, "pool.shrink_no_loss", r.count("mail", "done") == 5 && r.count("mail", "reserved") == 0, "done %d, cut short %d", r.count("mail", "done"), r.count("mail", "reserved"))

	paused := manual("a", "mail", 2)
	paused["paused"] = true
	r.reload(paused)
	r.want("pool.pause", "mail", 0, 4*time.Second)
	r.push("mail", 2, 10*time.Millisecond)
	time.Sleep(700 * time.Millisecond)
	rec.check(t, "pool.pause_holds_jobs", r.count("mail", "pending") == 2 && r.last("a").State == "paused", "pending %d state %s", r.count("mail", "pending"), r.last("a").State)
	r.reload(manual("a", "mail", 2))
	r.want("pool.resume", "mail", 2, 4*time.Second)
	rec.check(t, "pool.resume_works", waitFor(3*time.Second, func() bool { return r.count("mail", "pending") == 0 }), "pending %d", r.count("mail", "pending"))

	r.reload()
	r.want("pool.delete", "mail", 0, 4*time.Second)
	r.finish()
}

func TestPoolDeploy(t *testing.T) {
	t.Parallel()
	r := newPoolRig(t, "pool_deploy", nil, manual("a", "mail", 3))
	r.start()
	r.want("pool.deploy_start", "mail", 3, 5*time.Second)
	old := r.workers("mail")
	r.push("mail", 3, 3*time.Second)
	waitFor(3*time.Second, func() bool { return r.count("mail", "reserved") == 3 })
	r.release("r2")
	r.signal(syscall.SIGHUP)
	r.push("mail", 6, 50*time.Millisecond)
	served := waitFor(2*time.Second, func() bool { return r.count("mail", "done") >= 6 })
	rec.check(t, "pool.deploy_capacity", served, "%d new jobs done while the old release still ran its jobs", r.count("mail", "done"))
	waitFor(6*time.Second, func() bool {
		return !slices.ContainsFunc(old, pidAlive) && len(r.workers("mail")) == 3
	})
	rec.check(t, "pool.deploy_rolled", !slices.ContainsFunc(old, pidAlive) && len(r.workers("mail")) == 3, "old %v now %v", old, r.workers("mail"))
	rec.check(t, "pool.deploy_no_loss", r.count("mail", "done") == 9 && r.count("mail", "reserved") == 0, "done %d of 9", r.count("mail", "done"))
	ev := r.workEvents("work", "mail")
	fresh := ev[len(ev)-1].Release
	rec.check(t, "pool.deploy_release", strings.HasSuffix(fresh, "/r2"), "last worker runs %s", filepath.Base(fresh))
	n := len(ev)
	r.signal(syscall.SIGHUP)
	time.Sleep(1500 * time.Millisecond)
	rec.check(t, "pool.same_release_kept", len(r.workEvents("work", "mail")) == n, "SIGHUP without a new release started %d workers", len(r.workEvents("work", "mail"))-n)
	r.finish()
}

func TestPoolCrash(t *testing.T) {
	t.Parallel()
	good, bad := manual("good", "ok", 1), manual("bad", "broken", 4)
	r := newPoolRig(t, "pool_crash", nil, good, bad)
	r.behave("broken", "crash")
	r.start()
	ok := waitFor(15*time.Second, func() bool { return r.last("bad").State == "crashing" })
	rec.check(t, "pool.crash_reported", ok, "%+v", r.last("bad"))
	n := len(r.workEvents("work", "broken"))
	time.Sleep(4 * time.Second)
	more := len(r.workEvents("work", "broken")) - n
	rec.check(t, "pool.crash_backoff", n <= 12 && more <= 4, "%d starts until reported, %d in the next 4 s (backoff cap 1.6 s)", n, more)
	rec.check(t, "pool.crash_isolated", len(r.workers("ok")) == 1, "other pool has %d worker(s)", len(r.workers("ok")))
	exit := r.last("bad").LastExit
	rec.check(t, "pool.crash_exit", exit != nil && *exit == "exit status 1", "%v", exit)
	leak := slices.ContainsFunc(r.p.Requests(), func(q request) bool { return strings.Contains(string(q.Raw), "SECRET-CRASH-OUTPUT") })
	rec.check(t, "pool.crash_output_local", !leak && strings.Contains(r.stderr.String(), "SECRET-CRASH-OUTPUT"), "worker output is in the local log and in no batch")
	r.behave("broken", "")
	r.want("pool.crash_recovers", "broken", 4, 8*time.Second)
	rec.check(t, "pool.crash_cleared", waitFor(4*time.Second, func() bool { return r.last("bad").State == "running" }), "%s", r.last("bad").State)
	r.finish()
}

func TestPoolNormalExits(t *testing.T) {
	t.Parallel()
	r := newPoolRig(t, "pool_exits", nil, manual("once", "one", 2), manual("mem", "mem", 1))
	r.behave("one", "once")
	r.behave("mem", "exit12")
	r.start()
	r.push("one", 8, 20*time.Millisecond)
	rec.check(t, "pool.exit0_replaced", waitFor(12*time.Second, func() bool { return r.count("one", "done") == 8 }), "%d of 8 jobs by workers that quit after each", r.count("one", "done"))
	time.Sleep(2 * time.Second)
	starts := len(r.workEvents("work", "mem"))
	rec.check(t, "pool.exit12_not_crash", r.last("mem").State == "running" && starts <= 16, "state %s after %d memory exits", r.last("mem").State, starts)
	r.finish()
}

func TestPoolStopWait(t *testing.T) {
	t.Parallel()
	p := manual("a", "deaf", 1)
	p["stop_wait_seconds"] = 1
	r := newPoolRig(t, "pool_deaf", nil, p, manual("loud", "loud", 1))
	r.behave("deaf", "deaf")
	r.behave("loud", "loud")
	r.start()
	r.want("pool.deaf_start", "deaf", 1, 5*time.Second)
	r.push("loud", 3, 10*time.Millisecond)
	rec.check(t, "pool.output_drained", waitFor(5*time.Second, func() bool { return r.count("loud", "done") == 3 }), "%d of 3 jobs by a worker flooding stdout", r.count("loud", "done"))
	paused := manual("a", "deaf", 1)
	paused["stop_wait_seconds"], paused["paused"] = 1, true
	r.reload(paused, manual("loud", "loud", 1))
	r.want("pool.deaf_killed", "deaf", 0, 4*time.Second)
	killed := waitFor(3*time.Second, func() bool {
		return slices.ContainsFunc(r.batches(), func(b poolBatch) bool {
			return slices.ContainsFunc(b.Pools, func(p poolRow) bool { return p.ID == "a" && p.Killed == 1 })
		})
	})
	rec.check(t, "pool.deaf_reported", killed, "killed counter shipped")
	r.finish()
}

func TestPoolInvalid(t *testing.T) {
	t.Parallel()
	broken := manual("a", "mail", 0)
	long, tooLong := manual("long", "long", 1), manual("toolong", "toolong", 1)
	long["stop_wait_seconds"], tooLong["stop_wait_seconds"] = 7200, 7201
	r := newPoolRig(t, "pool_invalid", nil, broken, manual("b", "ok", 1), long, tooLong)
	r.start()
	r.want("pool.invalid_isolated", "ok", 1, 5*time.Second)
	r.want("pool.stop_wait_two_hours", "long", 1, 5*time.Second)
	rec.check(t, "pool.stop_wait_past_limit", waitFor(3*time.Second, func() bool { return r.last("toolong").State == "invalid" }), "%+v", r.last("toolong"))
	rec.check(t, "pool.invalid_reported", waitFor(3*time.Second, func() bool { return r.last("a").State == "invalid" }), "%+v", r.last("a"))
	r.reload(manual("a", "mail", 2), manual("b", "ok", 1))
	r.want("pool.invalid_fixed", "mail", 2, 4*time.Second)
	pids := r.workers("mail")
	r.reload(broken, manual("b", "ok", 1))
	time.Sleep(time.Second)
	rec.check(t, "pool.invalid_keeps_previous", slices.Equal(pids, r.workers("mail")) && r.last("a").State == "invalid", "workers %v state %s", r.workers("mail"), r.last("a").State)
	os.WriteFile(r.cfgPath, []byte("{"), 0o600)
	r.signal(syscall.SIGHUP)
	time.Sleep(time.Second)
	rec.check(t, "pool.broken_file_keeps_previous", slices.Equal(pids, r.workers("mail")), "workers %v", r.workers("mail"))
	r.finish()
}

func TestPoolShutdown(t *testing.T) {
	t.Parallel()
	r := newPoolRig(t, "pool_shutdown", nil, manual("a", "mail", 2))
	r.start()
	r.want("pool.shutdown_start", "mail", 2, 5*time.Second)
	r.push("mail", 2, 3*time.Second)
	waitFor(3*time.Second, func() bool { return r.count("mail", "reserved") == 2 })
	took, exited := r.stop(12 * time.Second)
	rec.check(t, "pool.shutdown_waits", exited && took > 1500*time.Millisecond && r.count("mail", "done") == 2, "took %v, %d of 2 jobs finished", took.Round(time.Millisecond), r.count("mail", "done"))
	jobs, _ := sumJobs(r.p.Requests())
	var n int64
	for _, x := range jobs {
		n += x.succeeded
	}
	rec.check(t, "pool.shutdown_events", n == 2, "%d of 2 job events delivered during shutdown", n)
	checkBatches(t, "pool_shutdown", r.p.Requests(), r.token)

	r.start()
	r.want("pool.second_signal_start", "mail", 2, 5*time.Second)
	r.push("mail", 2, 15*time.Second)
	waitFor(3*time.Second, func() bool { return r.count("mail", "reserved") == 2 })
	r.signal(syscall.SIGTERM)
	time.Sleep(500 * time.Millisecond)
	took, exited = r.stop(6 * time.Second)
	rec.check(t, "pool.second_signal", exited && len(r.workers("mail")) == 0, "exited %v after %v, %d workers left", exited, took.Round(time.Millisecond), len(r.workers("mail")))
}

func TestPoolKill9(t *testing.T) {
	t.Parallel()
	r := newPoolRig(t, "pool_kill9", nil, manual("a", "mail", 3))
	r.start()
	r.want("pool.kill9_start", "mail", 3, 5*time.Second)
	r.push("mail", 3, 20*time.Second)
	time.Sleep(500 * time.Millisecond)
	r.signal(syscall.SIGKILL)
	<-r.done
	if runtime.GOOS != "linux" {
		rec.skip(t, "pool.kill9_no_orphans", "Pdeathsig is Linux only")
		return
	}
	r.want("pool.kill9_no_orphans", "mail", 0, 2*time.Second)
}

// TestPoolScale: ramp, steady, spike, idle against real work. Writes the
// worker count over time next to the result log.
func TestPoolScale(t *testing.T) {
	t.Parallel()
	r := newPoolRig(t, "pool_scale", nil, auto("a", "mail", 2, 10, 2))
	r.start()
	r.want("scale.floor", "mail", 2, 5*time.Second)
	if runtime.GOOS == "linux" {
		ok := waitFor(4*time.Second, func() bool { return r.last("a").RSS > 1<<20 })
		rec.check(t, "scale.rss_measured", ok, "%d bytes for two workers", r.last("a").RSS)
	}
	var series []string
	begin := time.Now()
	var phase atomic.Value
	phase.Store("spike")
	quit := make(chan struct{})
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		for {
			select {
			case <-quit:
				return
			case <-time.After(250 * time.Millisecond):
				series = append(series, fmt.Sprintf("%.2f\t%s\t%d\t%d", time.Since(begin).Seconds(), phase.Load(), len(r.workers("mail")), r.count("mail", "pending")))
			}
		}
	}()

	// Spike: 100 jobs of 400 ms are 40 worker seconds.
	r.push("mail", 100, 400*time.Millisecond)
	peak := 0
	waitFor(20*time.Second, func() bool {
		peak = max(peak, len(r.workers("mail")))
		return r.count("mail", "pending") == 0
	})
	rec.check(t, "scale.up", peak > 5 && peak <= 10, "peak %d workers of max 10", peak)

	// Steady: 10 jobs/s of 300 ms keep three workers busy.
	phase.Store("steady")
	for range 60 {
		r.push("mail", 1, 300*time.Millisecond)
		time.Sleep(100 * time.Millisecond)
	}
	for range 100 {
		r.push("mail", 1, 300*time.Millisecond)
		time.Sleep(100 * time.Millisecond)
	}
	waitFor(2*time.Second, func() bool { return false })
	ds := r.decisions("a")
	settled := time.Now().Add(-12 * time.Second).Unix()
	ups, downs := 0, 0
	for _, d := range ds {
		if d.TS >= settled {
			if d.To > d.From {
				ups++
			} else {
				downs++
			}
		}
	}
	rec.check(t, "scale.steady", ups <= 1, "%d increases and %d decreases in the last 12 s of a steady load", ups, downs)

	phase.Store("idle")
	r.want("scale.down_to_min", "mail", 2, 30*time.Second)
	time.Sleep(3 * time.Second)
	rec.check(t, "scale.holds_min", len(r.workers("mail")) == 2, "%d workers", len(r.workers("mail")))
	rec.check(t, "scale.no_loss", r.count("mail", "done") == r.n && r.count("mail", "reserved") == 0, "done %d of %d", r.count("mail", "done"), r.n)
	close(quit)
	<-sampled
	os.WriteFile(strings.TrimSuffix(resultLogPath, ".log")+"."+label+".scale.tsv", []byte("seconds\tphase\tworkers\tpending\n"+strings.Join(series, "\n")+"\n"), 0o644)

	// The platform down does not matter to scaling.
	r.p.Down()
	r.push("mail", 60, 400*time.Millisecond)
	peak = 0
	waitFor(8*time.Second, func() bool { peak = max(peak, len(r.workers("mail"))); return peak > 3 })
	rec.check(t, "scale.platform_down", peak > 3, "%d workers while the platform is unreachable", peak)
	r.p.Up(t)
	r.finish()
}

func TestPoolFreezeAndStale(t *testing.T) {
	t.Parallel()
	r := newPoolRig(t, "pool_freeze", nil, auto("a", "mail", 1, 6, 1))
	r.start()
	r.want("freeze.start", "mail", 1, 5*time.Second)
	freeze := filepath.Join(filepath.Dir(r.sock), "depfloy-queue.freeze")
	os.WriteFile(freeze, nil, 0o644)
	r.push("mail", 200, 400*time.Millisecond)
	time.Sleep(3 * time.Second)
	rec.check(t, "freeze.holds", len(r.workers("mail")) == 1 && r.last("a").Frozen, "%d worker(s), frozen %v", len(r.workers("mail")), r.last("a").Frozen)
	ok := waitFor(8*time.Second, func() bool { return len(r.workers("mail")) > 2 })
	rec.check(t, "freeze.expires", ok, "%d workers after the file grew older than the limit", len(r.workers("mail")))
	os.Remove(freeze)

	r.setMode("silent")
	time.Sleep(5 * time.Second) // samples are too old now
	n := len(r.decisions("a"))
	time.Sleep(3 * time.Second)
	rec.check(t, "stale.holds", len(r.decisions("a")) == n, "%d decisions without queue sizes", len(r.decisions("a"))-n)
	r.finish()
}

func TestPoolMemory(t *testing.T) {
	t.Parallel()
	mem := filepath.Join(tempDir(t), "meminfo")
	write := func(availableMB int) {
		os.WriteFile(mem, []byte(fmt.Sprintf("MemTotal: %d kB\nMemAvailable: %d kB\n", 1024*1024, availableMB*1024)), 0o644)
	}
	write(200) // below the 256 MB reserve
	r := newPoolRig(t, "pool_memory", []string{"--meminfo=" + mem, "--worker-memory=83886080"}, auto("low", "low", 2, 8, 1), func() map[string]any {
		p := auto("high", "high", 1, 8, 1)
		p["priority"] = 10
		return p
	}())
	r.start()
	r.want("memory.min_always_runs", "low", 2, 5*time.Second)
	r.push("low", 300, 400*time.Millisecond)
	r.push("high", 300, 400*time.Millisecond)
	time.Sleep(3 * time.Second)
	low := r.last("low")
	rec.check(t, "memory.blocks", len(r.workers("low")) == 2 && low.LimitedBy != nil && *low.LimitedBy == "memory" && low.Wanted > 2, "%+v", low)
	blocked := 0
	for _, d := range r.decisions("low") {
		if d.Reason == "blocked" {
			blocked++
		}
	}
	rec.check(t, "memory.blocked_once", blocked == 1, "%d blocked entries in 3 s", blocked)
	write(256 + 170) // room for two PHP workers of 80 MB
	ok := waitFor(4*time.Second, func() bool { return len(r.workers("high")) == 3 })
	time.Sleep(500 * time.Millisecond)
	rec.check(t, "memory.priority", ok && len(r.workers("low")) == 2, "high %d, low %d", len(r.workers("high")), len(r.workers("low")))
	r.finish()
}
