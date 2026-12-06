package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

const rssBoundKB = 48 * 1024

// TestIdle is not parallel: Go runs it before the parallel scenarios, so the
// CPU figure is not disturbed by them. Uses the production intervals.
func TestIdle(t *testing.T) {
	p := newPlatform(t, always(200))
	m := newManager(t, "idle", mgrOpts{platformURL: p.URL(), interval: 5,
		flags: []string{"--flush-interval=15s", "--heartbeat-interval=60s", "--stall-timeout=0", "--healthy-after=30s"}})
	if !waitFor(10*time.Second, func() bool { return len(m.events("start")) > 0 }) {
		t.Fatal("stats child never started")
	}
	time.Sleep(5 * time.Second)
	window := 40 * time.Second
	cpu0 := cpuTime(m.pid())
	var rssMax int64
	end := time.Now().Add(window)
	for time.Now().Before(end) {
		rssMax = max(rssMax, rssKB(m.pid()))
		time.Sleep(time.Second)
	}
	cpu1 := cpuTime(m.pid())
	pct := float64(cpu1-cpu0) / float64(window) * 100
	rec.metric("idle.cpu_percent", fmt.Sprintf("%.3f (cpu %v over %v)", pct, cpu1-cpu0, window))
	rec.metric("idle.rss_kb_max", fmt.Sprint(rssMax))
	if raceBuild {
		rec.skip(t, "idle.cpu", "race-instrumented manager; bound asserted in the Linux run")
		rec.skip(t, "idle.rss", "race-instrumented manager; bound asserted in the Linux run")
	} else {
		rec.check(t, "idle.cpu", pct < 1.0, "%.3f%% of one core over %v (bound 1%%)", pct, window)
		rec.check(t, "idle.rss", rssMax > 0 && rssMax < 20*1024, "max RSS %d KiB (bound 20 MiB)", rssMax)
	}
	starts := len(m.events("start"))
	rec.check(t, "idle.no_restarts", starts == 1, "stats child started %d time(s) in %v idle", starts, window+5*time.Second)
	reqs := p.Requests()
	rec.check(t, "idle.batches", len(reqs) >= 3, "%d batches in ~%v with 15 s flush", len(reqs), window+5*time.Second)
	checkBatches(t, "idle", reqs, m.token)
	m.stop(6 * time.Second)
}

func TestVersion(t *testing.T) {
	t.Parallel()
	out, err := exec.Command(binManager, "--version").Output()
	got := strings.TrimSpace(string(out))
	rec.check(t, "version", err == nil && got == expectVersion, "--version printed %q, want %q (err=%v)", got, expectVersion, err)
}

func TestConfigInvalid(t *testing.T) {
	t.Parallel()
	dir := tempDir(t)
	base := map[string]any{"project_dir": dir, "runtime": "php", "console": []string{binConsole},
		"socket": filepath.Join(dir, "x.sock"), "endpoint": "http://127.0.0.1:9/ingest", "token": "tok-secret-config", "stats_interval": 5}
	cases := map[string]func(m map[string]any){
		"missing_token":   func(m map[string]any) { delete(m, "token") },
		"bad_runtime":     func(m map[string]any) { m["runtime"] = "python" },
		"http_not_loop":   func(m map[string]any) { m["endpoint"] = "http://example.com/api/queues/ingest" },
		"empty_console":   func(m map[string]any) { m["console"] = []string{} },
		"relative_socket": func(m map[string]any) { m["socket"] = "q.sock" },
		"bad_interval":    func(m map[string]any) { m["stats_interval"] = 0 },
		"bad_watch":       func(m map[string]any) { m["watch"] = []string{"a:b:c"} },
		"not_json":        nil,
		"missing_file":    nil,
	}
	var problems []string
	for name, mut := range cases {
		path := filepath.Join(dir, name+".json")
		switch name {
		case "not_json":
			os.WriteFile(path, []byte("{nope"), 0o600)
		case "missing_file":
		default:
			c := map[string]any{}
			for k, v := range base {
				c[k] = v
			}
			mut(c)
			b, _ := json.Marshal(c)
			os.WriteFile(path, b, 0o600)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		cmd := exec.CommandContext(ctx, binManager, "--config", path)
		out, err := cmd.CombinedOutput()
		cancel()
		code := -1
		if cmd.ProcessState != nil {
			code = cmd.ProcessState.ExitCode()
		}
		if err == nil || code == 0 {
			problems = append(problems, name+": exited 0")
		}
		if strings.Contains(string(out), "tok-secret-config") {
			problems = append(problems, name+": token in output")
		}
		if _, err := os.Stat(filepath.Join(dir, "x.sock")); err == nil {
			problems = append(problems, name+": socket created")
		}
	}
	rec.check(t, "config.invalid", len(problems) == 0, "%d invalid configs rejected at start; problems=%v", len(cases), problems)
}

// TestHappyPath covers argv/cwd/env, socket mode, aggregation, deltas, buckets,
// optional groups, snapshot rate limit, unsupported rows, approximate, and the
// SIGTERM flush.
func TestHappyPath(t *testing.T) {
	t.Parallel()
	p := newPlatform(t, always(200))
	m := newManager(t, "happy", mgrOpts{platformURL: p.URL(), consoleRel: true, watch: []string{"redis:default", "emails"}})
	began := time.Now()
	if !waitFor(5*time.Second, func() bool { return len(m.events("start")) > 0 && len(p.Requests()) > 0 }) {
		t.Fatal("no child start or no batch")
	}
	st := m.events("start")[0]
	wantArgv := []string{"./bin/app", "depfloy:queue-stats", "--interval=1", "--queues=redis:default,emails"}
	cwd, _ := filepath.EvalSymlinks(st.Cwd)
	proj, _ := filepath.EvalSymlinks(m.project)
	rec.check(t, "child.argv_cwd_env", slices.Equal(st.Argv, wantArgv) && cwd == proj && st.Socket == m.sock,
		"argv=%q cwd=%s socket_env=%s", st.Argv, st.Cwd, st.Socket)
	fi, err := os.Stat(m.sock)
	rec.check(t, "socket.mode_0660", err == nil && fi.Mode()&os.ModeSocket != 0 && fi.Mode().Perm() == 0o660, "mode=%v err=%v", modeOf(fi), err)

	// Phase 1: the bucket vector on job A (PHP-like, with wait and memory),
	// and every outcome on job B (Rust-like, no wait, no memory).
	vector := []int64{9, 10, 49, 50, 249, 250, 999, 1000, 4999, 5000, 29999, 30000, 299999, 300000}
	var phase1 []ev
	for i, d := range vector {
		phase1 = append(phase1, ev{"redis", "default", `App\Jobs\SendInvoice`, "succeeded", d, i64(int64(100 + i)), i64(int64(1000 * (i + 1)))})
	}
	for _, o := range []string{"failed", "failed", "released", "released", "released", "discarded"} {
		phase1 = append(phase1, ev{"redis", "emails", "app::jobs::Mailer", o, 20, nil, nil})
	}
	r1 := sendRaw(t, m.sock, encodeAll(phase1))
	if r1.OK != len(phase1) {
		t.Fatalf("phase 1 send: %+v", r1)
	}
	time.Sleep(1500 * time.Millisecond)
	phase2At := time.Now()
	var phase2 []ev
	for range 5 {
		phase2 = append(phase2, ev{"redis", "default", `App\Jobs\SendInvoice`, "succeeded", 7, i64(1), i64(10)})
	}
	if r := sendRaw(t, m.sock, encodeAll(phase2)); r.OK != 5 {
		t.Fatalf("phase 2 send: %+v", r)
	}

	// Run past two 10 s snapshot slots.
	time.Sleep(time.Until(began.Add(23 * time.Second)))
	// SIGTERM flush: send 3 events and stop immediately.
	var last []ev
	for range 3 {
		last = append(last, ev{"redis", "default", `App\Jobs\Last`, "succeeded", 5, nil, nil})
	}
	sendRaw(t, m.sock, encodeAll(last))
	elapsed, exited := m.stop(6 * time.Second)
	rec.check(t, "sigterm.within_5s", exited && elapsed <= 5*time.Second && m.exitCode == 0, "exited=%v in %v code=%d", exited, elapsed, m.exitCode)
	_, err = os.Lstat(m.sock)
	rec.check(t, "sigterm.socket_removed", os.IsNotExist(err), "lstat after exit: %v", err)
	childGone := waitFor(time.Second, func() bool { return !pidAlive(st.Pid) })
	rec.check(t, "sigterm.child_gone", childGone, "stats child pid %d gone after SIGTERM", st.Pid)

	reqs := p.Requests()
	stored := p.Stored()
	checkBatches(t, "happy", reqs, m.token)
	sums, dropped := sumJobs(stored)

	a := sums[key{"redis", "default", `App\Jobs\SendInvoice`}]
	b := sums[key{"redis", "emails", "app::jobs::Mailer"}]
	l := sums[key{"redis", "default", `App\Jobs\Last`}]
	rec.check(t, "sigterm.flush", l != nil && l.succeeded == 3, "events sent right before SIGTERM delivered in the final batch: %+v", l)
	ok := a != nil && b != nil && a.succeeded == 19 && a.failed == 0 && b.failed == 2 && b.released == 3 && b.discarded == 1 && b.succeeded == 0 && dropped == 0
	rec.check(t, "agg.sums", ok, "A=%+v B=%+v dropped=%d over %d stored batches", a, b, dropped, len(stored))

	var before, after int64
	for _, r := range stored {
		for _, j := range r.Batch.Jobs {
			if j.Job == `App\Jobs\SendInvoice` {
				if r.At.Before(phase2At) {
					before += j.Succeeded
				} else {
					after += j.Succeeded
				}
			}
		}
	}
	rec.check(t, "agg.deltas", before == 14 && after == 5, "job A succeeded before phase 2 = %d (want 14), after = %d (want 5, not a running total)", before, after)

	var durSum int64
	for _, d := range vector {
		durSum += d
	}
	durSum += 5 * 7
	if a != nil {
		want := [8]int64{1 + 5, 2, 2, 2, 2, 2, 2, 1}
		rec.check(t, "agg.buckets", a.buckets == want && a.durSum == durSum && a.durMax == 300000,
			"buckets=%v want=%v sum=%d want=%d max=%d", a.buckets, want, a.durSum, durSum, a.durMax)
		var waitSum int64
		for i := range vector {
			waitSum += int64(100 + i)
		}
		waitSum += 5
		rec.check(t, "agg.wait_memory", a.waitCount == 19 && a.waitSum == waitSum && a.waitMax == 113 && a.memMax == 14000,
			"wait count=%d sum=%d max=%d mem max=%d", a.waitCount, a.waitSum, a.waitMax, a.memMax)
	}
	groupsOK := true
	var groupProblems []string
	for _, r := range stored {
		for _, j := range r.Batch.Jobs {
			hasWait := j.rawKeys["wait_ms_sum"] || j.rawKeys["wait_ms_count"] || j.rawKeys["wait_ms_max"]
			hasMem := j.rawKeys["memory_peak_bytes_max"]
			switch j.Job {
			case "app::jobs::Mailer", `App\Jobs\Last`:
				if hasWait || hasMem {
					groupsOK = false
					groupProblems = append(groupProblems, j.Job+" carries wait/memory")
				}
			case `App\Jobs\SendInvoice`:
				if !hasWait || !hasMem {
					groupsOK = false
					groupProblems = append(groupProblems, j.Job+" lacks wait/memory")
				}
			}
		}
	}
	rec.check(t, "agg.optional_groups", groupsOK, "wait_ms_*/memory_peak_bytes_max present only where events carried them; problems=%v", groupProblems)

	// Snapshots.
	type sk struct{ c, q string }
	tsBy := map[sk][]int64{}
	var unsupported, unsupportedOK, approxRows, approxTrue int
	layerOK := true
	for _, r := range stored {
		for _, s := range r.Batch.Snapshots {
			k := sk{fmt.Sprint(s["connection"]), fmt.Sprint(s["queue"])}
			tsBy[k] = append(tsBy[k], int64(s["ts"].(float64)))
			if k.c == "sync" {
				unsupported++
				_, hasCounts := s["pending"]
				if s["supported"] == false && s["reason"] == "driver has no depth query" && s["driver"] == "sync" && !hasCounts {
					unsupportedOK++
				}
			}
			if k.c == "sqs" {
				approxRows++
				if s["approximate"] == true {
					approxTrue++
				}
			}
		}
		if len(r.Batch.Snapshots) > 0 && (r.Batch.LayerVersion == nil || *r.Batch.LayerVersion != "0.1.0" || r.Batch.FrameworkVersion == nil) {
			layerOK = false
		}
		if r.Batch.Workers.Processes != 0 || r.Batch.Workers.Concurrency != 0 || r.Batch.Runtime != "php" {
			layerOK = false
		}
	}
	rateOK := len(tsBy[sk{"redis", "default"}]) >= 2
	for k, list := range tsBy {
		slices.Sort(list)
		for i := 1; i < len(list); i++ {
			if list[i]-list[i-1] < 10 {
				rateOK = false
				t.Logf("snapshot rows for %v too close: %v", k, list)
			}
		}
	}
	// Values must be the ones the fake console printed (see fakeconsole/main.go).
	var valueProblems []string
	versionOK := true
	for _, r := range stored {
		if r.Batch.ManagerVersion != expectVersion {
			versionOK = false
		}
		for _, s := range r.Batch.Snapshots {
			num := func(k string) float64 { v, _ := s[k].(float64); return v }
			switch s["connection"] {
			case "redis":
				if s["driver"] != "redis" || s["queue"] != "default" || num("delayed") != 1 || num("reserved") != 2 ||
					num("oldest_pending_age_ms") != 1000+num("pending") || s["approximate"] != nil {
					valueProblems = append(valueProblems, fmt.Sprint(s))
				}
			case "sqs":
				_, hasOldest := s["oldest_pending_age_ms"]
				if s["driver"] != "sqs" || s["queue"] != "emails" || num("pending") != 7 || num("delayed") != 0 || num("reserved") != 0 || hasOldest {
					valueProblems = append(valueProblems, fmt.Sprint(s))
				}
			}
		}
	}
	rec.check(t, "snap.values", len(valueProblems) == 0, "every forwarded row carries the console's driver/pending/delayed/reserved/oldest_pending_age_ms (null age omitted); problems=%v", valueProblems)
	rec.check(t, "batch.manager_version", versionOK, "every batch carries manager_version %q", expectVersion)
	rec.check(t, "snap.rate_limited", rateOK, "rows per queue over ~23 s with a 1 s child interval: %v (each gap >= 10 s)", tsBy)
	// Revision 3 item 12: forwarded without counts, at most once per queue per 60 s
	// (one row in this ~23 s run, although the console prints it every second).
	rec.check(t, "snap.unsupported_forwarded_once", unsupported == 1 && unsupportedOK == 1, "%d supported:false rows forwarded (%d count-less with the console's reason)", unsupported, unsupportedOK)
	rec.check(t, "snap.approximate_forwarded", approxRows > 0 && approxTrue == approxRows, "%d/%d sqs rows carry approximate:true", approxTrue, approxRows)
	rec.check(t, "batch.layer_fields", layerOK, "layer_version/framework_version taken from snapshots; runtime php; workers 0/0")
}

func modeOf(fi os.FileInfo) any {
	if fi == nil {
		return nil
	}
	return fi.Mode()
}

func TestHeartbeat(t *testing.T) {
	t.Parallel()
	p := newPlatform(t, always(200))
	m := newManager(t, "heartbeat", mgrOpts{platformURL: p.URL(), mode: "silent", flags: []string{"--stall-timeout=60s"}})
	time.Sleep(8 * time.Second)
	m.stop(6 * time.Second)
	reqs := p.Requests()
	// Ignore the final SIGTERM flush.
	if len(reqs) > 0 {
		reqs = reqs[:len(reqs)-1]
	}
	var gaps []time.Duration
	ok := len(reqs) >= 4
	for i, r := range reqs {
		if len(r.Batch.Jobs) != 0 || len(r.Batch.Snapshots) != 0 {
			ok = false
		}
		if i > 0 {
			g := r.At.Sub(reqs[i-1].At)
			gaps = append(gaps, g.Round(10*time.Millisecond))
			if g < 1200*time.Millisecond || g > 1650*time.Millisecond {
				ok = false
			}
		}
	}
	rec.check(t, "heartbeat.interval", ok, "%d empty batches with heartbeat 1.5 s; gaps=%v", len(reqs), gaps)
	checkBatches(t, "heartbeat", p.Requests(), m.token)
}

func TestResponses(t *testing.T) {
	t.Parallel()
	firstThen := func(first []int, delay time.Duration, then int) responder {
		return func(n int, _ string) (int, time.Duration) {
			if n < len(first) {
				d := time.Duration(0)
				if n == 0 {
					d = delay
				}
				return first[n], d
			}
			return then, 0
		}
	}
	type tc struct {
		name  string
		resp  responder
		check func(t *testing.T, m *manager, reqs []request)
	}
	noResend := func(id string) func(t *testing.T, m *manager, reqs []request) {
		return func(t *testing.T, m *manager, reqs []request) {
			n := 0
			for _, r := range reqs {
				if r.BatchID == reqs[0].BatchID {
					n++
				}
			}
			rec.check(t, id, len(reqs) >= 3 && n == 1, "first batch (answered %d) sent %d time(s); %d requests total", reqs[0].Code, n, len(reqs))
		}
	}
	retrySame := func(id string, attempts int) func(t *testing.T, m *manager, reqs []request) {
		return func(t *testing.T, m *manager, reqs []request) {
			ok := len(reqs) > attempts
			var gaps []time.Duration
			for i := 1; ok && i <= attempts; i++ {
				if reqs[i].BatchID != reqs[0].BatchID || string(reqs[i].Raw) != string(reqs[0].Raw) {
					ok = false
				}
				gaps = append(gaps, reqs[i].At.Sub(reqs[i-1].At).Round(10*time.Millisecond))
				if reqs[i].At.Sub(reqs[i-1].At) < 150*time.Millisecond {
					ok = false // no tight retry loop
				}
			}
			codes := []int{}
			for _, r := range reqs[:min(len(reqs), attempts+1)] {
				codes = append(codes, r.Code)
			}
			rec.check(t, id, ok, "codes=%v first %d attempts share batch_id and body; gaps=%v", codes, attempts+1, gaps)
		}
	}
	cases := []tc{
		{"200", always(200), noResend("resp.200")},
		{"202", always(202), noResend("resp.202")},
		{"413", firstThen([]int{413}, 0, 200), noResend("resp.413")},
		{"422", firstThen([]int{422}, 0, 200), func(t *testing.T, m *manager, reqs []request) {
			noResend("resp.422")(t, m, reqs)
			var lastErr string
			if len(reqs) >= 2 && reqs[1].Batch.Status.LastError != nil {
				lastErr = *reqs[1].Batch.Status.LastError
			}
			rec.check(t, "resp.422_message", lastErr == "platform answered 422: Invalid payload: batch_id.", "next batch last_error=%q (the platform's 422 message copied)", lastErr)
		}},
		{"503", firstThen([]int{503, 503}, 0, 200), retrySame("resp.503_retry_same_id", 2)},
		{"429", firstThen([]int{429, 429}, 0, 200), retrySame("resp.429_retry_same_id", 2)},
		{"slow", firstThen([]int{200}, 2500*time.Millisecond, 200), retrySame("resp.slow_retry_same_id", 1)},
		{"401", firstThen([]int{401}, 0, 200), func(t *testing.T, m *manager, reqs []request) {
			ok := len(reqs) >= 3
			var gap time.Duration
			var lastErr string
			if ok {
				gap = reqs[1].At.Sub(reqs[0].At)
				for _, r := range reqs[1:] {
					if r.BatchID == reqs[0].BatchID {
						ok = false
					}
				}
				if e := reqs[1].Batch.Status.LastError; e != nil {
					lastErr = *e
				}
				ok = ok && gap >= 1900*time.Millisecond && strings.Contains(lastErr, "401")
			}
			rec.check(t, "resp.401", ok, "401 batch not resent; next attempt after %v (auth retry 2 s); next batch last_error=%q", gap.Round(10*time.Millisecond), lastErr)
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			p := newPlatform(t, c.resp)
			m := newManager(t, "resp_"+c.name, mgrOpts{platformURL: p.URL()})
			time.Sleep(5 * time.Second)
			m.stop(6 * time.Second)
			reqs := p.Requests()
			c.check(t, m, reqs)
			checkBatches(t, "resp_"+c.name, reqs, m.token)
		})
	}
}

// TestPlatformDown: platform unreachable while workers flood distinct job
// names; buffer must stay bounded and every event must be accounted for.
func TestPlatformDown(t *testing.T) {
	t.Parallel()
	p := newPlatform(t, always(200))
	p.Down()
	m := newManager(t, "down", mgrOpts{platformURL: p.URL(), flags: []string{"--max-batches=5"}})
	waitFor(5*time.Second, func() bool { return len(m.events("start")) > 0 })

	stopRSS := make(chan struct{})
	rssCh := make(chan int64)
	go func() {
		var mx int64
		for {
			select {
			case <-stopRSS:
				rssCh <- mx
				return
			case <-time.After(200 * time.Millisecond):
				mx = max(mx, rssKB(m.pid()))
			}
		}
	}()
	var sent int
	for round := range 6 {
		_ = round
		r := runWorker(t, "-socket", m.sock, "-mode", "flood", "-n", "60000", "-keys", "3000", "-pace-every", "200", "-pace-sleep", "1ms")
		sent += r.OK
		time.Sleep(time.Second)
	}
	time.Sleep(2 * time.Second)
	close(stopRSS)
	rssMax := <-rssCh
	rec.metric("down.rss_kb_max", fmt.Sprint(rssMax))
	if raceBuild {
		rec.skip(t, "down.rss", "race-instrumented manager; bound asserted in the Linux run")
	} else {
		rec.check(t, "down.rss", rssMax > 0 && rssMax <= rssBoundKB, "max RSS %d KiB while down and flooded with %d events over 3000 job names (bound %d KiB)", rssMax, sent, rssBoundKB)
	}
	rec.check(t, "down.alive", m.alive(), "manager alive after flood with platform down")

	p.Up(t)
	time.Sleep(4 * time.Second)
	m.stop(6 * time.Second)
	stored := p.Stored()
	got := totalEvents(stored)
	_, dropped := sumJobs(stored)
	rec.metric("down.events", fmt.Sprintf("sent_ok=%d delivered=%d dropped_events=%d", sent, got, dropped))
	rec.check(t, "down.recovered", got > 0, "%d job events from the newest buffered batches delivered after the platform came back", got)
	rec.check(t, "down.dropped_counted", dropped > 0, "dropped_events total %d after a long outage with --max-batches=5", dropped)
	rec.check(t, "down.accounting", int64(sent) == got+dropped, "sent_ok %d == delivered %d + dropped_events %d", sent, got, dropped)
	checkBatches(t, "down", p.Requests(), m.token)
}

func TestFlood(t *testing.T) {
	t.Parallel()
	p := newPlatform(t, always(200))
	m := newManager(t, "flood", mgrOpts{platformURL: p.URL()})
	waitFor(5*time.Second, func() bool { return len(p.Requests()) > 0 })
	var sent, failed int
	var rssMax int64
	for range 4 {
		r := runWorker(t, "-socket", m.sock, "-mode", "flood", "-n", "100000", "-keys", "10")
		sent += r.OK
		failed += r.Err
		rssMax = max(rssMax, rssKB(m.pid()))
	}
	time.Sleep(1500 * time.Millisecond)
	rssMax = max(rssMax, rssKB(m.pid()))
	m.stop(6 * time.Second)
	stored := p.Stored()
	got := totalEvents(stored)
	_, dropped := sumJobs(stored)
	rec.metric("flood.events", fmt.Sprintf("sent_ok=%d sender_dropped=%d delivered=%d dropped_events=%d rss_kb_max=%d", sent, failed, got, dropped, rssMax))
	rec.check(t, "flood.accounting", int64(sent) == got+dropped, "sent_ok %d == delivered %d + dropped_events %d (kernel refused %d at the sender)", sent, got, dropped, failed)
	if raceBuild {
		rec.skip(t, "flood.rss", "race-instrumented manager; bound asserted in the Linux run")
	} else {
		rec.check(t, "flood.rss", rssMax > 0 && rssMax <= rssBoundKB, "max RSS %d KiB (bound %d KiB)", rssMax, rssBoundKB)
	}
	checkBatches(t, "flood", p.Requests(), m.token)
}

func TestMalformed(t *testing.T) {
	t.Parallel()
	p := newPlatform(t, always(200))
	m := newManager(t, "malformed", mgrOpts{platformURL: p.URL()})
	waitFor(5*time.Second, func() bool { return len(p.Requests()) > 0 })
	valid := ev{"redis", "default", `App\Jobs\Good`, "succeeded", 3, nil, nil}
	mk := func(mut func(map[string]any)) []byte {
		var mm map[string]any
		json.Unmarshal(valid.encode(), &mm)
		mut(mm)
		b, _ := json.Marshal(mm)
		return b
	}
	bad := [][]byte{
		[]byte("{not json"),
		[]byte(`"a string"`),
		mk(func(e map[string]any) { e["v"] = 2 }),
		mk(func(e map[string]any) { e["type"] = "snapshot" }),
		mk(func(e map[string]any) { e["outcome"] = "exploded" }),
		mk(func(e map[string]any) { e["duration_ms"] = -5 }),
		mk(func(e map[string]any) { e["duration_ms"] = 1.5 }),
		mk(func(e map[string]any) { delete(e, "job") }),
		mk(func(e map[string]any) { e["queue"] = "" }),
	}
	longJob := mk(func(e map[string]any) {
		e["job"] = `App\Jobs\` + strings.Repeat("L", 1000)
		e["connection"] = strings.Repeat("c", 100) // revision 3 item 8: connection is cut to 64
	})
	oversize := mk(func(e map[string]any) { e["exception"] = strings.Repeat("E", 5000) })
	rBad := sendRaw(t, m.sock, bad)
	rOver := sendRaw(t, m.sock, [][]byte{oversize})
	rGood := sendRaw(t, m.sock, [][]byte{valid.encode(), longJob})
	time.Sleep(1500 * time.Millisecond)
	alive := m.alive()
	m.stop(6 * time.Second)
	sums, _ := sumJobs(p.Stored())
	good := sums[key{"redis", "default", `App\Jobs\Good`}]
	var longRows []string
	longConn := 0
	for k := range sums {
		if strings.HasPrefix(k.job, `App\Jobs\LLL`) {
			longRows = append(longRows, k.job)
			longConn = len([]rune(k.conn))
		}
	}
	var rejected int64
	for _, r := range p.Stored() {
		rejected += r.Batch.Status.RejectedEvents
	}
	wantRejected := int64(len(bad) + rOver.OK)
	rec.check(t, "events.rejected_counted", rejected == wantRejected && longConn == 64,
		"status.rejected_events summed over batches = %d (want %d); long connection cut to %d chars (want 64)", rejected, wantRejected, longConn)
	total := int64(0)
	for _, s := range sums {
		total += s.succeeded + s.failed + s.released + s.discarded
	}
	rec.check(t, "events.malformed_rejected", alive && rBad.OK == len(bad) && rGood.OK == 2 && good != nil && good.succeeded == 1 && total == 2 && len(longRows) == 1 && len([]rune(longRows[0])) == 255,
		"sent %d malformed + 2 valid; aggregated total=%d good=%+v; long job truncated to %d chars; alive=%v",
		rBad.OK, total, good, runeLen(longRows), alive)
	if rOver.OK == 1 {
		rec.check(t, "events.oversize_rejected", total == 2 && alive, "a %d-byte datagram was accepted by the kernel and not aggregated", len(oversize))
	} else {
		rec.skip(t, "events.oversize_rejected", fmt.Sprintf("kernel refused a %d-byte datagram at the sender (%v); macOS caps unix datagrams at 2048 B", len(oversize), rOver.Errors))
	}
	checkBatches(t, "malformed", p.Requests(), m.token)
}

func runeLen(s []string) int {
	if len(s) == 0 {
		return 0
	}
	return len([]rune(s[0]))
}

func statusSeq(reqs []request) []string {
	var out []string
	for _, r := range reqs {
		s := r.Batch.Status.StatsChild
		if len(out) == 0 || out[len(out)-1] != s {
			out = append(out, s)
		}
	}
	return out
}

func TestChildCrash(t *testing.T) {
	t.Parallel()
	p := newPlatform(t, always(200))
	m := newManager(t, "crash", mgrOpts{platformURL: p.URL(), mode: "crash"})
	time.Sleep(7 * time.Second)
	starts := m.events("start")
	var gaps []time.Duration
	ok := len(starts) >= 4 && len(starts) <= 10
	for i := 1; i < len(starts); i++ {
		g := time.Duration(starts[i].TimeMs-starts[i-1].TimeMs) * time.Millisecond
		gaps = append(gaps, g)
		if g < 150*time.Millisecond || g > 2500*time.Millisecond {
			ok = false
		}
	}
	// Exponential: the 3rd gap is clearly longer than the 1st.
	if len(gaps) >= 3 && gaps[2] < 2*gaps[0] {
		ok = false
	}
	rec.check(t, "child.crash_backoff", ok, "%d starts in 7 s, gaps=%v (min 200 ms, doubling, cap 1.6 s)", len(starts), gaps)
	seq := statusSeq(p.Requests())
	rec.check(t, "child.status_failed", slices.Contains(seq, "restarting") && slices.Contains(seq, "failed"), "stats_child sequence %v", seq)

	m.setMode("normal")
	recovered := waitFor(8*time.Second, func() bool {
		r := p.Requests()
		return len(r) > 0 && r[len(r)-1].Batch.Status.StatsChild == "running"
	})
	rec.check(t, "child.recovers", recovered, "after the console stops crashing: sequence %v", statusSeq(p.Requests()))
	m.stop(6 * time.Second)
	checkBatches(t, "crash", p.Requests(), m.token)
}

func TestChildExit0(t *testing.T) {
	t.Parallel()
	p := newPlatform(t, always(200))
	m := newManager(t, "exit0", mgrOpts{platformURL: p.URL(), mode: "exit0"})
	time.Sleep(4 * time.Second)
	n := len(m.events("start"))
	m.stop(6 * time.Second)
	rec.check(t, "child.exit0_restarted", n >= 3 && n <= 8, "console exiting 0 restarted with backoff: %d starts in 4 s", n)
}

func TestChildHang(t *testing.T) {
	t.Parallel()
	p := newPlatform(t, always(200))
	m := newManager(t, "hang", mgrOpts{platformURL: p.URL(), flags: []string{"--stall-timeout=2s"}})
	waitFor(5*time.Second, func() bool { return len(m.events("start")) > 0 })
	time.Sleep(1500 * time.Millisecond)
	m.setMode("hang")
	if !waitFor(5*time.Second, func() bool { return len(m.events("hang")) > 0 }) {
		t.Fatal("console never hung")
	}
	hung := m.events("hang")[0]
	m.setMode("normal")
	restarted := waitFor(10*time.Second, func() bool { return len(m.events("start")) >= 2 })
	starts := m.events("start")
	var after time.Duration
	if len(starts) >= 2 {
		after = time.Duration(starts[1].TimeMs-hung.TimeMs) * time.Millisecond
	}
	gone := !pidAlive(hung.Pid)
	rec.check(t, "child.hang_killed", restarted && gone && after >= 2*time.Second && after < 8*time.Second,
		"hung child (ignores SIGTERM) pid %d gone=%v; replacement started %v after the hang (stall 2 s + stop 1 s + backoff)", hung.Pid, gone, after.Round(10*time.Millisecond))
	m.stop(6 * time.Second)
}

func TestGarbage(t *testing.T) {
	t.Parallel()
	p := newPlatform(t, always(200))
	m := newManager(t, "garbage", mgrOpts{platformURL: p.URL(), mode: "garbage"})
	time.Sleep(5 * time.Second)
	alive := m.alive()
	starts := len(m.events("start"))
	m.stop(6 * time.Second)
	var rows int
	for _, r := range p.Stored() {
		rows += len(r.Batch.Snapshots)
	}
	stderrSeen := strings.Contains(m.stderr.String(), "diagnostic on stderr")
	rec.check(t, "child.garbage_ignored", alive && starts == 1 && rows > 0 && stderrSeen,
		"alive=%v child starts=%d forwarded snapshot rows=%d child stderr passed to log=%v", alive, starts, rows, stderrSeen)
	checkBatches(t, "garbage", p.Requests(), m.token)
}

func TestSighup(t *testing.T) {
	t.Parallel()
	p := newPlatform(t, always(200))
	m := newManager(t, "sighup", mgrOpts{platformURL: p.URL()})
	waitFor(5*time.Second, func() bool { return len(m.events("start")) > 0 })
	first := m.events("start")[0]
	m.cfg["stats_interval"] = 2
	m.cfg["watch"] = []string{"redis:high"}
	m.writeConfig(m.cfg)
	m.signal(syscall.SIGHUP)
	swapped := waitFor(5*time.Second, func() bool { return len(m.events("start")) >= 2 })
	var second fakeEvent
	if swapped {
		second = m.events("start")[1]
	}
	want := []string{binConsole, "depfloy:queue-stats", "--interval=2", "--queues=redis:high"}
	rec.check(t, "sighup.child_swapped", swapped && !pidAlive(first.Pid) && slices.Equal(second.Argv, want) && m.alive(),
		"old pid %d gone=%v; new argv=%q", first.Pid, !pidAlive(first.Pid), second.Argv)

	os.WriteFile(m.cfgPath, []byte("{broken"), 0o600)
	m.signal(syscall.SIGHUP)
	again := waitFor(5*time.Second, func() bool { return len(m.events("start")) >= 3 })
	var third fakeEvent
	if again {
		third = m.events("start")[2]
	}
	time.Sleep(500 * time.Millisecond)
	rec.check(t, "sighup.invalid_config_kept", again && m.alive() && slices.Equal(third.Argv, want),
		"after SIGHUP with a broken file: alive=%v child restarted=%v argv=%q", m.alive(), again, third.Argv)
	m.stop(6 * time.Second)
	checkBatches(t, "sighup", p.Requests(), m.token)
}

func TestSigtermPlatformHung(t *testing.T) {
	t.Parallel()
	p := newPlatform(t, func(int, string) (int, time.Duration) { return 200, time.Minute })
	m := newManager(t, "sigterm_hung", mgrOpts{platformURL: p.URL(), flags: []string{"--http-timeout=30s"}})
	waitFor(5*time.Second, func() bool { return len(p.Requests()) > 0 })
	sendRaw(t, m.sock, encodeAll([]ev{{"redis", "default", `App\Jobs\X`, "succeeded", 1, nil, nil}}))
	time.Sleep(500 * time.Millisecond)
	child := m.events("start")[0].Pid
	elapsed, exited := m.stop(8 * time.Second)
	_, err := os.Lstat(m.sock)
	rec.check(t, "sigterm.platform_hung_within_5s", exited && elapsed <= 5*time.Second && m.exitCode == 0 && os.IsNotExist(err) && !pidAlive(child),
		"platform holds every request for 60 s: exited=%v after %v code=%d socket removed=%v child gone=%v", exited, elapsed.Round(10*time.Millisecond), m.exitCode, os.IsNotExist(err), !pidAlive(child))
}

func TestSocketStale(t *testing.T) {
	t.Parallel()
	dir := tempDir(t)
	sock := filepath.Join(dir, "stale.sock")
	fd, _ := syscall.Socket(syscall.AF_UNIX, syscall.SOCK_DGRAM, 0)
	if err := syscall.Bind(fd, &syscall.SockaddrUnix{Name: sock}); err != nil {
		t.Fatal(err)
	}
	syscall.Close(fd) // leaves the file behind, nobody bound
	p := newPlatform(t, always(200))
	m := newManager(t, "stale", mgrOpts{platformURL: p.URL(), socket: sock})
	sendOK := waitFor(5*time.Second, func() bool { return len(p.Requests()) > 0 }) &&
		sendRaw(t, sock, encodeAll([]ev{{"redis", "default", `App\Jobs\S`, "succeeded", 1, nil, nil}})).OK == 1
	rec.check(t, "socket.stale_removed", m.alive() && sendOK, "manager started over a stale socket file and receives on it")

	// A second manager on the same live socket must refuse.
	m2 := newManager(t, "live_refused", mgrOpts{platformURL: p.URL(), socket: sock})
	exited := waitFor(3*time.Second, func() bool { return !m2.alive() })
	stillOK := sendRaw(t, sock, encodeAll([]ev{{"redis", "default", `App\Jobs\S`, "succeeded", 1, nil, nil}})).OK == 1
	rec.check(t, "socket.live_refused", exited && m2.exitCode != 0 && m.alive() && stillOK,
		"second instance exited=%v code=%d; first alive=%v and still receiving=%v", exited, m2.exitCode, m.alive(), stillOK)
	m.stop(6 * time.Second)

	reg := filepath.Join(dir, "regular")
	os.WriteFile(reg, []byte("keep me"), 0o644)
	m3 := newManager(t, "regular_file", mgrOpts{platformURL: p.URL(), socket: reg})
	exited3 := waitFor(3*time.Second, func() bool { return !m3.alive() })
	data, _ := os.ReadFile(reg)
	rec.check(t, "socket.regular_file_refused", exited3 && m3.exitCode != 0 && string(data) == "keep me", "exited=%v code=%d file intact=%v", exited3, m3.exitCode, string(data) == "keep me")
}

// TestKill9 needs Linux (Pdeathsig).
func TestKill9(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		rec.skip(t, "kill9.child_gone", "needs Linux Pdeathsig; runs in the Docker pass")
		return
	}
	p := newPlatform(t, always(200))
	m := newManager(t, "kill9", mgrOpts{platformURL: p.URL()})
	waitFor(5*time.Second, func() bool { return len(m.events("start")) > 0 })
	time.Sleep(500 * time.Millisecond)
	child := m.events("start")[0].Pid
	before := pidAlive(child)
	m.signal(syscall.SIGKILL)
	<-m.done
	gone := waitFor(2*time.Second, func() bool { return !pidAlive(child) })
	rec.check(t, "kill9.child_gone", before && gone, "child pid %d alive before=%v, gone within 2 s of kill -9 of the manager=%v", child, before, gone)
	// Socket is left behind on kill -9; the next start must treat it as stale.
	m2 := newManager(t, "kill9_restart", mgrOpts{platformURL: p.URL(), socket: m.sock})
	ok := waitFor(5*time.Second, func() bool { return len(m2.events("start")) > 0 }) && m2.alive()
	rec.check(t, "kill9.restart_over_stale_socket", ok, "a new manager starts on the socket left by the killed one")
	m2.stop(6 * time.Second)
}

// TestGrandchild: a helper process started by the console (same process
// group, holding the stdout pipe) must be gone after SIGHUP and SIGTERM.
func TestGrandchild(t *testing.T) {
	t.Parallel()
	p := newPlatform(t, always(200))
	m := newManager(t, "grandchild", mgrOpts{platformURL: p.URL(), mode: "spawn"})
	if !waitFor(5*time.Second, func() bool { return len(m.events("grandchild")) >= 1 }) {
		t.Fatal("no grandchild")
	}
	first := m.events("grandchild")[0].Pid
	m.signal(syscall.SIGHUP)
	ok := waitFor(5*time.Second, func() bool { return len(m.events("grandchild")) >= 2 })
	goneHup := waitFor(2*time.Second, func() bool { return !pidAlive(first) })
	rec.check(t, "child.group_killed_on_restart", ok && goneHup, "grandchild pid %d gone after SIGHUP restart=%v; new one started=%v", first, goneHup, ok)
	second := m.events("grandchild")
	elapsed, exited := m.stop(6 * time.Second)
	goneTerm := len(second) >= 2 && waitFor(2*time.Second, func() bool { return !pidAlive(second[1].Pid) })
	rec.check(t, "child.group_killed_on_stop", exited && elapsed <= 5*time.Second && goneTerm, "grandchild gone after SIGTERM=%v; manager exited in %v", goneTerm, elapsed.Round(10*time.Millisecond))
}

// TestPlatformDownDefaultCaps: the RSS bound with the production buffer
// caps (240 batches / 8 MiB), for well over 240 flush intervals.
func TestPlatformDownDefaultCaps(t *testing.T) {
	t.Parallel()
	p := newPlatform(t, always(200))
	p.Down()
	m := newManager(t, "down_default", mgrOpts{platformURL: p.URL()})
	waitFor(5*time.Second, func() bool { return len(m.events("start")) > 0 })
	var sent int
	var rssMax int64
	end := time.Now().Add(85 * time.Second) // ~280 flushes at 300 ms
	for time.Now().Before(end) {
		r := runWorker(t, "-socket", m.sock, "-mode", "flood", "-n", "20000", "-keys", "3000", "-pace-every", "200", "-pace-sleep", "1ms")
		sent += r.OK
		rssMax = max(rssMax, rssKB(m.pid()))
		time.Sleep(200 * time.Millisecond)
		rssMax = max(rssMax, rssKB(m.pid()))
	}
	rec.metric("down_default.rss_kb_max", fmt.Sprint(rssMax))
	if raceBuild {
		rec.skip(t, "down_default.rss", "race-instrumented manager; bound asserted in the Linux run")
	} else {
		rec.check(t, "down_default.rss", rssMax > 0 && rssMax <= rssBoundKB, "max RSS %d KiB after 85 s down with default caps, %d events over 3000 job names (bound %d KiB)", rssMax, sent, rssBoundKB)
	}
	p.Up(t)
	// Let the buffer drain: up to 240 batches; the race-built harness parses slowly.
	waitFor(90*time.Second, func() bool {
		r := p.Requests()
		return len(r) > 0 && time.Since(r[len(r)-1].At) > 3*time.Second
	})
	m.stop(6 * time.Second)
	stored := p.Stored()
	got := totalEvents(stored)
	_, dropped := sumJobs(stored)
	rec.metric("down_default.events", fmt.Sprintf("sent_ok=%d delivered=%d dropped_events=%d batches_delivered=%d", sent, got, dropped, len(stored)))
	rec.check(t, "down_default.accounting", got > 0 && int64(sent) == got+dropped, "sent_ok %d == delivered %d + dropped_events %d", sent, got, dropped)
	checkBatches(t, "down_default", p.Requests(), m.token)
}
