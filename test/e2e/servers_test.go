package e2e

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Two servers run the same pool: two managers against one queue on disk, each
// with its share (docs/queues-pools.md in the platform repository).

func shared(share float64, lo, hi, target int) map[string]any {
	p := auto("a", "mail", lo, hi, target)
	p["share"] = share
	return p
}

// neighbour is a second server on r's queue, with a platform of its own.
func (r *poolRig) neighbour(t *testing.T, scenario string, flags []string, pools ...map[string]any) *poolRig {
	n := newPoolRig(t, scenario, flags, pools...)
	n.qdir = r.qdir
	n.env = []string{"FAKE_QDIR=" + r.qdir, "FAKE_CURRENT=" + filepath.Join(n.dir, "current")}
	n.setPools(pools...)
	return n
}

func (r *poolRig) size() int { return len(r.workers("mail")) }

// steady pushes ten jobs a second for d and returns the mean number of
// workers over its second half, and how many times the sum changed there.
func steady(d, job time.Duration, push func(time.Duration), sizes ...func() int) (mean float64, changes int, series []string) {
	begin := time.Now()
	last, n := -1, 0
	next := begin
	for i := 1; time.Since(begin) < d; i++ {
		push(job)
		if time.Since(begin) > d/2 && time.Now().After(next) {
			next = time.Now().Add(max(d/120, 200*time.Millisecond))
			sum := 0
			row := fmt.Sprintf("%.1f", time.Since(begin).Seconds())
			for _, size := range sizes {
				v := size()
				sum += v
				row += fmt.Sprintf("\t%d", v)
			}
			series = append(series, row)
			if last >= 0 && sum != last {
				changes++
			}
			last = sum
			mean += float64(sum)
			n++
		}
		time.Sleep(time.Until(begin.Add(time.Duration(i) * 100 * time.Millisecond)))
	}
	return mean / float64(max(n, 1)), changes, series
}

// steadyFor: E2E_STEADY=30m runs the same with the production intervals.
func steadyFor() (time.Duration, []string, int) {
	if v := os.Getenv("E2E_STEADY"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			panic(err)
		}
		return d, []string{"--pool-tick=1s", "--scale-interval=5s", "--scale-window=1m", "--scale-up-cooldown=10s",
			"--scale-down-cooldown=30s", "--scale-down-after=2m", "--scale-sample-max-age=1m"}, 30
	}
	return 30 * time.Second, nil, 2
}

func TestShareSteady(t *testing.T) {
	t.Parallel()
	d, flags, target := steadyFor()
	results := make([]float64, 3)
	t.Run("servers", func(t *testing.T) {
		for i, shares := range [][]float64{{1}, {0.5, 0.5}, {0.75, 0.25}} {
			name := fmt.Sprintf("share_steady_%d", i)
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				one := newPoolRig(t, name, flags, shared(shares[0], 1, 20, target))
				if len(shares) == 1 {
					one.setPools(auto("a", "mail", 1, 20, target))
				}
				one.start()
				rigs := []*poolRig{one}
				sizes := []func() int{one.size}
				if len(shares) == 2 {
					two := one.neighbour(t, name+"b", flags, shared(shares[1], 1, 20, target))
					two.start()
					rigs, sizes = append(rigs, two), append(sizes, two.size)
				}
				// Six jobs at once.
				mean, changes, series := steady(d, 600*time.Millisecond, func(j time.Duration) { one.push("mail", 1, j) }, sizes...)
				results[i] = mean
				os.WriteFile(strings.TrimSuffix(resultLogPath, ".log")+"."+label+"."+name+".tsv", []byte(strings.Join(series, "\n")+"\n"), 0o644)
				ups := 0
				since := time.Now().Add(-d / 2).Unix()
				for _, r := range rigs {
					for _, s := range r.decisions("a") {
						if s.TS >= since && s.To > s.From {
							ups++
						}
					}
				}
				rec.check(t, "share.steady["+name+"]", ups <= 2*len(shares), "%.1f workers on average, the sum changed %d times and grew %d times in the second half of %s", mean, changes, ups, d)
				left := one.count("mail", "pending")
				rec.check(t, "share.keeps_up["+name+"]", left < 10*target+10, "%d jobs waiting at the end", left)
				for _, r := range rigs {
					r.finish()
				}
			})
		}
	})
	for i, name := range []string{"even", "uneven"} {
		rec.check(t, "share.total["+name+"]", results[0] > 0 && results[i+1] <= results[0]+2, "%.1f workers on two servers, %.1f on one", results[i+1], results[0])
	}
}

func TestShareServerGone(t *testing.T) {
	t.Parallel()
	one := newPoolRig(t, "share_gone", nil, shared(0.5, 1, 8, 1))
	two := one.neighbour(t, "share_gone_b", nil, shared(0.5, 1, 8, 1))
	one.start()
	two.start()
	one.want("share.both_up", "mail", 1, 5*time.Second)
	one.push("mail", 40, 400*time.Millisecond)
	time.Sleep(2 * time.Second)
	two.cmd.Process.Kill() // the server lost its power; its share is still in the other's config
	one.p.Down()           // and nobody is there to change it
	// Twenty jobs at once, more than eight workers do.
	quit := make(chan struct{})
	fed := make(chan struct{})
	go func() {
		defer close(fed)
		for {
			select {
			case <-quit:
				return
			case <-time.After(20 * time.Millisecond):
				one.push("mail", 1, 400*time.Millisecond)
			}
		}
	}()
	ok := waitFor(20*time.Second, func() bool { return one.size() == 8 })
	rec.check(t, "share.takes_over", ok, "%d workers of max 8 with half the share", one.size())
	time.Sleep(6 * time.Second)
	rec.check(t, "share.stays_up", one.size() == 8, "%d workers six seconds later", one.size())
	close(quit)
	<-fed
	one.finish()
}

func TestShareInvalid(t *testing.T) {
	t.Parallel()
	r := newPoolRig(t, "share_invalid", nil, shared(1.5, 1, 4, 1), auto("b", "other", 1, 2, 1))
	r.start()
	r.want("share.invalid_isolated", "other", 1, 5*time.Second)
	ok := waitFor(3*time.Second, func() bool { return r.last("a").State == "invalid" })
	rec.check(t, "share.invalid_reported", ok && r.size() == 0, "state %q, %d workers", r.last("a").State, r.size())
	r.finish()
}

func (r *poolRig) lastBatch() poolBatch {
	if b := r.batches(); len(b) > 0 {
		return b[len(b)-1]
	}
	return poolBatch{}
}

func TestHold(t *testing.T) {
	t.Parallel()
	r := newPoolRig(t, "hold", nil, manual("a", "mail", 2))
	r.p.live("r1", true)
	r.start()
	r.want("hold.same_release_runs", "mail", 2, 5*time.Second)
	ok := waitFor(3*time.Second, func() bool { return r.lastBatch().Release == "r1" })
	rec.check(t, "hold.release_reported", ok && !r.lastBatch().Held, "%q, held %v", r.lastBatch().Release, r.lastBatch().Held)

	r.push("mail", 2, 3*time.Second)
	waitFor(3*time.Second, func() bool { return r.count("mail", "reserved") == 2 })
	r.p.live("r2", true) // deployed elsewhere; this server does not have it
	r.want("hold.workers_stop", "mail", 0, 8*time.Second)
	rec.check(t, "hold.jobs_finished", r.count("mail", "done") == 2 && r.count("mail", "reserved") == 0, "%d done, %d cut short", r.count("mail", "done"), r.count("mail", "reserved"))
	r.push("mail", 3, 100*time.Millisecond)
	time.Sleep(2 * time.Second)
	rec.check(t, "hold.takes_nothing", r.count("mail", "pending") == 3, "%d of 3 jobs still wait", r.count("mail", "pending"))
	b := r.lastBatch()
	rec.check(t, "hold.reported", b.Held && b.Release == "r1" && r.last("a").State == "paused", "held %v on %s, state %s", b.Held, b.Release, r.last("a").State)

	// The platform is gone: what it said last stays.
	r.p.Down()
	time.Sleep(2 * time.Second)
	rec.check(t, "hold.survives_platform_down", r.size() == 0 && r.count("mail", "pending") == 3, "%d workers", r.size())

	// The release arrives; nobody can send a signal or answer a batch.
	r.release("r2")
	r.want("hold.ends_by_itself", "mail", 2, 5*time.Second)
	ok = waitFor(3*time.Second, func() bool { return r.count("mail", "done") == 5 })
	on := map[string]bool{}
	for _, e := range r.workEvents("work", "mail") {
		if pidAlive(e.Pid) {
			on[filepath.Base(e.Release)] = true
		}
	}
	rec.check(t, "hold.new_release", ok && len(on) == 1 && on["r2"], "%d done, workers on %v", r.count("mail", "done"), on)
	before := r.workers("mail")
	r.signal(syscall.SIGHUP) // the panel's signal comes after it: nothing to roll
	time.Sleep(1500 * time.Millisecond)
	rec.check(t, "hold.not_rolled_twice", fmt.Sprint(before) == fmt.Sprint(r.workers("mail")), "%v then %v", before, r.workers("mail"))
	// A deploy brings the next one before the next answer: what was said last
	// is about an older release, and must not stop this one.
	r.release("r3")
	r.signal(syscall.SIGHUP)
	time.Sleep(time.Second)
	r.push("mail", 2, 50*time.Millisecond)
	ok = waitFor(3*time.Second, func() bool { return r.count("mail", "done") == 7 })
	rec.check(t, "hold.newer_than_answer", ok && r.size() == 2, "%d done, %d workers", r.count("mail", "done"), r.size())
	r.p.Up(t)

	// An older platform (or one that has nothing to say) lifts the hold.
	r.p.live("r4", true)
	r.want("hold.again", "mail", 0, 8*time.Second)
	r.p.live("", false)
	r.want("hold.old_platform_lifts", "mail", 2, 8*time.Second)
	r.p.live("r4", false)
	time.Sleep(2 * time.Second)
	rec.check(t, "hold.only_when_told", r.size() == 2, "%d workers when the platform names another release without a hold", r.size())
	r.finish()
}

func TestHoldSubdirectoryAndStoreDown(t *testing.T) {
	t.Parallel()
	r := newPoolRig(t, "hold_subdir", nil, auto("a", "mail", 1, 4, 1))
	os.MkdirAll(filepath.Join(r.dir, "r1", "apps", "api"), 0o755)
	r.cfg["project_dir"] = filepath.Join(r.dir, "current", "apps", "api")
	r.writeConfig(r.cfg)
	r.p.live("r1", true)
	r.start()
	r.want("hold.subdirectory", "mail", 1, 5*time.Second)
	ok := waitFor(3*time.Second, func() bool { return r.lastBatch().Release == "r1" })
	rec.check(t, "hold.subdirectory_name", ok, "reported %q", r.lastBatch().Release)
	// The metrics store is down: the answer is 503, and still says it.
	r.p.mu.Lock()
	r.p.respond, r.p.release = always(503), "r2"
	r.p.mu.Unlock()
	r.want("hold.with_503", "mail", 0, 8*time.Second)
	r.finish()
}

func TestFollowRelease(t *testing.T) {
	t.Parallel()
	// The server was off during a deployment: it must ask before it works.
	r := newPoolRig(t, "follow", nil, manual("a", "mail", 2))
	r.cfg["follow_release"] = true
	r.writeConfig(r.cfg)
	r.push("mail", 3, 50*time.Millisecond)
	r.p.live("r2", true)
	r.start()
	time.Sleep(3 * time.Second)
	rec.check(t, "follow.asks_first", len(r.workEvents("work", "mail")) == 0 && r.count("mail", "pending") == 3, "%d workers were started on the old release", len(r.workEvents("work", "mail")))
	r.finish()

	// The platform does not answer: work goes on after the wait.
	r = newPoolRig(t, "follow_down", []string{"--release-wait=2s"}, manual("a", "mail", 2))
	r.cfg["follow_release"] = true
	r.writeConfig(r.cfg)
	r.p.Down()
	r.start()
	time.Sleep(time.Second)
	rec.check(t, "follow.waits", r.size() == 0, "%d workers after one second", r.size())
	r.want("follow.platform_down", "mail", 2, 5*time.Second)
	r.p.Up(t)
	waitFor(5*time.Second, func() bool { return len(r.p.Requests()) > 0 })
	r.finish()
}
