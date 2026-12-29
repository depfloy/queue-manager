package pool

import (
	"cmp"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/depfloy/queue-manager/internal/supervise"
)

// Options tune a Runner.
type Options struct {
	Tick          time.Duration // reconcile: start what is missing, stop what is too many
	ScaleInterval time.Duration
	Window        time.Duration // how far back busy time is averaged
	UpCooldown    time.Duration
	DownCooldown  time.Duration
	DownAfter     time.Duration // demand must stay lower this long before a worker goes
	SampleMaxAge  time.Duration
	HealthyAfter  time.Duration // a worker that lived this long did not crash on start
	BackoffMin    time.Duration
	BackoffMax    time.Duration
	FailAfter     int
	FreezeMaxAge  time.Duration
	ReleaseWait   time.Duration // longest wait for the platform before the first worker (Target.FollowRelease)
	Warmup        time.Duration // a younger worker has not reached its usual memory yet
	WorkerMemory  int64         // bytes per worker instead of the measured value; 0 measures
	Meminfo       string
	Log           *slog.Logger
}

const (
	quickExit      = time.Second
	blockedEvery   = time.Minute
	maxScaling     = 200
	maxOutputLines = 5
	maxOutputLine  = 300

	exitMemory = 12 // PHP's queue:work: memory limit reached, a normal exit
)

// Target is everything a reload can change.
type Target struct {
	Runtime   string
	Console   []string
	Dir       string // goes through `current`
	Env       []string
	Freeze    string
	ReserveMB int
	// FollowRelease: start no worker before the platform said which release
	// is live, or ReleaseWait passed.
	FollowRelease bool
	Pools         []Policy
	Invalid       []Invalid
}

type worker struct {
	proc     *supervise.Process
	pid      int
	started  time.Time
	stale    bool // runs an older release or command
	rss      int64
	stop     chan time.Duration
	out      *lastLines
	stopping bool
}

type pool struct {
	pol     Policy
	bad     string // why the definition is unusable; the previous one keeps running
	known   bool   // pol was valid at least once
	removed bool
	args    string

	active   []*worker // oldest first
	draining []*worker
	target   int
	wanted   int
	limited  string

	load     *load
	history  []reading // wanted per scaling tick, for DownAfter
	lastUp   time.Time
	lastDown time.Time
	blocked  time.Time

	failures  int
	lastCrash time.Time
	nextStart time.Time
	holds     []time.Time // replacements of workers that exited at once
	peakRSS   int64

	started, crashes, killed int64
	lastExit                 string
}

type exit struct {
	p      *pool
	w      *worker
	killed bool
}

// Runner owns the pools.
type Runner struct {
	opts  Options
	cmds  chan func()
	exits chan exit
	done  chan struct{}

	// owned by the loop
	t        Target
	release  string    // resolved t.Dir the workers run in
	name     string    // the release's name, for the batch and the lock
	expected string    // the platform wants no jobs taken on any other release
	told     string    // the release the workers ran in when it said so
	held     bool      // release is not the expected one
	asking   time.Time // zero, or: no worker until the platform answers or this passes
	pools    map[string]*pool
	queues   map[queueKey]*queueLoad
	scaling  []Scaling
	stopping bool
	frozen   bool
	idle     chan struct{} // closed when a shutdown has no worker left
}

func New(t Target, opts Options) *Runner {
	r := &Runner{
		opts: opts, cmds: make(chan func(), 64), exits: make(chan exit, 64), done: make(chan struct{}),
		pools: map[string]*pool{}, queues: map[queueKey]*queueLoad{}, idle: make(chan struct{}),
	}
	r.apply(t)
	if t.FollowRelease {
		r.asking = time.Now().Add(opts.ReleaseWait)
	}
	return r
}

// Run loops until Close.
func (r *Runner) Run() {
	tick := time.NewTicker(r.opts.Tick)
	defer tick.Stop()
	scale := time.NewTicker(r.opts.ScaleInterval)
	defer scale.Stop()
	r.reconcile()
	for {
		select {
		case <-r.done:
			return
		case f := <-r.cmds:
			f()
		case e := <-r.exits:
			r.exited(e)
			r.reconcile()
		case <-scale.C:
			r.scale()
			r.reconcile()
		case <-tick.C:
			r.reconcile()
		}
	}
}

// Close ends the loop; call it after Shutdown finished.
func (r *Runner) Close() { close(r.done) }

func (r *Runner) do(f func()) {
	select {
	case r.cmds <- f:
	case <-r.done:
	}
}

// Reload applies a new target and rolls workers whose release or command changed.
func (r *Runner) Reload(t Target) { r.do(func() { r.apply(t); r.reconcile() }) }

// Expect takes what the platform said about releases: no new job may be taken
// on any other than this one; "" lifts that. It stays until the next answer,
// so a platform that is down neither stops workers nor lets a held server go.
func (r *Runner) Expect(release string) {
	r.do(func() {
		r.asking = time.Time{}
		r.expected, r.told = release, r.name
		r.reconcile()
	})
}

// follow compares the live release with the expected one. The symlink is read
// again each time: the release may arrive while nobody can send a SIGHUP. What
// was said counts for the release it was said to: one that came since is newer
// than the answer, and works until the next.
func (r *Runner) follow(now time.Time) {
	if !r.asking.IsZero() && now.After(r.asking) {
		r.asking = time.Time{}
		r.opts.Log.Warn("the platform did not say which release is live; starting the workers")
	}
	held := false
	if r.expected != "" {
		resolved, name := resolveRelease(r.t.Dir)
		if name == r.expected && resolved != r.release {
			r.move(resolved, name)
		}
		held = r.name == r.told && r.name != r.expected
	}
	if held != r.held {
		if held {
			r.opts.Log.Warn("not on the project's live release; taking no new jobs", "release", r.name, "live", r.expected)
		} else {
			r.opts.Log.Info("on the project's live release; taking jobs", "release", r.name)
		}
	}
	r.held = held
}

// move makes every worker of the old release finish its job and be replaced.
func (r *Runner) move(resolved, name string) {
	r.release, r.name = resolved, name
	for _, p := range r.pools {
		for _, w := range p.active {
			w.stale = true
		}
		p.failures, p.nextStart, p.holds = 0, time.Time{}, nil
	}
}

// resolveRelease is where dir really is, and the release's name: the directory
// `current` points at (dir may be a subdirectory of it). Both are empty while
// dir does not exist.
func resolveRelease(dir string) (resolved, name string) {
	resolved, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return "", ""
	}
	root := dir
	if before, _, found := strings.Cut(dir+"/", "/current/"); found {
		root = before + "/current"
	}
	if root, err = filepath.EvalSymlinks(root); err != nil {
		return "", ""
	}
	return resolved, filepath.Base(root)
}

// waiting: the pools behave as paused, whatever their own setting.
func (r *Runner) waiting() bool { return r.held || !r.asking.IsZero() }

// Finished tells the scaler about one attempt. It never blocks: under a flood
// the scaler may miss some, the shipped counts do not.
func (r *Runner) Finished(connection, queue string, d time.Duration) {
	now := time.Now()
	select {
	case r.cmds <- func() {
		for _, p := range r.pools {
			if p.known && p.pol.Connection == connection && slices.Contains(p.pol.Queues, queue) {
				p.load.finished(now, d)
			}
		}
	}:
	default:
	}
}

// Observe takes the counts of one snapshot line.
func (r *Runner) Observe(samples []Sample) {
	now := time.Now()
	r.do(func() {
		for _, s := range samples {
			k := queueKey{s.Connection, s.Queue}
			q := r.queues[k]
			if q == nil {
				q = &queueLoad{}
				r.queues[k] = q
			}
			since := q.pendingSince
			switch {
			case s.Pending == 0:
				since = time.Time{}
			case since.IsZero():
				since = now
			}
			*q = queueLoad{Sample: s, at: now, pendingSince: since}
		}
		for _, p := range r.pools {
			var reserved int64
			seen := false
			for _, s := range samples {
				if s.Connection == p.pol.Connection && slices.Contains(p.pol.Queues, s.Queue) {
					reserved += s.Reserved
					seen = true
				}
			}
			if seen {
				p.load.reserved(now, reserved)
			}
		}
	})
}

// Shutdown sends every worker SIGTERM at once; the channel closes when all are
// gone, each pool within its own stop_wait_seconds.
func (r *Runner) Shutdown() <-chan struct{} {
	r.do(func() {
		if r.stopping {
			return
		}
		r.stopping = true
		r.reconcile()
	})
	return r.idle
}

// Kill cuts a shutdown short.
func (r *Runner) Kill() {
	r.do(func() {
		for _, p := range r.pools {
			for _, w := range slices.Concat(p.active, p.draining) {
				w.proc.Kill()
			}
		}
	})
}

func (r *Runner) apply(t Target) {
	release, name := resolveRelease(t.Dir)
	if release == "" {
		release, name = r.release, r.name // mid-switch or gone: do not roll onto nothing
	}
	moved := release != r.release
	r.release, r.name = release, name
	r.t = t

	keep := map[string]bool{}
	for _, pol := range t.Pools {
		keep[pol.ID] = true
		p := r.pools[pol.ID]
		if p == nil {
			p = &pool{load: newLoad(r.opts.Window)}
			r.pools[pol.ID] = p
		}
		old, wasKnown := p.pol, p.known
		p.pol, p.known, p.bad, p.removed = pol, true, "", false
		args := strings.Join(slices.Concat(t.Console, pol.Args(t.Runtime)), "\x00")
		if moved || args != p.args {
			for _, w := range p.active {
				w.stale = true
			}
			p.failures, p.nextStart, p.holds = 0, time.Time{}, nil
		}
		p.args = args
		target := min(max(p.target, pol.floor()), pol.ceil())
		if wasKnown && target != p.target {
			reason := "policy"
			if pol.Mode == ModeManual && old.Mode == ModeManual {
				reason = "manual"
			}
			r.record(Scaling{Pool: pol.ID, From: p.target, To: target, Wanted: target, Reason: reason})
		}
		if target != p.target {
			p.history = nil
		}
		p.target = target
		if pol.Mode == ModeManual {
			p.wanted, p.limited = target, ""
		}
	}
	for _, bad := range t.Invalid {
		if bad.ID == "" {
			r.opts.Log.Warn("a pool definition was ignored", "reason", bad.Reason)
			continue
		}
		keep[bad.ID] = true
		p := r.pools[bad.ID]
		if p == nil {
			p = &pool{load: newLoad(r.opts.Window)}
			r.pools[bad.ID] = p
		}
		p.bad, p.removed = bad.Reason, false
		r.opts.Log.Warn("pool definition refused", "pool", bad.ID, "reason", bad.Reason, "previous_kept", p.known)
		if moved {
			for _, w := range p.active {
				w.stale = true
			}
		}
	}
	for id, p := range r.pools {
		if !keep[id] {
			p.removed = true
		}
	}
}

func (r *Runner) ordered() []*pool {
	out := make([]*pool, 0, len(r.pools))
	for _, p := range r.pools {
		out = append(out, p)
	}
	slices.SortFunc(out, func(a, b *pool) int {
		return cmp.Or(cmp.Compare(b.pol.Priority, a.pol.Priority), cmp.Compare(a.pol.ID, b.pol.ID))
	})
	return out
}

func (r *Runner) desired(p *pool) int {
	if r.stopping {
		return 0
	}
	return r.wants(p)
}

// wants is the same without a shutdown, which the reports leave out.
func (r *Runner) wants(p *pool) int {
	if r.waiting() || p.removed || !p.known || p.pol.Paused {
		return 0
	}
	return p.target
}

// reconcile brings every pool to its target.
func (r *Runner) reconcile() {
	now := time.Now()
	r.follow(now)
	mem := r.memory(now)
	left := 0
	for _, p := range r.ordered() {
		if p.failures > 0 && now.Sub(p.lastCrash) >= r.opts.HealthyAfter &&
			slices.ContainsFunc(p.active, func(w *worker) bool {
				return w.started.After(p.lastCrash) && now.Sub(w.started) >= r.opts.HealthyAfter
			}) {
			p.failures = 0
		}
		p.holds = slices.DeleteFunc(p.holds, func(t time.Time) bool { return !t.After(now) })

		// Old release or old command: no new job may start on it.
		for _, w := range slices.Clone(p.active) {
			if w.stale {
				r.drain(p, w)
			}
		}
		n := r.desired(p)
		for len(p.active) > n {
			r.drain(p, p.active[len(p.active)-1])
		}
		for len(p.active)+len(p.holds) < n && !p.nextStart.After(now) {
			// A replacement next to workers that still finish their last job
			// is extra memory; the first one always starts.
			if len(p.active) > 0 && len(p.active)+len(p.draining) >= n {
				if len(p.active)+len(p.draining) >= 2*n || !mem.take(r.perWorker(p)) {
					break
				}
			}
			r.start(p, now)
		}
		if p.removed && len(p.active)+len(p.draining) == 0 {
			for id, q := range r.pools {
				if q == p {
					delete(r.pools, id)
				}
			}
		}
		left += len(p.active) + len(p.draining)
	}
	if r.stopping && left == 0 {
		select {
		case <-r.idle:
		default:
			close(r.idle)
		}
	}
}

func (r *Runner) start(p *pool, now time.Time) {
	if p.failures > 0 {
		p.nextStart = now.Add(r.backoff(p.failures))
	}
	out := &lastLines{}
	proc, err := supervise.Start(supervise.Spec{
		Path: r.t.Console[0], Args: slices.Concat(r.t.Console[1:], p.pol.Args(r.t.Runtime)),
		Dir: r.t.Dir, Env: r.t.Env, Stdout: out.read, Stderr: out.read,
	})
	if err != nil {
		p.lastExit = "could not start"
		r.crashed(p, now)
		r.opts.Log.Error("worker start failed", "pool", p.pol.ID, "error", err)
		return
	}
	w := &worker{proc: proc, pid: proc.Pid(), started: now, stop: make(chan time.Duration, 1), out: out}
	p.active = append(p.active, w)
	p.started++
	r.opts.Log.Info("worker started", "pool", p.pol.ID, "pid", w.pid)
	go func() {
		killed := false
		select {
		case <-proc.Done():
		case grace := <-w.stop:
			killed = proc.StopLeader(grace)
		}
		proc.Release()
		select {
		case r.exits <- exit{p, w, killed}:
		case <-r.done:
		}
	}()
}

func (r *Runner) drain(p *pool, w *worker) {
	p.active = slices.DeleteFunc(p.active, func(x *worker) bool { return x == w })
	p.draining = append(p.draining, w)
	w.stopping = true
	w.stop <- p.pol.stopWait()
}

func (r *Runner) backoff(failures int) time.Duration {
	d := r.opts.BackoffMin
	for i := 1; i < failures && d < r.opts.BackoffMax; i++ {
		d *= 2
	}
	return min(d, r.opts.BackoffMax)
}

func (r *Runner) crashed(p *pool, now time.Time) {
	p.failures++
	p.crashes++
	p.lastCrash = now
	p.nextStart = now.Add(r.backoff(p.failures))
}

func (r *Runner) exited(e exit) {
	p, w, now := e.p, e.w, time.Now()
	same := func(x *worker) bool { return x == w }
	p.active = slices.DeleteFunc(p.active, same)
	p.draining = slices.DeleteFunc(p.draining, same)
	code, desc, lived := w.proc.ExitCode(), w.proc.ExitDescription(), now.Sub(w.started)
	log := r.opts.Log.With("pool", p.pol.ID, "pid", w.pid, "exit", desc, "uptime", lived.Round(time.Millisecond).String())
	if w.stopping {
		if e.killed {
			p.killed++
			p.lastExit = desc
			log.Warn("worker did not finish in stop_wait_seconds and was killed")
		} else {
			log.Info("worker stopped")
		}
		return
	}
	if code == 0 || r.t.Runtime == "php" && code == exitMemory {
		if lived < quickExit {
			p.holds = append(p.holds, now.Add(quickExit))
		}
		log.Info("worker exited; replacing it")
		return
	}
	p.lastExit = desc
	if lived < r.opts.HealthyAfter {
		r.crashed(p, now)
		log.Warn("worker crashed", "failures", p.failures, "output", w.out.text())
		return
	}
	log.Warn("worker exited; replacing it", "output", w.out.text())
}

// isFrozen: a deploy is running. An old file is a deploy that died.
func (r *Runner) isFrozen(now time.Time) bool {
	st, err := os.Stat(r.t.Freeze)
	return err == nil && now.Sub(st.ModTime()) < r.opts.FreezeMaxAge
}

// scale decides the target of every automatic pool.
func (r *Runner) scale() {
	now := time.Now()
	r.frozen = r.isFrozen(now)
	mem := r.memory(now)
	for _, p := range r.ordered() {
		p.load.decay(now)
		for _, w := range slices.Concat(p.active, p.draining) {
			w.rss = rss(w.pid)
			if now.Sub(w.started) >= r.opts.Warmup {
				p.peakRSS = max(p.peakRSS, w.rss)
			}
		}
		if !p.known || p.removed || p.pol.Mode != ModeAuto {
			continue
		}
		d := r.demand(p, now)
		if r.stopping || r.frozen || r.waiting() || p.pol.Paused || !d.fresh || p.failures >= r.opts.FailAfter {
			p.history = nil
			continue
		}
		raw, reason := want(d, p.load, p.target, p.pol.Concurrency, time.Duration(p.pol.TargetWait)*time.Second, p.pol.share())
		p.wanted = max(raw, p.pol.Min)
		wanted := min(p.wanted, p.pol.Max)
		p.limited = ""
		if p.wanted > p.pol.Max {
			p.limited = "max"
		}
		p.history = append(p.history, reading{now, float64(wanted)})
		p.history = slices.DeleteFunc(p.history, func(h reading) bool { return now.Sub(h.at) > r.opts.DownAfter })

		ev := Scaling{Pool: p.pol.ID, From: p.target, Wanted: p.wanted, Reason: reason, Pending: d.pending, WaitMs: d.waitMs}
		switch {
		case wanted > p.target:
			room := min(wanted-p.target, max(2, p.target))
			grow := 0
			for grow < room && mem.take(r.perWorker(p)) {
				grow++
			}
			if grow < room {
				p.limited = "memory"
			}
			ev.LimitedBy = p.limited
			if grow == 0 {
				if now.Sub(p.blocked) >= blockedEvery {
					p.blocked = now
					ev.To, ev.Reason = p.target, "blocked"
					r.record(ev)
				}
				continue
			}
			if now.Sub(p.lastUp) < r.opts.UpCooldown {
				continue
			}
			p.lastUp = now
			p.target += grow
			ev.To = p.target
			r.record(ev)
		case wanted < p.target && r.quiet(p, now) && now.Sub(p.lastDown) >= r.opts.DownCooldown:
			p.lastDown = now
			p.target--
			ev.To, ev.Reason = p.target, "idle"
			r.record(ev)
		}
	}
}

// quiet: for all of DownAfter, fewer workers than now would have done.
func (r *Runner) quiet(p *pool, now time.Time) bool {
	if now.Sub(p.history[0].at) < r.opts.DownAfter-2*r.opts.ScaleInterval || now.Sub(p.lastUp) < r.opts.DownAfter {
		return false
	}
	return !slices.ContainsFunc(p.history, func(h reading) bool { return int(h.v) >= p.target })
}

func (r *Runner) demand(p *pool, now time.Time) demand {
	d := demand{}
	for _, name := range p.pol.Queues {
		q := r.queues[queueKey{p.pol.Connection, name}]
		if q == nil {
			continue
		}
		if now.Sub(q.at) > r.opts.SampleMaxAge {
			return demand{}
		}
		d.fresh = true
		d.pending += q.Pending
		if q.OldestAgeMs != nil && q.Pending > 0 && (d.waitMs == nil || *q.OldestAgeMs > *d.waitMs) {
			v := *q.OldestAgeMs
			d.waitMs = &v
		}
		if !q.pendingSince.IsZero() {
			d.waiting = max(d.waiting, now.Sub(q.pendingSince))
		}
	}
	return d
}

// budget is the memory new workers may still take in this round.
type budget struct {
	known bool
	left  int64
}

func (b *budget) take(n int64) bool {
	if !b.known {
		return true
	}
	if b.left < n {
		return false
	}
	b.left -= n
	return true
}

func (r *Runner) perWorker(p *pool) int64 {
	if r.opts.WorkerMemory > 0 {
		return r.opts.WorkerMemory
	}
	if p.peakRSS > 0 {
		return p.peakRSS
	}
	if r.t.Runtime == "php" {
		return 80 << 20
	}
	return 32 << 20
}

func (r *Runner) memory(now time.Time) *budget {
	total, available, ok := meminfo(r.opts.Meminfo)
	if !ok {
		return &budget{}
	}
	reserve := int64(r.t.ReserveMB) << 20
	if reserve == 0 {
		reserve = max(256<<20, total/10)
	}
	left := available - reserve
	for _, p := range r.pools {
		for _, w := range p.active {
			if now.Sub(w.started) < r.opts.Warmup {
				left -= max(0, r.perWorker(p)-rss(w.pid))
			}
		}
		// Already granted, not started yet.
		left -= int64(max(0, r.desired(p)-len(p.active)-len(p.draining))) * r.perWorker(p)
	}
	return &budget{known: true, left: left}
}
