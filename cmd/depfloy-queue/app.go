package main

import (
	"bufio"
	"context"
	"io"
	"log/slog"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/depfloy/queue-manager/internal/aggregate"
	"github.com/depfloy/queue-manager/internal/config"
	"github.com/depfloy/queue-manager/internal/pool"
	"github.com/depfloy/queue-manager/internal/proto"
	"github.com/depfloy/queue-manager/internal/receiver"
	"github.com/depfloy/queue-manager/internal/ship"
	"github.com/depfloy/queue-manager/internal/stats"
	"github.com/depfloy/queue-manager/internal/supervise"
)

const (
	maxSnapshotRows   = 500
	shutdownBudget    = 5 * time.Second
	shutdownMargin    = 500 * time.Millisecond
	minStall          = 30 * time.Second
	summaryEvery      = time.Minute
	stderrLineMax     = 512
	stderrLinesPerMin = 60
	freezeFile        = "depfloy-queue.freeze" // next to the socket, written by a deploy
)

type app struct {
	t       tuning
	cfgPath string
	log     *slog.Logger
	agg     *aggregate.Aggregator
	shipper *ship.Shipper
	sup     *supervise.Supervisor
	pools   *pool.Runner

	lastLine atomic.Int64 // unix nanos of the last stdout line or child start

	mu   sync.Mutex // guards cfg and recv
	cfg  *config.Config
	recv *receiver.Receiver

	skipMu  sync.Mutex
	skipped map[string]int64

	// Used only by the flush goroutine, and by shutdown after it stopped.
	windowFrom  time.Time
	lastBatch   time.Time
	lastState   string
	lastSummary time.Time
	finalState  string
}

func newApp(cfgPath string, t tuning, log *slog.Logger) (*app, error) {
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return nil, err
	}
	recv, err := receiver.Open(cfg.Socket)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	a := &app{
		t: t, cfgPath: cfgPath, log: log, cfg: cfg, recv: recv,
		agg:        aggregate.New(aggregate.Limits{MaxKeys: t.maxKeys, MaxSnapshotRows: maxSnapshotRows}),
		skipped:    map[string]int64{},
		windowFrom: now, lastBatch: now, lastSummary: now,
	}
	a.shipper = ship.New(cfg.Endpoint, cfg.Token, ship.Options{
		RetryMin: t.retryMin, RetryMax: t.retryMax, AuthRetry: t.authRetry, HTTPTimeout: t.httpTimeout,
		MaxBatches: t.maxBatches, MaxBytes: t.maxBufferBytes, MaxAge: t.maxBatchAge,
		UserAgent: "depfloy-queue/" + version, Log: log,
		OnDrop: func(events, rejected int64) {
			a.agg.AddDropped(events)
			a.agg.AddRejected(rejected)
		},
		OnReply: func(r ship.Reply) {
			if !r.Hold {
				r.Release = ""
			}
			a.pools.Expect(r.Release)
		},
	})
	po := t.pool
	po.BackoffMin, po.BackoffMax, po.FailAfter, po.Log = t.restartMin, t.restartMax, t.failAfter, log
	a.pools = pool.New(a.poolTarget(cfg), po)
	a.sup = supervise.New(a.childSpec(cfg), supervise.Options{
		StopTimeout: t.stopTimeout, BackoffMin: t.restartMin, BackoffMax: t.restartMax,
		HealthyAfter: t.healthyAfter, FailAfter: t.failAfter, Name: "stats", Log: log,
		OnStart: func(int) { a.lastLine.Store(time.Now().UnixNano()) },
	})
	return a, nil
}

func (a *app) run() int {
	a.mu.Lock()
	cfg, recv := a.cfg, a.recv
	a.mu.Unlock()
	a.log.Info("depfloy-queue started", "version", version, "runtime", cfg.Runtime,
		"socket", cfg.Socket, "endpoint_host", hostOf(cfg.Endpoint), "pid", os.Getpid())

	sigs := make(chan os.Signal, 4)
	signal.Notify(sigs, syscall.SIGHUP, syscall.SIGTERM, syscall.SIGINT)

	go recv.Run(a.handleEvent)
	go a.pools.Run()

	supCtx, stopSup := context.WithCancel(context.Background())
	supDone := make(chan struct{})
	go func() { a.sup.Run(supCtx); close(supDone) }()

	shipCtx, stopShip := context.WithCancel(context.Background())
	shipDone := make(chan struct{})
	go func() { a.shipper.Run(shipCtx); close(shipDone) }()

	loopCtx, stopLoops := context.WithCancel(context.Background())
	loopsDone := make(chan struct{})
	go func() { a.loops(loopCtx); close(loopsDone) }()

	for sig := range sigs {
		if sig == syscall.SIGHUP {
			a.reload()
			continue
		}
		a.log.Info("shutting down", "signal", sig.String())
		break
	}
	// 0. Let the workers finish their jobs. Events, sizes and batches go on
	// meanwhile; a second signal stops waiting.
	idle := a.pools.Shutdown()
	for waiting := true; waiting; {
		select {
		case <-idle:
			waiting = false
		case sig := <-sigs:
			if sig != syscall.SIGHUP {
				a.log.Warn("second signal; killing the remaining workers", "signal", sig.String())
				a.pools.Kill()
			}
		}
	}
	deadline := time.Now().Add(shutdownBudget - shutdownMargin)

	// 1. Stop the stats child (SIGTERM, grace, SIGKILL). Events keep arriving meanwhile.
	a.finalState = a.statsState()
	stopSup()
	<-supDone
	// 2. Stop the periodic loops, read what is queued on the socket, remove it.
	stopLoops()
	<-loopsDone
	a.mu.Lock()
	recv = a.recv
	a.mu.Unlock()
	recv.Close()
	// 3. One last batch, then try to deliver everything buffered before the deadline.
	stopShip()
	<-shipDone
	a.flush(true)
	a.pools.Close()
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	a.shipper.Drain(ctx)
	cancel()
	a.logSummary()
	a.log.Info("depfloy-queue stopped")
	return 0
}

// loops runs the batch ticker and the stall watchdog.
func (a *app) loops(ctx context.Context) {
	flush := time.NewTicker(a.t.flushInterval)
	defer flush.Stop()
	watch := time.NewTicker(min(time.Second, max(a.stallTimeout()/4, 50*time.Millisecond)))
	defer watch.Stop()
	a.mu.Lock()
	ask := a.cfg.FollowRelease
	a.mu.Unlock()
	if ask {
		a.flush(true) // the workers wait for the answer
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-flush.C:
			a.flush(false)
		case <-watch.C:
			stall := a.stallTimeout()
			last := time.Unix(0, a.lastLine.Load())
			if a.sup.State() == supervise.Running && time.Since(last) > stall {
				a.log.Warn("stats child printed nothing; restarting it", "silent_for", time.Since(last).Round(time.Second).String())
				a.lastLine.Store(time.Now().UnixNano())
				a.sup.Kick()
			}
		}
	}
}

func (a *app) stallTimeout() time.Duration {
	if a.t.stallTimeout > 0 {
		return a.t.stallTimeout
	}
	a.mu.Lock()
	interval := time.Duration(a.cfg.StatsInterval) * time.Second
	a.mu.Unlock()
	return max(3*interval, minStall)
}

func (a *app) statsState() string {
	switch a.sup.State() {
	case supervise.Running:
		return proto.StatsRunning
	case supervise.Failed:
		return proto.StatsFailed
	case supervise.Stopped:
		if a.finalState != "" {
			return a.finalState
		}
		return proto.StatsRunning
	default:
		return proto.StatsRestarting
	}
}

// flush closes the current window and queues it, unless there is nothing to
// say and the heartbeat is not due.
func (a *app) flush(force bool) {
	now := time.Now()
	a.mu.Lock()
	recv := a.recv
	a.mu.Unlock()
	a.agg.AddRejected(recv.TakeRejectedCount())
	w := a.agg.Take()
	state := a.statsState()
	// A window holding only dropped_events does not get a batch of its own,
	// and no heartbeat is queued behind undelivered batches: either would
	// evict an older batch with real data while the platform is unreachable.
	pools := a.pools.Report()
	hasData := len(pools.Pools) > 0 || len(pools.Scaling) > 0 || len(w.Jobs) > 0 || len(w.Snapshots) > 0 || state != a.lastState
	// Half a tick of slack: without it, ticker jitter can push the heartbeat
	// to the next tick (75 s instead of 60 s in production).
	heartbeatDue := now.Sub(a.lastBatch) >= a.t.heartbeatInterval-a.t.flushInterval/2 && a.shipper.Pending() == 0
	if !force && !hasData && !heartbeatDue {
		// carried into the next batch
		a.agg.AddDropped(w.Dropped)
		a.agg.AddRejected(w.Rejected)
		return
	}
	a.mu.Lock()
	runtime := a.cfg.Runtime
	a.mu.Unlock()
	items := ship.Build(w, ship.Meta{
		ManagerVersion: version, Runtime: runtime, StatsChild: state,
		LastError: a.shipper.LastError(), From: a.windowFrom, To: now, Pools: pools,
	})
	a.windowFrom, a.lastBatch, a.lastState = now, now, state
	a.shipper.Enqueue(items...)
	if now.Sub(a.lastSummary) >= summaryEvery {
		a.lastSummary = now
		a.logSummary()
	}
}

// logSummary logs counts of rejected datagrams and skipped stdout lines.
// Contents are never logged.
func (a *app) logSummary() {
	a.mu.Lock()
	recv := a.recv
	a.mu.Unlock()
	if rej := recv.TakeRejected(); len(rej) > 0 {
		a.log.Warn("rejected job events", countAttrs(rej)...)
	}
	a.skipMu.Lock()
	sk := a.skipped
	a.skipped = map[string]int64{}
	a.skipMu.Unlock()
	if len(sk) > 0 {
		a.log.Info("skipped stats child stdout lines", countAttrs(sk)...)
	}
}

func countAttrs(m map[string]int64) []any {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := []any{}
	for _, k := range keys {
		out = append(out, k, m[k])
	}
	return out
}

func (a *app) handleEvent(ev aggregate.Event) {
	a.agg.AddJob(ev)
	a.pools.Finished(ev.Connection, ev.Queue, time.Duration(ev.DurationMs)*time.Millisecond)
}

// appEnv is the manager's environment plus the socket the app reports to.
func appEnv(cfg *config.Config) []string {
	env := slices.DeleteFunc(os.Environ(), func(kv string) bool { return strings.HasPrefix(kv, proto.SocketEnv+"=") })
	return append(env, proto.SocketEnv+"="+cfg.Socket)
}

func (a *app) poolTarget(cfg *config.Config) pool.Target {
	valid, invalid := pool.Parse(cfg.Pools, cfg.Runtime)
	return pool.Target{
		Runtime: cfg.Runtime, Console: cfg.Console, Dir: cfg.ProjectDir, Env: appEnv(cfg),
		Freeze:    filepath.Join(filepath.Dir(cfg.Socket), freezeFile),
		ReserveMB: cfg.MemoryReserveMB, FollowRelease: cfg.FollowRelease, Pools: valid, Invalid: invalid,
	}
}

func (a *app) observe(rows []aggregate.SnapshotRow) {
	var out []pool.Sample
	for _, r := range rows {
		if !r.Unsupported {
			out = append(out, pool.Sample{Connection: r.Connection, Queue: r.Queue, Pending: r.Pending, Reserved: r.Reserved, OldestAgeMs: r.OldestPendingAgeMs})
		}
	}
	a.pools.Observe(out)
}

func (a *app) childSpec(cfg *config.Config) supervise.Spec {
	args := slices.Concat(cfg.Console[1:], []string{proto.StatsCommand, proto.IntervalFlag + strconv.Itoa(cfg.StatsInterval)})
	watch := slices.Clone(cfg.Watch)
	valid, _ := pool.Parse(cfg.Pools, cfg.Runtime)
	for _, w := range pool.Watch(valid) {
		if !slices.Contains(watch, w) {
			watch = append(watch, w)
		}
	}
	if len(watch) > 0 {
		args = append(args, proto.QueuesFlag+strings.Join(watch, ","))
	}
	return supervise.Spec{
		Path: cfg.Console[0], Args: args, Dir: cfg.ProjectDir, Env: appEnv(cfg),
		Stdout: func(r io.Reader) {
			stats.Read(r, stats.Handler{
				Line: func() { a.lastLine.Store(time.Now().UnixNano()) },
				Snapshot: func(s stats.Snapshot) {
					a.agg.AddSnapshot(s.LayerVersion, s.FrameworkVersion, s.Rows)
					a.observe(s.Rows)
				},
				Skip: func(reason string) {
					a.skipMu.Lock()
					a.skipped[reason]++
					a.skipMu.Unlock()
				},
			})
		},
		Stderr: a.forwardStderr,
	}
}

// forwardStderr copies the child's diagnostics into the manager's own log,
// line by line, truncated and rate limited. They never go into a batch.
func (a *app) forwardStderr(r io.Reader) {
	br := bufio.NewReaderSize(r, 4096)
	var line []byte
	window := time.Now()
	sent, suppressed := 0, 0
	for {
		chunk, err := br.ReadSlice('\n')
		if len(line) < stderrLineMax {
			line = append(line, chunk[:min(len(chunk), stderrLineMax-len(line))]...)
		}
		if err == bufio.ErrBufferFull {
			continue
		}
		if text := strings.TrimRight(string(line), "\r\n"); text != "" {
			if time.Since(window) >= time.Minute {
				if suppressed > 0 {
					a.log.Warn("stats child stderr lines suppressed", "lines", suppressed)
				}
				window, sent, suppressed = time.Now(), 0, 0
			}
			if sent < stderrLinesPerMin {
				a.log.Info("stats child stderr", "line", text)
				sent++
			} else {
				suppressed++
			}
		}
		line = line[:0]
		if err != nil {
			return
		}
	}
}

// reload re-reads the config (SIGHUP, after a deploy) and restarts the stats
// child. An invalid file keeps the previous config.
func (a *app) reload() {
	a.mu.Lock()
	old := a.cfg
	a.mu.Unlock()
	next, err := config.Load(a.cfgPath)
	if err != nil {
		a.log.Error("config reload failed; keeping the previous config", "error", err)
		next = old
	}
	if next.Socket != old.Socket {
		r, err := receiver.Open(next.Socket)
		if err != nil {
			a.log.Error("new socket unusable; keeping the previous one", "error", err)
			c := *next
			c.Socket = old.Socket
			next = &c
		} else {
			go r.Run(a.handleEvent)
			a.mu.Lock()
			prev := a.recv
			a.recv = r
			a.mu.Unlock()
			prev.Close()
			a.agg.AddRejected(prev.TakeRejectedCount())
		}
	}
	a.mu.Lock()
	a.cfg = next
	a.mu.Unlock()
	a.shipper.SetTarget(next.Endpoint, next.Token)
	a.pools.Reload(a.poolTarget(next))
	a.sup.Restart(a.childSpec(next))
	a.log.Info("config reloaded; restarting stats child")
}

func hostOf(endpoint string) string {
	u, err := url.Parse(endpoint)
	if err != nil {
		return "?"
	}
	return u.Host
}
