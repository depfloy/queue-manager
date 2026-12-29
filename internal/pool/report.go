package pool

import (
	"bytes"
	"io"
	"strings"
	"sync"
	"time"
)

// WorkerReport, PoolReport and Scaling are the batch's `pools` and `scaling`.
type WorkerReport struct {
	PID       int    `json:"pid"`
	StartedAt int64  `json:"started_at"`
	RSS       int64  `json:"rss_bytes"`
	State     string `json:"state"`
}

type PoolReport struct {
	ID          string         `json:"id"`
	State       string         `json:"state"`
	Mode        string         `json:"mode"`
	Running     int            `json:"running"`
	Draining    int            `json:"draining"`
	Target      int            `json:"target"`
	Wanted      int            `json:"wanted"`
	LimitedBy   *string        `json:"limited_by"`
	Frozen      bool           `json:"frozen"`
	RSS         int64          `json:"rss_bytes"`
	WorkerRSS   int64          `json:"worker_rss_bytes"`
	Started     int64          `json:"started"`
	Crashes     int64          `json:"crashes"`
	Killed      int64          `json:"killed"`
	LastExit    *string        `json:"last_exit"`
	Reason      *string        `json:"reason"`
	Workers     []WorkerReport `json:"workers"`
	concurrency int
}

type Scaling struct {
	TS        int64  `json:"ts"`
	Pool      string `json:"pool"`
	From      int    `json:"from"`
	To        int    `json:"to"`
	Wanted    int    `json:"wanted"`
	Reason    string `json:"reason"`
	LimitedBy string `json:"limited_by,omitempty"`
	Pending   int64  `json:"pending"`
	WaitMs    *int64 `json:"wait_ms"`
}

// Report is what one batch carries. Counters and decisions since the last one.
type Report struct {
	Pools       []PoolReport
	Scaling     []Scaling
	Processes   int
	Release     string // the release the workers run in
	Held        bool   // it is not the live one: no jobs are taken
	Concurrency int    // jobs one process runs at once, averaged over the pools
}

func (r *Runner) record(s Scaling) {
	s.TS = time.Now().Unix()
	if len(r.scaling) >= maxScaling {
		r.scaling = r.scaling[1:]
	}
	r.scaling = append(r.scaling, s)
	r.opts.Log.Info("pool scaled", "pool", s.Pool, "from", s.From, "to", s.To, "wanted", s.Wanted, "reason", s.Reason, "limited_by", s.LimitedBy)
}

// Report hands over the current state and resets the counters.
func (r *Runner) Report() Report {
	out := make(chan Report, 1)
	r.do(func() { out <- r.report() })
	select {
	case rep := <-out:
		return rep
	case <-r.done:
		return Report{}
	}
}

func (r *Runner) report() Report {
	rep := Report{Scaling: r.scaling, Release: r.name, Held: r.held}
	r.scaling = nil
	slots := 0
	for id, p := range r.pools {
		x := PoolReport{
			ID: id, State: "running", Mode: p.pol.Mode, Running: len(p.active), Draining: len(p.draining),
			Target: r.wants(p), Wanted: p.wanted, Frozen: r.frozen && p.pol.Mode == ModeAuto, WorkerRSS: p.peakRSS,
			Started: p.started, Crashes: p.crashes, Killed: p.killed, Workers: []WorkerReport{},
		}
		p.started, p.crashes, p.killed = 0, 0, 0
		if p.limited != "" {
			x.LimitedBy = str(p.limited)
		}
		if p.lastExit != "" {
			x.LastExit = str(p.lastExit)
		}
		switch {
		case p.bad != "":
			x.State, x.Reason = "invalid", str(p.bad)
		case p.pol.Paused || r.waiting():
			x.State = "paused"
		case p.failures >= r.opts.FailAfter:
			x.State = "crashing"
		}
		if x.Mode == "" {
			x.Mode = ModeManual
		}
		add := func(ws []*worker, state string) {
			for _, w := range ws {
				w.rss = rss(w.pid)
				x.RSS += w.rss
				if len(x.Workers) < maxProcesses {
					x.Workers = append(x.Workers, WorkerReport{w.pid, w.started.Unix(), w.rss, state})
				}
			}
		}
		add(p.active, "running")
		add(p.draining, "draining")
		rep.Processes += len(p.active) + len(p.draining)
		slots += (len(p.active) + len(p.draining)) * max(p.pol.Concurrency, 1)
		rep.Pools = append(rep.Pools, x)
	}
	if rep.Processes > 0 {
		rep.Concurrency = (slots + rep.Processes/2) / rep.Processes
	}
	return rep
}

func str(s string) *string { return &s }

// lastLines drains a worker's output and keeps the end of it, for the
// manager's own log when the worker crashes. It never goes into a batch.
type lastLines struct {
	mu    sync.Mutex
	lines []string
}

func (l *lastLines) read(r io.Reader) {
	buf := make([]byte, 4096)
	var line []byte
	push := func() {
		if s := strings.TrimSpace(string(line)); s != "" {
			l.mu.Lock()
			if l.lines = append(l.lines, s); len(l.lines) > maxOutputLines {
				l.lines = l.lines[1:]
			}
			l.mu.Unlock()
		}
		line = line[:0]
	}
	for {
		n, err := r.Read(buf)
		for rest := buf[:n]; len(rest) > 0; {
			chunk, after, found := bytes.Cut(rest, []byte{'\n'})
			line = append(line, chunk[:min(len(chunk), maxOutputLine-len(line))]...)
			if found {
				push()
			}
			rest = after
		}
		if err != nil {
			push()
			return
		}
	}
}

func (l *lastLines) text() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.lines, " | ")
}
