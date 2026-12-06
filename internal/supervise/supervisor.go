package supervise

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// State of a supervised child.
type State string

const (
	Running    State = "running"
	Restarting State = "restarting" // waiting in backoff after a failure
	Failed     State = "failed"     // FailAfter consecutive failures; still retried at the cap
	Stopped    State = "stopped"
)

// Options tune a Supervisor.
type Options struct {
	StopTimeout  time.Duration // SIGTERM grace before SIGKILL
	BackoffMin   time.Duration
	BackoffMax   time.Duration
	HealthyAfter time.Duration // a run this long resets the backoff
	FailAfter    int           // consecutive failures before State becomes Failed
	Name         string
	Log          *slog.Logger
	OnStart      func(pid int) // called after each successful start
}

// Supervisor keeps one child alive: start, watch, restart with capped
// exponential backoff, stop with a deadline.
type Supervisor struct {
	opts      Options
	restartCh chan struct{}
	kickCh    chan struct{}

	mu       sync.Mutex
	spec     Spec
	state    State
	failures int
}

// New returns a supervisor for spec; call Run to start it.
func New(spec Spec, opts Options) *Supervisor {
	return &Supervisor{
		opts:      opts,
		spec:      spec,
		state:     Restarting,
		restartCh: make(chan struct{}, 1),
		kickCh:    make(chan struct{}, 1),
	}
}

// State returns the current state.
func (s *Supervisor) State() State {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state
}

// Restart replaces the spec and restarts the child now, resetting backoff.
func (s *Supervisor) Restart(spec Spec) {
	s.mu.Lock()
	s.spec = spec
	s.mu.Unlock()
	select {
	case s.restartCh <- struct{}{}:
	default:
	}
}

// Kick stops the running child and counts it as a failure (used for a hung
// child). Ignored when no child is running.
func (s *Supervisor) Kick() {
	select {
	case s.kickCh <- struct{}{}:
	default:
	}
}

func (s *Supervisor) setState(st State) {
	s.mu.Lock()
	s.state = st
	s.mu.Unlock()
}

func (s *Supervisor) backoff(failures int) time.Duration {
	d := s.opts.BackoffMin
	for i := 1; i < failures && d < s.opts.BackoffMax; i++ {
		d *= 2
	}
	return min(d, s.opts.BackoffMax)
}

// Run supervises until ctx is cancelled, then stops the child (bounded by
// StopTimeout plus the SIGKILL wait) and returns.
func (s *Supervisor) Run(ctx context.Context) {
	log := s.opts.Log.With("child", s.opts.Name)
	for {
		select { // a kick aimed at a previous child does not apply to the next one
		case <-s.kickCh:
		default:
		}
		s.mu.Lock()
		spec := s.spec
		s.mu.Unlock()

		healthy, restartNow := false, false
		p, err := Start(spec)
		if err != nil {
			log.Error("child start failed", "error", err)
		} else {
			s.setState(Running)
			started := time.Now()
			log.Info("child started", "pid", p.Pid())
			if s.opts.OnStart != nil {
				s.opts.OnStart(p.Pid())
			}
			select {
			case <-ctx.Done():
				if err := p.Stop(s.opts.StopTimeout); err != nil {
					log.Error("child stop", "pid", p.Pid(), "error", err)
				}
				s.setState(Stopped)
				log.Info("child stopped", "pid", p.Pid(), "exit", p.ExitDescription())
				return
			case <-s.restartCh:
				if err := p.Stop(s.opts.StopTimeout); err != nil {
					log.Error("child stop", "pid", p.Pid(), "error", err)
				}
				log.Info("child stopped for restart", "pid", p.Pid(), "exit", p.ExitDescription())
				restartNow = true
			case <-s.kickCh:
				log.Warn("child killed by watchdog", "pid", p.Pid())
				if err := p.Stop(s.opts.StopTimeout); err != nil {
					log.Error("child stop", "pid", p.Pid(), "error", err)
				}
			case <-p.Done():
				if err := p.Reap(); err != nil {
					log.Error("child cleanup", "pid", p.Pid(), "error", err)
				}
				healthy = time.Since(started) >= s.opts.HealthyAfter
				log.Warn("child exited", "pid", p.Pid(), "exit", p.ExitDescription(), "uptime", time.Since(started).Round(time.Millisecond).String())
			}
		}
		if restartNow {
			s.mu.Lock()
			s.failures = 0
			s.mu.Unlock()
			continue
		}

		s.mu.Lock()
		if healthy {
			s.failures = 0
		}
		s.failures++
		n := s.failures
		if n >= s.opts.FailAfter {
			s.state = Failed
		} else {
			s.state = Restarting
		}
		s.mu.Unlock()
		delay := s.backoff(n)
		log.Info("child restart scheduled", "in", delay.String(), "consecutive_failures", n)

		select {
		case <-ctx.Done():
			s.setState(Stopped)
			return
		case <-s.restartCh:
			s.mu.Lock()
			s.failures = 0
			s.mu.Unlock()
		case <-time.After(delay):
		}
	}
}
