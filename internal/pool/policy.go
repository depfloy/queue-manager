// Package pool runs the project's queue workers: it starts, scales, rolls and
// stops `queue:work` processes per pool, and decides how many an automatic
// pool needs. One goroutine owns all state; nothing blocks it.
package pool

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	ModeManual = "manual"
	ModeAuto   = "auto"

	maxStopWait  = 7200 // two hours: a 90 minute job and its margin
	maxProcesses = 100
	maxQueues    = 20
)

var (
	idPattern   = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
	namePattern = regexp.MustCompile(`^[^:,\s-][^:,\s]*$`)
)

// Policy is one entry of the config's `pools`.
type Policy struct {
	ID         string   `json:"id"`
	Name       string   `json:"name"`
	Connection string   `json:"connection"`
	Queues     []string `json:"queues"`
	Mode       string   `json:"mode"`
	Processes  int      `json:"processes"`
	Min        int      `json:"min"`
	Max        int      `json:"max"`
	TargetWait int      `json:"target_wait_seconds"`
	Priority   int      `json:"priority"`
	Paused     bool     `json:"paused"`
	Sleep      int      `json:"sleep"`
	MaxJobs    int      `json:"max_jobs"`
	MaxTime    int      `json:"max_time"`
	StopWait   int      `json:"stop_wait_seconds"`
	// PHP only.
	Tries   int `json:"tries"`
	Timeout int `json:"timeout"`
	Memory  int `json:"memory"`
	// Rust and Go only.
	Concurrency int `json:"concurrency"`
	// Share is this server's part of the queues when others run the pool too;
	// nil = all of it.
	Share *float64 `json:"share"`
}

// Invalid is a pool entry that cannot be used, and why.
type Invalid struct{ ID, Reason string }

// Parse validates each entry on its own: a bad one never takes the others down.
// Entries without a usable id cannot be reported and are only counted in the
// returned slice with an empty ID.
func Parse(raw []json.RawMessage, runtime string) ([]Policy, []Invalid) {
	var ok []Policy
	var bad []Invalid
	seen := map[string]bool{}
	for _, r := range raw {
		var p Policy
		if err := json.Unmarshal(r, &p); err != nil {
			var id struct {
				ID string `json:"id"`
			}
			_ = json.Unmarshal(r, &id)
			if !idPattern.MatchString(id.ID) {
				id.ID = ""
			}
			bad = append(bad, Invalid{id.ID, "not a pool definition"})
			continue
		}
		if err := p.validate(runtime); err != nil {
			id := p.ID
			if !idPattern.MatchString(id) {
				id = ""
			}
			bad = append(bad, Invalid{id, err.Error()})
			continue
		}
		if seen[p.ID] {
			bad = append(bad, Invalid{"", "duplicate id"})
			continue
		}
		seen[p.ID] = true
		ok = append(ok, p)
	}
	return ok, bad
}

func (p *Policy) validate(runtime string) error {
	if !idPattern.MatchString(p.ID) {
		return errors.New("id is not usable")
	}
	if !namePattern.MatchString(p.Connection) {
		return errors.New("connection is not usable")
	}
	if len(p.Queues) == 0 || len(p.Queues) > maxQueues {
		return fmt.Errorf("queues must hold 1..%d names", maxQueues)
	}
	for _, q := range p.Queues {
		if !namePattern.MatchString(q) {
			return errors.New("a queue name is not usable")
		}
	}
	between := func(name string, v, lo, hi int) error {
		if v < lo || v > hi {
			return fmt.Errorf("%s must be %d..%d", name, lo, hi)
		}
		return nil
	}
	errs := []error{
		between("sleep", p.Sleep, 0, 3600), between("max_jobs", p.MaxJobs, 0, 1_000_000_000),
		between("max_time", p.MaxTime, 0, 31_536_000), between("stop_wait_seconds", p.StopWait, 1, maxStopWait),
	}
	switch p.Mode {
	case ModeManual:
		errs = append(errs, between("processes", p.Processes, 1, maxProcesses))
	case ModeAuto:
		errs = append(errs, between("min", p.Min, 1, maxProcesses), between("max", p.Max, p.Min, maxProcesses),
			between("target_wait_seconds", p.TargetWait, 1, 86400))
	default:
		return errors.New("mode must be manual or auto")
	}
	if p.Share != nil && !(*p.Share >= 0 && *p.Share <= 1) {
		return errors.New("share must be 0..1")
	}
	if runtime == "php" {
		p.Concurrency = 1
		errs = append(errs, between("tries", p.Tries, 0, 65535), between("timeout", p.Timeout, 0, 86400), between("memory", p.Memory, 0, 1_048_576))
	} else {
		if p.Concurrency == 0 {
			p.Concurrency = 1
		}
		errs = append(errs, between("concurrency", p.Concurrency, 1, 1000))
	}
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// floor and ceil bound the target; a manual pool has one value.
func (p Policy) floor() int {
	if p.Mode == ModeAuto {
		return p.Min
	}
	return p.Processes
}

func (p Policy) ceil() int {
	if p.Mode == ModeAuto {
		return p.Max
	}
	return p.Processes
}

func (p Policy) share() float64 {
	if p.Share == nil {
		return 1
	}
	return *p.Share
}

func (p Policy) stopWait() time.Duration { return time.Duration(p.StopWait) * time.Second }

// Args are the console arguments of one worker. The flags of each runtime were
// read from laravel/framework 12, laravel-rust-queue 0.2.0 and go.laravel.com
// v0.2.0: tries, timeout and memory exist only in PHP, concurrency only in
// Rust and Go.
func (p Policy) Args(runtime string) []string {
	flag := func(name string, v int) string { return "--" + name + "=" + strconv.Itoa(v) }
	args := []string{"queue:work", p.Connection, "--queue=" + strings.Join(p.Queues, ","), flag("sleep", p.Sleep)}
	if p.MaxJobs > 0 {
		args = append(args, flag("max-jobs", p.MaxJobs))
	}
	if p.MaxTime > 0 {
		args = append(args, flag("max-time", p.MaxTime))
	}
	if runtime == "php" {
		args = append(args, flag("tries", p.Tries), flag("timeout", p.Timeout))
		if p.Memory > 0 {
			args = append(args, flag("memory", p.Memory))
		}
	} else {
		args = append(args, flag("concurrency", p.Concurrency))
	}
	return args
}

// Watch lists the pools' queues as `connection:queue`, for the stats command.
func Watch(pools []Policy) []string {
	var out []string
	for _, p := range pools {
		for _, q := range p.Queues {
			if e := p.Connection + ":" + q; !slices.Contains(out, e) {
				out = append(out, e)
			}
		}
	}
	return out
}
