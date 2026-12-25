// Package supervise starts, watches, restarts and stops child processes.
// It knows nothing about queues so the later worker pool can reuse it.
//
// Rules it enforces:
//   - every child runs in its own process group; stop signals the group
//   - on Linux the child gets SIGKILL when the manager dies (Pdeathsig),
//     including on kill -9 of the manager
//   - stop is SIGTERM, wait up to a deadline, SIGKILL, then verify the group is gone
//   - no mutex is held while waiting on a process
package supervise

import (
	"errors"
	"io"
	"os"
	"os/exec"
	"runtime"
	"sync"
	"syscall"
	"time"
)

// Spec describes one child.
type Spec struct {
	Path string   // program; looked up in PATH if it has no slash, relative to Dir otherwise
	Args []string // arguments after the program name
	Dir  string
	Env  []string
	// Stdout and Stderr, when set, consume the child's output in their own
	// goroutine. They must return when the reader returns an error (EOF).
	// When nil the stream goes to /dev/null.
	Stdout func(io.Reader)
	Stderr func(io.Reader)
}

const (
	killWait    = 2 * time.Second        // wait for exit after SIGKILL
	groupWait   = time.Second            // wait for the group to empty
	readerGrace = 500 * time.Millisecond // let readers drain after exit
	pollEvery   = 20 * time.Millisecond
)

// Process is one started child.
type Process struct {
	pid     int
	done    chan struct{}
	state   *os.ProcessState
	readEnd []*os.File
	readers sync.WaitGroup
	cleanup sync.Once
}

// Start starts the child. Start and Wait run on one goroutine locked to its
// OS thread: Linux delivers Pdeathsig when the *thread* that forked the child
// exits, so the thread must live as long as the child does.
func Start(spec Spec) (*Process, error) {
	cmd := exec.Command(spec.Path, spec.Args...)
	if cmd.Err != nil {
		return nil, cmd.Err
	}
	cmd.Dir = spec.Dir
	cmd.Env = spec.Env
	cmd.SysProcAttr = sysProcAttr()

	p := &Process{done: make(chan struct{})}
	var writeEnd []*os.File
	attach := func(consume func(io.Reader)) (*os.File, error) {
		if consume == nil {
			return nil, nil
		}
		r, w, err := os.Pipe()
		if err != nil {
			return nil, err
		}
		p.readEnd = append(p.readEnd, r)
		writeEnd = append(writeEnd, w)
		return w, nil
	}
	closeAll := func(files []*os.File) {
		for _, f := range files {
			f.Close()
		}
	}
	if w, err := attach(spec.Stdout); err != nil {
		closeAll(p.readEnd)
		closeAll(writeEnd)
		return nil, err
	} else if w != nil {
		cmd.Stdout = w
	}
	if w, err := attach(spec.Stderr); err != nil {
		closeAll(p.readEnd)
		closeAll(writeEnd)
		return nil, err
	} else if w != nil {
		cmd.Stderr = w
	}

	started := make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		// Never unlocked: when this goroutine returns, the runtime ends the
		// thread, which is fine because the child has exited by then.
		if err := cmd.Start(); err != nil {
			started <- err
			return
		}
		started <- nil
		cmd.Wait()
		p.state = cmd.ProcessState
		close(p.done)
	}()
	err := <-started
	closeAll(writeEnd) // the child holds its own copies
	if err != nil {
		closeAll(p.readEnd)
		return nil, err
	}
	p.pid = cmd.Process.Pid

	consumers := []func(io.Reader){}
	if spec.Stdout != nil {
		consumers = append(consumers, spec.Stdout)
	}
	if spec.Stderr != nil {
		consumers = append(consumers, spec.Stderr)
	}
	for i, consume := range consumers {
		p.readers.Add(1)
		go func(r *os.File, consume func(io.Reader)) {
			defer p.readers.Done()
			consume(r)
		}(p.readEnd[i], consume)
	}
	return p, nil
}

// Pid of the child (also its process group id).
func (p *Process) Pid() int { return p.pid }

// Done is closed when the child has exited and been reaped.
func (p *Process) Done() <-chan struct{} { return p.done }

// ExitDescription describes how the child ended; valid after Done.
func (p *Process) ExitDescription() string {
	if p.state == nil {
		return "unknown"
	}
	return p.state.String()
}

// ExitCode is the child's exit code, -1 when a signal ended it; valid after Done.
func (p *Process) ExitCode() int {
	if p.state == nil {
		return -1
	}
	return p.state.ExitCode()
}

// Kill sends SIGKILL to the group.
func (p *Process) Kill() { signalGroup(p.pid, syscall.SIGKILL) }

// StopLeader is Stop for a queue worker: SIGTERM goes to the worker alone, so
// a program its current job runs is left to finish with the job. It reports
// whether the worker outlived grace and its group was killed. Call Release
// afterwards.
func (p *Process) StopLeader(grace time.Duration) (killed bool) {
	select {
	case <-p.done:
		return false
	default:
	}
	syscall.Kill(p.pid, syscall.SIGTERM)
	select {
	case <-p.done:
		return false
	case <-time.After(grace):
	}
	p.Kill()
	<-p.done
	return true
}

// Release frees the pipes of an exited child without touching what is left in
// its group: a job may have started something meant to outlive the worker.
func (p *Process) Release() {
	<-p.done
	p.cleanup.Do(p.closeReaders)
}

// Stop sends SIGTERM to the group, waits up to grace, then SIGKILLs the
// group and verifies it is gone. Safe to call after the child already exited.
func (p *Process) Stop(grace time.Duration) error {
	signalGroup(p.pid, syscall.SIGTERM)
	select {
	case <-p.done:
	case <-time.After(grace):
	}
	return p.finish()
}

// Reap is called after the child exited on its own: it kills anything left
// in the child's process group and releases the pipes.
func (p *Process) Reap() error {
	<-p.done
	return p.finish()
}

var errSurvived = errors.New("process group still alive after SIGKILL")

func (p *Process) finish() error {
	var err error
	p.cleanup.Do(func() {
		if groupAlive(p.pid) {
			signalGroup(p.pid, syscall.SIGKILL)
		}
		select {
		case <-p.done:
		case <-time.After(killWait):
			err = errSurvived
		}
		deadline := time.Now().Add(groupWait)
		for groupAlive(p.pid) && time.Now().Before(deadline) {
			time.Sleep(pollEvery)
		}
		if groupAlive(p.pid) {
			err = errSurvived
		}
		p.closeReaders()
	})
	return err
}

func (p *Process) closeReaders() {
	// Readers normally see EOF now. A process outside the group could
	// still hold the pipe, so close our ends after a short grace.
	finished := make(chan struct{})
	go func() { p.readers.Wait(); close(finished) }()
	select {
	case <-finished:
	case <-time.After(readerGrace):
		for _, f := range p.readEnd {
			f.Close()
		}
		<-finished
	}
	for _, f := range p.readEnd {
		f.Close()
	}
}

func signalGroup(pgid int, sig syscall.Signal) {
	if pgid > 0 {
		syscall.Kill(-pgid, sig)
	}
}

func groupAlive(pgid int) bool {
	if pgid <= 0 {
		return false
	}
	err := syscall.Kill(-pgid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}
