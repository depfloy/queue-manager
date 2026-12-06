// Package receiver owns the unix datagram socket the app's workers send job
// events to (wire protocol section 2, receiver side).
package receiver

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"slices"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/depfloy/depfloy-queue/internal/aggregate"
	"github.com/depfloy/depfloy-queue/internal/proto"
)

const (
	readBuffer  = 1 << 20 // kernel receive buffer we ask for
	drainWindow = 100 * time.Millisecond
)

// Reject reasons, counted and logged as totals only (never contents).
const (
	RejectOversize = "oversize"
	RejectJSON     = "invalid_json"
	RejectVersion  = "unknown_version"
	RejectType     = "wrong_type"
	RejectField    = "invalid_field"
)

// Receiver reads job events from the socket.
type Receiver struct {
	path string
	conn *net.UnixConn
	done chan struct{}

	mu       sync.Mutex
	rejected map[string]int64 // per reason, for the log summary
	unsent   int64            // all reasons, not yet reported as status.rejected_events
}

// Open prepares path and binds the socket with mode 0660. A leftover socket
// nobody listens on is removed; a live one or a non-socket file is an error.
func Open(path string) (*Receiver, error) {
	fi, err := os.Lstat(path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return nil, fmt.Errorf("socket %s: %w", path, err)
	case fi.Mode()&fs.ModeSocket == 0:
		return nil, fmt.Errorf("socket %s: path exists and is not a socket; refusing to remove it", path)
	default:
		probe, err := net.DialUnix("unixgram", nil, &net.UnixAddr{Name: path, Net: "unixgram"})
		if err == nil {
			probe.Close()
			return nil, fmt.Errorf("socket %s is in use by another process (is another manager running?)", path)
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("remove stale socket %s: %w", path, err)
		}
	}
	conn, err := net.ListenUnixgram("unixgram", &net.UnixAddr{Name: path, Net: "unixgram"})
	if err != nil {
		return nil, fmt.Errorf("bind socket %s: %w", path, err)
	}
	if err := os.Chmod(path, proto.SocketMode); err != nil {
		conn.Close()
		os.Remove(path)
		return nil, fmt.Errorf("chmod socket %s: %w", path, err)
	}
	conn.SetReadBuffer(readBuffer)
	return &Receiver{path: path, conn: conn, done: make(chan struct{}), rejected: map[string]int64{}}, nil
}

// Path of the socket.
func (r *Receiver) Path() string { return r.path }

// Run reads datagrams until Close. Each valid event goes to handle.
func (r *Receiver) Run(handle func(aggregate.Event)) {
	defer close(r.done)
	// One byte more than the limit: a read that fills it is oversized
	// (the kernel truncates the rest of the datagram).
	buf := make([]byte, proto.MaxDatagram+1)
	for {
		n, _, err := r.conn.ReadFromUnix(buf)
		if err != nil {
			var ne net.Error
			if errors.Is(err, net.ErrClosed) || (errors.As(err, &ne) && ne.Timeout()) {
				return
			}
			time.Sleep(10 * time.Millisecond) // never spin on a persistent error
			continue
		}
		if n > proto.MaxDatagram {
			r.reject(RejectOversize)
			continue
		}
		ev, reason := Decode(buf[:n])
		if reason != "" {
			r.reject(reason)
			continue
		}
		handle(ev)
	}
}

func (r *Receiver) reject(reason string) {
	r.mu.Lock()
	r.rejected[reason]++
	r.unsent++
	r.mu.Unlock()
}

// TakeRejectedCount returns and resets the number of datagrams rejected since
// the last call (reported as status.rejected_events, revision 3 item 17).
func (r *Receiver) TakeRejectedCount() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := r.unsent
	r.unsent = 0
	return n
}

// TakeRejected returns and resets the reject counters.
func (r *Receiver) TakeRejected() map[string]int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.rejected
	r.rejected = map[string]int64{}
	return out
}

// Close reads what is already queued for a short moment, then closes and
// removes the socket. Blocks until Run returned.
func (r *Receiver) Close() {
	r.conn.SetReadDeadline(time.Now().Add(drainWindow))
	select {
	case <-r.done:
	case <-time.After(2 * drainWindow):
	}
	r.conn.Close()
	<-r.done
	os.Remove(r.path)
}

// CloseNow closes without draining (used when Run was never started).
func (r *Receiver) CloseNow() {
	r.conn.Close()
	os.Remove(r.path)
}

type jobMsg struct {
	V               *int    `json:"v"`
	Type            string  `json:"type"`
	Connection      string  `json:"connection"`
	Queue           string  `json:"queue"`
	Job             string  `json:"job"`
	Outcome         string  `json:"outcome"`
	DurationMs      *int64  `json:"duration_ms"`
	WaitMs          *int64  `json:"wait_ms"`
	MemoryPeakBytes *int64  `json:"memory_peak_bytes"`
	Exception       *string `json:"exception"`
}

var outcomes = []string{proto.OutcomeSucceeded, proto.OutcomeFailed, proto.OutcomeReleased, proto.OutcomeDiscarded}

// Decode validates one datagram. reason is empty for a valid event.
func Decode(b []byte) (aggregate.Event, string) {
	var m jobMsg
	if err := json.Unmarshal(b, &m); err != nil {
		return aggregate.Event{}, RejectJSON
	}
	if m.V == nil || *m.V != proto.Version {
		return aggregate.Event{}, RejectVersion
	}
	if m.Type != proto.TypeJob {
		return aggregate.Event{}, RejectType
	}
	ev := aggregate.Event{
		Connection: TruncateTo(m.Connection, proto.MaxConnection),
		Queue:      Truncate(m.Queue),
		Job:        Truncate(m.Job),
		Outcome:    m.Outcome,
	}
	if ev.Connection == "" || ev.Queue == "" || ev.Job == "" || !slices.Contains(outcomes, m.Outcome) ||
		m.DurationMs == nil || *m.DurationMs < 0 {
		return aggregate.Event{}, RejectField
	}
	ev.DurationMs = *m.DurationMs
	if m.WaitMs != nil && *m.WaitMs >= 0 {
		ev.WaitMs = m.WaitMs
	}
	if m.MemoryPeakBytes != nil && *m.MemoryPeakBytes >= 0 {
		ev.MemoryPeakBytes = m.MemoryPeakBytes
	}
	// The exception class is not aggregated in phase 1; it is never forwarded.
	return ev, ""
}

// Truncate cuts s to proto.MaxName characters (job, queue, exception, reason).
func Truncate(s string) string { return TruncateTo(s, proto.MaxName) }

// TruncateTo cuts s to n characters without splitting a rune and replaces
// invalid UTF-8.
func TruncateTo(s string, n int) string {
	if !utf8.ValidString(s) {
		s = string([]rune(s)) // replaces invalid bytes with U+FFFD
	}
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	return string([]rune(s)[:n])
}
