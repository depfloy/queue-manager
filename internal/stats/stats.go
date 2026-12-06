// Package stats reads the stats child's stdout: JSON lines of queue
// snapshots (wire protocol section 1). Anything else on stdout (framework log
// lines, garbage) is skipped and only counted.
package stats

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"

	"github.com/depfloy/queue-manager/internal/aggregate"
	"github.com/depfloy/queue-manager/internal/proto"
	"github.com/depfloy/queue-manager/internal/receiver"
)

// MaxLine is the longest stdout line considered; longer lines are skipped
// without being held in memory.
const MaxLine = 256 * 1024

// Skip reasons.
const (
	SkipNotSnapshot = "not_snapshot" // log lines, other JSON, garbage
	SkipVersion     = "unknown_version"
	SkipInvalid     = "invalid_snapshot"
	SkipOverlong    = "overlong"
)

// Snapshot is one decoded snapshot line with its forwardable rows.
type Snapshot struct {
	LayerVersion     *string
	FrameworkVersion *string
	Rows             []aggregate.SnapshotRow
}

// Handler receives what Read finds.
type Handler struct {
	Line     func()              // any complete line (liveness)
	Snapshot func(Snapshot)      // valid snapshot
	Skip     func(reason string) // skipped line
}

// Read consumes r until EOF or error.
func Read(r io.Reader, h Handler) {
	br := bufio.NewReaderSize(r, 64*1024)
	var line []byte
	overlong := false
	for {
		chunk, err := br.ReadSlice('\n')
		if !overlong {
			if len(line)+len(chunk) > MaxLine {
				overlong = true
				line = nil
			} else {
				line = append(line, chunk...)
			}
		}
		if err == bufio.ErrBufferFull {
			continue
		}
		complete := err == nil
		if complete || (err != nil && (len(line) > 0 || overlong)) {
			h.Line()
			if overlong {
				h.Skip(SkipOverlong)
			} else {
				handleLine(line, h)
			}
		}
		if cap(line) > 64*1024 {
			line = nil
		} else {
			line = line[:0]
		}
		overlong = false
		if err != nil {
			return
		}
	}
}

type snapshotLine struct {
	V                *int       `json:"v"`
	Type             string     `json:"type"`
	TS               *int64     `json:"ts"`
	LayerVersion     *string    `json:"layer_version"`
	FrameworkVersion *string    `json:"framework_version"`
	Queues           []queueRow `json:"queues"`
}

type queueRow struct {
	Connection         string `json:"connection"`
	Driver             string `json:"driver"`
	Queue              string `json:"queue"`
	Pending            *int64 `json:"pending"`
	Delayed            *int64 `json:"delayed"`
	Reserved           *int64 `json:"reserved"`
	OldestPendingAgeMs *int64 `json:"oldest_pending_age_ms"`
	Approximate        *bool  `json:"approximate"`
	Supported          *bool  `json:"supported"`
	Reason             string `json:"reason"`
}

func handleLine(line []byte, h Handler) {
	line = bytes.TrimSpace(line)
	if len(line) == 0 || line[0] != '{' {
		h.Skip(SkipNotSnapshot)
		return
	}
	// Cheap type check first: a framework log line that happens to be JSON is
	// not a snapshot and must not count as an invalid one.
	var head struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(line, &head) != nil || head.Type != proto.TypeSnapshot {
		h.Skip(SkipNotSnapshot)
		return
	}
	var s snapshotLine
	if err := json.Unmarshal(line, &s); err != nil {
		h.Skip(SkipInvalid)
		return
	}
	if s.V == nil || *s.V != proto.Version {
		h.Skip(SkipVersion)
		return
	}
	if s.TS == nil || *s.TS <= 0 {
		h.Skip(SkipInvalid)
		return
	}
	out := Snapshot{LayerVersion: trunc(s.LayerVersion), FrameworkVersion: trunc(s.FrameworkVersion)}
	for _, q := range s.Queues {
		if q.Connection == "" || q.Queue == "" {
			continue
		}
		driver := q.Driver
		if driver == "" {
			driver = "unknown"
		}
		base := aggregate.SnapshotRow{
			TS:         *s.TS,
			Connection: receiver.TruncateTo(q.Connection, proto.MaxConnection),
			Driver:     receiver.TruncateTo(driver, proto.MaxDriver),
			Queue:      receiver.Truncate(q.Queue),
		}
		// supported:false rows carry no counts; they are forwarded as status
		// rows (revision 3 item 12), rate limited by the aggregator.
		if q.Supported != nil && !*q.Supported {
			reason := receiver.Truncate(q.Reason)
			if reason == "" {
				reason = "not supported"
			}
			base.Unsupported, base.Reason = true, reason
			out.Rows = append(out.Rows, base)
			continue
		}
		if !nonNeg(q.Pending) || !nonNeg(q.Delayed) || !nonNeg(q.Reserved) {
			continue
		}
		row := base
		row.Pending, row.Delayed, row.Reserved = *q.Pending, *q.Delayed, *q.Reserved
		row.Approximate = q.Approximate
		if nonNeg(q.OldestPendingAgeMs) {
			row.OldestPendingAgeMs = q.OldestPendingAgeMs
		}
		out.Rows = append(out.Rows, row)
	}
	h.Snapshot(out)
}

func nonNeg(v *int64) bool { return v != nil && *v >= 0 }

func trunc(s *string) *string {
	if s == nil {
		return nil
	}
	t := receiver.TruncateTo(*s, proto.MaxVersion)
	return &t
}
