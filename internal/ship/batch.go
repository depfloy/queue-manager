// Package ship builds batches (wire protocol section 3) and posts them to
// the platform with retry, backoff and a bounded buffer.
package ship

import (
	"bytes"
	"compress/gzip"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"time"

	"github.com/depfloy/queue-manager/internal/aggregate"
	"github.com/depfloy/queue-manager/internal/pool"
	"github.com/depfloy/queue-manager/internal/proto"
)

// gzipFrom: bodies at least this large are sent gzip-compressed.
const gzipFrom = 1024

type windowRange struct {
	From int64 `json:"from"`
	To   int64 `json:"to"`
}

type workers struct {
	Processes   int `json:"processes"`
	Concurrency int `json:"concurrency"`
}

type status struct {
	StatsChild     string  `json:"stats_child"`
	DroppedEvents  int64   `json:"dropped_events"`
	RejectedEvents int64   `json:"rejected_events"`
	LastError      *string `json:"last_error"`
}

type batch struct {
	V                int                     `json:"v"`
	BatchID          string                  `json:"batch_id"`
	SentAt           int64                   `json:"sent_at"`
	ManagerVersion   string                  `json:"manager_version"`
	Runtime          string                  `json:"runtime"`
	LayerVersion     *string                 `json:"layer_version"`
	FrameworkVersion *string                 `json:"framework_version"`
	Release          string                  `json:"release,omitempty"`
	Held             bool                    `json:"held,omitempty"`
	Window           windowRange             `json:"window"`
	Snapshots        []aggregate.SnapshotRow `json:"snapshots"`
	Jobs             []aggregate.JobRow      `json:"jobs"`
	Workers          workers                 `json:"workers"`
	Status           status                  `json:"status"`
	Pools            []pool.PoolReport       `json:"pools,omitempty"`
	Scaling          []pool.Scaling          `json:"scaling,omitempty"`
}

// Meta is what a batch needs besides the window contents.
type Meta struct {
	ManagerVersion string
	Runtime        string
	StatsChild     string
	LastError      *string
	From, To       time.Time
	Pools          pool.Report
}

// Item is one serialized batch waiting to be sent. Body never changes, so a
// retry sends the same batch_id and the same bytes.
type Item struct {
	ID       string
	Body     []byte
	Gzip     bool
	Built    time.Time // a batch older than Options.MaxAge is never sent
	Events   int64     // job events it accounts for (counts + dropped_events)
	Rejected int64     // rejected_events it carries
}

// Build serializes a window into one or more items. A window whose body would
// exceed the platform's 256 KB limit is split by job rows; every part carries
// the same window, the first part carries snapshots, dropped_events and
// rejected_events.
func Build(w aggregate.Window, m Meta) []*Item {
	b := batch{
		V:                proto.Version,
		SentAt:           time.Now().Unix(),
		ManagerVersion:   m.ManagerVersion,
		Runtime:          m.Runtime,
		LayerVersion:     w.LayerVersion,
		FrameworkVersion: w.FrameworkVersion,
		Release:          m.Pools.Release,
		Held:             m.Pools.Held,
		Window:           windowRange{From: m.From.Unix(), To: m.To.Unix()},
		Snapshots:        w.Snapshots,
		Jobs:             w.Jobs,
		Status:           status{StatsChild: m.StatsChild, DroppedEvents: w.Dropped, RejectedEvents: w.Rejected, LastError: m.LastError},
		Workers:          workers{Processes: m.Pools.Processes, Concurrency: m.Pools.Concurrency},
		Pools:            m.Pools.Pools,
		Scaling:          m.Pools.Scaling,
	}
	if b.Snapshots == nil {
		b.Snapshots = []aggregate.SnapshotRow{}
	}
	if b.Jobs == nil {
		b.Jobs = []aggregate.JobRow{}
	}
	return split(b)
}

func split(b batch) []*Item {
	b.BatchID = NewULID(time.Now())
	raw, err := json.Marshal(b)
	if err != nil {
		return nil // all fields are plain values; cannot happen
	}
	if len(raw) > proto.MaxBody && len(b.Jobs) > 1 {
		half := len(b.Jobs) / 2
		first, second := b, b
		first.Jobs = b.Jobs[:half]
		second.Jobs = b.Jobs[half:]
		second.Snapshots = []aggregate.SnapshotRow{}
		second.Pools, second.Scaling = nil, nil
		second.Status.DroppedEvents = 0
		second.Status.RejectedEvents = 0
		return append(split(first), split(second)...)
	}
	events := b.Status.DroppedEvents
	for _, j := range b.Jobs {
		events += j.Events()
	}
	it := &Item{ID: b.BatchID, Body: raw, Built: time.Unix(b.SentAt, 0), Events: events, Rejected: b.Status.RejectedEvents}
	if len(raw) >= gzipFrom {
		var buf bytes.Buffer
		zw, _ := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
		zw.Write(raw)
		if zw.Close() == nil {
			it.Body = buf.Bytes()
			it.Gzip = true
		}
	}
	return []*Item{it}
}

const crockford = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

// NewULID returns a ULID: 48-bit millisecond time + 80 random bits, Crockford
// base32, 26 characters.
func NewULID(t time.Time) string {
	var b [16]byte
	ms := uint64(t.UnixMilli())
	binary.BigEndian.PutUint64(b[0:8], ms<<16)
	rand.Read(b[6:])
	hi := binary.BigEndian.Uint64(b[0:8])
	lo := binary.BigEndian.Uint64(b[8:16])
	var out [26]byte
	for i := 25; i >= 0; i-- {
		out[i] = crockford[lo&31]
		lo = lo>>5 | hi<<59
		hi >>= 5
	}
	return string(out[:])
}
