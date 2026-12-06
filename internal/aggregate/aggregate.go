// Package aggregate folds job events and queue snapshots into one window
// (wire protocol section 3). All methods are memory-only and short: callers
// may use them from any goroutine.
package aggregate

import (
	"cmp"
	"encoding/json"
	"slices"
	"sync"

	"github.com/depfloy/depfloy-queue/internal/proto"
)

// Event is one validated job event (section 2).
type Event struct {
	Connection, Queue, Job, Outcome string
	DurationMs                      int64
	WaitMs                          *int64
	MemoryPeakBytes                 *int64
}

// SnapshotRow is one forwarded queue size row (section 3 `snapshots[]`).
type SnapshotRow struct {
	TS                 int64  `json:"ts"`
	Connection         string `json:"connection"`
	Driver             string `json:"driver"`
	Queue              string `json:"queue"`
	Pending            int64  `json:"pending"`
	Delayed            int64  `json:"delayed"`
	Reserved           int64  `json:"reserved"`
	OldestPendingAgeMs *int64 `json:"oldest_pending_age_ms,omitempty"`
	Approximate        *bool  `json:"approximate,omitempty"`
	// Unsupported rows (the layer cannot count this queue) carry no counts,
	// only Reason: {"ts","connection","driver","queue","supported":false,"reason"}.
	Unsupported bool   `json:"-"`
	Reason      string `json:"-"`
}

// MarshalJSON writes a count row, or the count-less supported:false shape.
func (r SnapshotRow) MarshalJSON() ([]byte, error) {
	if r.Unsupported {
		return json.Marshal(struct {
			TS         int64  `json:"ts"`
			Connection string `json:"connection"`
			Driver     string `json:"driver"`
			Queue      string `json:"queue"`
			Supported  bool   `json:"supported"`
			Reason     string `json:"reason"`
		}{r.TS, r.Connection, r.Driver, r.Queue, false, r.Reason})
	}
	type plain SnapshotRow // no MarshalJSON: no recursion
	return json.Marshal(plain(r))
}

// JobRow is one `jobs[]` aggregate. Optional groups are nil when no event in
// the window carried them.
type JobRow struct {
	Connection         string   `json:"connection"`
	Queue              string   `json:"queue"`
	Job                string   `json:"job"`
	Succeeded          int64    `json:"succeeded"`
	Failed             int64    `json:"failed"`
	Released           int64    `json:"released"`
	Discarded          int64    `json:"discarded"`
	DurationMsSum      int64    `json:"duration_ms_sum"`
	DurationMsMax      int64    `json:"duration_ms_max"`
	DurationMsBuckets  [8]int64 `json:"duration_ms_buckets"`
	WaitMsSum          *int64   `json:"wait_ms_sum,omitempty"`
	WaitMsCount        *int64   `json:"wait_ms_count,omitempty"`
	WaitMsMax          *int64   `json:"wait_ms_max,omitempty"`
	MemoryPeakBytesMax *int64   `json:"memory_peak_bytes_max,omitempty"`
}

// Events is the number of attempts the row counts.
func (r JobRow) Events() int64 { return r.Succeeded + r.Failed + r.Released + r.Discarded }

// Window is what Take hands over.
type Window struct {
	Jobs             []JobRow
	Snapshots        []SnapshotRow
	Dropped          int64 // job events dropped (key cap, evicted/refused/aged-out batches)
	Rejected         int64 // datagrams rejected as malformed, oversized, unknown v
	LayerVersion     *string
	FrameworkVersion *string
}

// Empty reports whether there is nothing worth a batch.
func (w Window) Empty() bool {
	return len(w.Jobs) == 0 && len(w.Snapshots) == 0 && w.Dropped == 0 && w.Rejected == 0
}

// Limits bound memory per window.
type Limits struct {
	MaxKeys         int // distinct (connection, queue, job) per window
	MaxSnapshotRows int
}

type jobKey struct{ connection, queue, job string }
type queueKey struct{ connection, queue string }

type acc struct {
	row     JobRow
	waitSum int64
	waitCnt int64
	waitMax int64
	hasWait bool
	memMax  int64
	hasMem  bool
}

// maxTrackedQueues bounds the per-queue "last forwarded" map.
const maxTrackedQueues = 4096

// Aggregator is safe for concurrent use.
type Aggregator struct {
	lim Limits

	mu        sync.Mutex
	jobs      map[jobKey]*acc
	snaps     []SnapshotRow
	lastSnap  map[queueKey]int64
	lastUns   map[queueKey]int64
	dropped   int64
	rejected  int64
	layer     *string
	framework *string
}

// New returns an empty aggregator.
func New(lim Limits) *Aggregator {
	return &Aggregator{lim: lim, jobs: map[jobKey]*acc{}, lastSnap: map[queueKey]int64{}, lastUns: map[queueKey]int64{}}
}

// Bucket returns the duration_ms bucket index for d.
func Bucket(d int64) int {
	for i, bound := range proto.DurationBounds {
		if d < bound {
			return i
		}
	}
	return len(proto.DurationBounds)
}

// AddJob counts one attempt. It returns false when the window already holds
// MaxKeys distinct jobs and this is a new one; the event is counted as dropped.
func (a *Aggregator) AddJob(e Event) bool {
	k := jobKey{e.Connection, e.Queue, e.Job}
	a.mu.Lock()
	defer a.mu.Unlock()
	x := a.jobs[k]
	if x == nil {
		if len(a.jobs) >= a.lim.MaxKeys {
			a.dropped++
			return false
		}
		x = &acc{row: JobRow{Connection: e.Connection, Queue: e.Queue, Job: e.Job}}
		a.jobs[k] = x
	}
	switch e.Outcome {
	case proto.OutcomeSucceeded:
		x.row.Succeeded++
	case proto.OutcomeFailed:
		x.row.Failed++
	case proto.OutcomeReleased:
		x.row.Released++
	case proto.OutcomeDiscarded:
		x.row.Discarded++
	}
	x.row.DurationMsSum += e.DurationMs
	x.row.DurationMsMax = max(x.row.DurationMsMax, e.DurationMs)
	x.row.DurationMsBuckets[Bucket(e.DurationMs)]++
	if e.WaitMs != nil {
		x.hasWait = true
		x.waitSum += *e.WaitMs
		x.waitCnt++
		x.waitMax = max(x.waitMax, *e.WaitMs)
	}
	if e.MemoryPeakBytes != nil {
		x.hasMem = true
		x.memMax = max(x.memMax, *e.MemoryPeakBytes)
	}
	return true
}

// AddSnapshot keeps at most one row per queue per SnapshotMinGapSeconds
// (by the snapshot's own ts) and remembers the layer's versions.
func (a *Aggregator) AddSnapshot(layer, framework *string, rows []SnapshotRow) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if layer != nil {
		a.layer = layer
	}
	if framework != nil {
		a.framework = framework
	}
	for _, r := range rows {
		k := queueKey{r.Connection, r.Queue}
		last, gap := a.lastSnap, int64(proto.SnapshotMinGapSeconds)
		if r.Unsupported {
			last, gap = a.lastUns, proto.UnsupportedMinGapSeconds
		}
		if prev, ok := last[k]; ok && r.TS-prev < gap && r.TS >= prev {
			continue
		}
		if len(a.snaps) >= a.lim.MaxSnapshotRows {
			return
		}
		if len(last) >= maxTrackedQueues {
			clear(last)
		}
		last[k] = r.TS
		a.snaps = append(a.snaps, r)
	}
}

// AddDropped adds job events lost elsewhere (evicted, refused or aged-out batches).
func (a *Aggregator) AddDropped(n int64) {
	a.mu.Lock()
	a.dropped += n
	a.mu.Unlock()
}

// AddRejected adds datagrams the receiver refused (status.rejected_events).
func (a *Aggregator) AddRejected(n int64) {
	a.mu.Lock()
	a.rejected += n
	a.mu.Unlock()
}

// Take returns the window and starts a new one.
func (a *Aggregator) Take() Window {
	a.mu.Lock()
	jobs, snaps, dropped, rejected := a.jobs, a.snaps, a.dropped, a.rejected
	w := Window{Snapshots: snaps, Dropped: dropped, Rejected: rejected, LayerVersion: a.layer, FrameworkVersion: a.framework}
	a.jobs = map[jobKey]*acc{}
	a.snaps = nil
	a.dropped = 0
	a.rejected = 0
	a.mu.Unlock()

	w.Jobs = make([]JobRow, 0, len(jobs))
	for _, x := range jobs {
		r := x.row
		if x.hasWait {
			r.WaitMsSum, r.WaitMsCount, r.WaitMsMax = ptr(x.waitSum), ptr(x.waitCnt), ptr(x.waitMax)
		}
		if x.hasMem {
			r.MemoryPeakBytesMax = ptr(x.memMax)
		}
		w.Jobs = append(w.Jobs, r)
	}
	slices.SortFunc(w.Jobs, func(a, b JobRow) int {
		return cmp.Or(cmp.Compare(a.Connection, b.Connection), cmp.Compare(a.Queue, b.Queue), cmp.Compare(a.Job, b.Job))
	})
	return w
}

func ptr(v int64) *int64 { return &v }
