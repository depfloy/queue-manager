package pool

import (
	"math"
	"time"
)

// Sample is the latest count of one queue.
type Sample struct {
	Connection, Queue string
	Pending, Reserved int64
	OldestAgeMs       *int64
}

type queueKey struct{ connection, queue string }

type queueLoad struct {
	Sample
	at           time.Time // when the manager read it
	pendingSince time.Time // zero while the queue is empty
}

// spanBucket holds the busy time that fell into one second.
type load struct {
	window  time.Duration
	busy    map[int64]float64 // unix second -> job seconds spent in it
	resv    []reading
	sum     float64 // decayed total duration (s) and count of attempts
	count   float64
	average float64 // last known seconds per attempt; 0 = never measured
}

type reading struct {
	at time.Time
	v  float64
}

func newLoad(window time.Duration) *load { return &load{window: window, busy: map[int64]float64{}} }

// finished spreads an attempt over the seconds it ran in, so a five minute job
// counts as one busy worker, not as five minutes of work in one instant.
func (l *load) finished(now time.Time, d time.Duration) {
	l.sum += d.Seconds()
	l.count++
	end := float64(now.UnixNano()) / 1e9
	start := math.Max(end-d.Seconds(), end-l.window.Seconds())
	for s := math.Floor(start); s < end; s++ {
		l.busy[int64(s)] += math.Min(end, s+1) - math.Max(start, s)
	}
}

func (l *load) reserved(now time.Time, v int64) { l.resv = append(l.resv, reading{now, float64(v)}) }

// decay runs once per scaling tick; the average keeps a half-life of ~2 min at 5 s.
func (l *load) decay(now time.Time) {
	if l.count > 0.5 {
		l.average = l.sum / l.count
	}
	l.sum *= 0.97
	l.count *= 0.97
	oldest := now.Add(-l.window)
	for s := range l.busy {
		if s < oldest.Unix() {
			delete(l.busy, s)
		}
	}
	for len(l.resv) > 0 && l.resv[0].at.Before(oldest) {
		l.resv = l.resv[1:]
	}
}

// jobsRunning estimates how many jobs run at once: from attempts that ended,
// and from the queue's own reserved count, which also sees jobs still running.
// The first is this server's own work, the second everybody's: only that one
// is multiplied by the server's share.
func (l *load) jobsRunning(share float64) float64 {
	var busy, resv float64
	for _, v := range l.busy {
		busy += v
	}
	busy /= l.window.Seconds()
	for _, r := range l.resv {
		resv += r.v
	}
	if n := len(l.resv); n > 0 {
		resv /= float64(n)
	}
	return math.Max(busy, resv*share)
}

// demand is what the scaler looks at for one pool.
type demand struct {
	fresh   bool // every known queue sample is recent enough
	pending int64
	waitMs  *int64        // age of the oldest pending job, when the driver tells
	waiting time.Duration // how long a queue has not been empty
}

const headroom = 0.9 // aim for workers busy 90% of the time

// want is the number of workers the demand asks for, before min and max. The
// queue's counts are multiplied by the server's share; how long a job waits is
// not, so a server whose neighbours are gone still grows to its own max.
func want(d demand, l *load, current, concurrency int, target time.Duration, share float64) (int, string) {
	conc := float64(max(concurrency, 1))
	reason := "backlog"
	n := 0
	if l.average > 0 {
		n = int(math.Ceil(l.jobsRunning(share)/conc/headroom + float64(d.pending)*share*l.average/(target.Seconds()*conc) - 1e-9))
	} else {
		n = int(math.Ceil(l.jobsRunning(share)/conc - 1e-9))
	}
	// A job that has waited longer than the target means the queue has not been
	// empty for that long either. Asking for both keeps a retried job, whose
	// age counts from its first dispatch, from looking like a stuck queue.
	late := d.waiting >= target && (d.waitMs == nil && l.average == 0 || d.waitMs != nil && *d.waitMs > target.Milliseconds())
	if d.pending > 0 && late && n <= current {
		n, reason = current+1, "wait"
	}
	return n, reason
}
