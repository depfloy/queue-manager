// Package proto holds the wire-protocol names (queues wire protocol v1,
// revision 3). Every working name lives here once so a rename is one edit.
package proto

const (
	// Version is the protocol version carried in every message as "v".
	Version = 1

	// StatsCommand is the console command the language layer registers.
	StatsCommand = "depfloy:queue-stats"
	// IntervalFlag and QueuesFlag are its options.
	IntervalFlag = "--interval="
	QueuesFlag   = "--queues="
	// SocketEnv tells the app's workers where to send job events.
	SocketEnv = "DEPFLOY_QUEUE_SOCKET"

	TypeSnapshot = "snapshot"
	TypeJob      = "job"

	OutcomeSucceeded = "succeeded"
	OutcomeFailed    = "failed"
	OutcomeReleased  = "released"
	OutcomeDiscarded = "discarded"

	// MaxDatagram is the largest job event datagram accepted.
	MaxDatagram = 4096
	// Longest values kept, in characters (revision 3 item 8). The layer cuts
	// them already; the manager cuts again, because an older layer may not and
	// the platform refuses the whole batch (422) over these limits.
	MaxName       = 255 // job, queue, exception, reason
	MaxConnection = 64
	MaxDriver     = 32
	MaxVersion    = 64
	// MaxBody is the platform's body limit after decompression.
	MaxBody = 256 * 1024
	// SnapshotMinGapSeconds: at most one snapshot row per queue per this many seconds.
	SnapshotMinGapSeconds = 10
	// UnsupportedMinGapSeconds: a supported:false row (no counts) is forwarded
	// at most once per queue per this many seconds (revision 3 item 12).
	UnsupportedMinGapSeconds = 60
	// MaxBatchAge: a batch older than this is never (re)sent; it is dropped and
	// its job events are counted in dropped_events (revision 3 item 14). The
	// platform recognises a repeated batch_id for 24 h only.
	MaxBatchAge = 24 * 60 * 60

	StatsRunning    = "running"
	StatsRestarting = "restarting"
	StatsFailed     = "failed"

	SocketMode = 0o660
)

// DurationBounds are the upper bounds (exclusive) of the first seven
// duration_ms buckets; the eighth bucket is >= the last bound.
var DurationBounds = [7]int64{10, 50, 250, 1000, 5000, 30000, 300000}

// Runtimes accepted in config and messages.
var Runtimes = []string{"php", "rust", "go"}
