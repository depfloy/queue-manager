// Command depfloy-queue collects queue sizes and job events from one
// Laravel (PHP, Rust or Go) project and ships them to the Depfloy platform.
// See README.md and the queues wire protocol v1.
package main

import (
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"runtime/debug"
	"time"

	"github.com/depfloy/queue-manager/internal/pool"
	"github.com/depfloy/queue-manager/internal/proto"
)

// version is set at build time: -ldflags "-X main.version=1.2.3".
var version = "dev"

// Soft memory limit for the Go runtime unless GOMEMLIMIT is set.
const memoryLimit = 40 << 20

type tuning struct {
	flushInterval     time.Duration
	heartbeatInterval time.Duration
	retryMin          time.Duration
	retryMax          time.Duration
	authRetry         time.Duration
	restartMin        time.Duration
	restartMax        time.Duration
	healthyAfter      time.Duration
	failAfter         int
	stallTimeout      time.Duration
	stopTimeout       time.Duration
	httpTimeout       time.Duration
	maxBatches        int
	maxBufferBytes    int
	maxKeys           int
	maxBatchAge       time.Duration
	pool              pool.Options
}

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

func run(args []string, stderr io.Writer) int {
	fs := flag.NewFlagSet("depfloy-queue", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfgPath := fs.String("config", "", "path to the JSON config file (required)")
	showVersion := fs.Bool("version", false, "print the version and exit")
	var t tuning
	fs.DurationVar(&t.flushInterval, "flush-interval", 15*time.Second, "send a batch this often when there is data")
	fs.DurationVar(&t.heartbeatInterval, "heartbeat-interval", 60*time.Second, "send a batch at least this often")
	fs.DurationVar(&t.retryMin, "retry-min", time.Second, "first retry delay for a failed send")
	fs.DurationVar(&t.retryMax, "retry-max", 60*time.Second, "longest retry delay for a failed send")
	fs.DurationVar(&t.authRetry, "auth-retry", 5*time.Minute, "pause after the platform rejects the token")
	fs.DurationVar(&t.restartMin, "restart-min", time.Second, "first restart delay for the stats child")
	fs.DurationVar(&t.restartMax, "restart-max", 60*time.Second, "longest restart delay for the stats child")
	fs.DurationVar(&t.healthyAfter, "healthy-after", 30*time.Second, "a stats child run this long resets the restart backoff")
	fs.IntVar(&t.failAfter, "fail-after", 5, "consecutive stats child failures before status is \"failed\"")
	fs.DurationVar(&t.stallTimeout, "stall-timeout", 0, "restart a stats child silent this long (0 = max(3 x stats_interval, 30s))")
	fs.DurationVar(&t.stopTimeout, "stop-timeout", 2*time.Second, "SIGTERM grace for the stats child before SIGKILL (max 3s)")
	fs.DurationVar(&t.httpTimeout, "http-timeout", 10*time.Second, "timeout of one request to the platform")
	fs.IntVar(&t.maxBatches, "max-batches", 240, "batches kept while the platform is unreachable")
	fs.IntVar(&t.maxBufferBytes, "max-buffer-bytes", 8<<20, "bytes of batches kept while the platform is unreachable")
	fs.IntVar(&t.maxKeys, "max-keys", 1000, "distinct (connection, queue, job) per window")
	fs.DurationVar(&t.maxBatchAge, "max-batch-age", proto.MaxBatchAge*time.Second, "never send a batch older than this; drop it and count its events")
	fs.DurationVar(&t.pool.Tick, "pool-tick", time.Second, "check this often that every pool has its workers")
	fs.DurationVar(&t.pool.ScaleInterval, "scale-interval", 5*time.Second, "decide the size of automatic pools this often")
	fs.DurationVar(&t.pool.Window, "scale-window", time.Minute, "average busy workers over this long")
	fs.DurationVar(&t.pool.UpCooldown, "scale-up-cooldown", 10*time.Second, "shortest time between two increases of a pool")
	fs.DurationVar(&t.pool.DownCooldown, "scale-down-cooldown", 30*time.Second, "shortest time between two decreases of a pool")
	fs.DurationVar(&t.pool.DownAfter, "scale-down-after", 2*time.Minute, "demand must stay lower this long before a worker is stopped")
	fs.DurationVar(&t.pool.SampleMaxAge, "scale-sample-max-age", time.Minute, "do not scale on queue sizes older than this")
	fs.DurationVar(&t.pool.HealthyAfter, "worker-healthy-after", 10*time.Second, "a worker that ends sooner with an error crashed")
	fs.DurationVar(&t.pool.FreezeMaxAge, "freeze-max-age", 30*time.Minute, "ignore a deploy's freeze file older than this")
	fs.DurationVar(&t.pool.ReleaseWait, "release-wait", 15*time.Second, "with follow_release, start workers after this long without an answer")
	fs.DurationVar(&t.pool.Warmup, "worker-warmup", 30*time.Second, "measure a worker's memory only after this long")
	fs.Int64Var(&t.pool.WorkerMemory, "worker-memory", 0, "assume this many bytes per worker (0 = measure)")
	fs.StringVar(&t.pool.Meminfo, "meminfo", "/proc/meminfo", "where free memory is read")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *showVersion {
		fmt.Println(version)
		return 0
	}
	log := slog.New(slog.NewTextHandler(stderr, nil))
	if *cfgPath == "" {
		log.Error("--config is required")
		return 2
	}
	if err := t.validate(); err != nil {
		log.Error("invalid flags", "error", err)
		return 2
	}
	if os.Getenv("GOMEMLIMIT") == "" {
		debug.SetMemoryLimit(memoryLimit)
	}
	a, err := newApp(*cfgPath, t, log)
	if err != nil {
		log.Error("cannot start", "error", err)
		return 1
	}
	return a.run()
}

func (t tuning) validate() error {
	for name, d := range map[string]time.Duration{
		"flush-interval": t.flushInterval, "heartbeat-interval": t.heartbeatInterval,
		"retry-min": t.retryMin, "retry-max": t.retryMax, "auth-retry": t.authRetry,
		"restart-min": t.restartMin, "restart-max": t.restartMax, "healthy-after": t.healthyAfter,
		"stop-timeout": t.stopTimeout, "http-timeout": t.httpTimeout, "max-batch-age": t.maxBatchAge,
		"pool-tick": t.pool.Tick, "scale-interval": t.pool.ScaleInterval, "scale-window": t.pool.Window,
		"scale-up-cooldown": t.pool.UpCooldown, "scale-down-cooldown": t.pool.DownCooldown,
		"scale-down-after": t.pool.DownAfter, "scale-sample-max-age": t.pool.SampleMaxAge,
		"worker-healthy-after": t.pool.HealthyAfter, "freeze-max-age": t.pool.FreezeMaxAge,
		"worker-warmup": t.pool.Warmup, "release-wait": t.pool.ReleaseWait,
	} {
		if d <= 0 {
			return fmt.Errorf("--%s must be positive", name)
		}
	}
	if t.stallTimeout < 0 {
		return fmt.Errorf("--stall-timeout must not be negative")
	}
	if t.stopTimeout > 3*time.Second {
		return fmt.Errorf("--stop-timeout must be at most 3s so shutdown fits in 5s")
	}
	if t.failAfter < 1 || t.maxBatches < 1 || t.maxBufferBytes < 1<<20 || t.maxKeys < 1 {
		return fmt.Errorf("--fail-after, --max-batches, --max-keys must be >= 1 and --max-buffer-bytes >= 1 MiB")
	}
	return nil
}
