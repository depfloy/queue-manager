package commands

import (
	"context"
	"flag"

	"go.laravel.com/console"
	"go.laravel.com/queue"

	"app/jobs"
)

// PoolDispatch puts test jobs on redis:default.
type PoolDispatch struct{ count, ms int }

func (*PoolDispatch) Name() string        { return "pool:dispatch" }
func (*PoolDispatch) Description() string { return "Dispatch pool test jobs" }
func (d *PoolDispatch) Flags(flags *flag.FlagSet) {
	flags.IntVar(&d.count, "count", 1, "jobs")
	flags.IntVar(&d.ms, "ms", 0, "milliseconds each works")
}

func (d *PoolDispatch) Run(ctx context.Context, c *console.Console) error {
	for n := range d.count {
		if _, err := queue.OnConnection("redis").OnQueue("default").Dispatch(ctx, jobs.PoolJob{N: n, SleepMs: d.ms}); err != nil {
			return err
		}
	}
	return nil
}
