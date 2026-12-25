package jobs

import (
	"context"
	"fmt"
	"os"
	"time"
)

// All is what the app registers: Laravel Go refuses to dispatch a type that is not listed.
var All = []any{PoolJob{}}

// PoolJob notes its start, works SleepMs and notes its end. One of 1 ms fails until
// shared/fixed exists.
type PoolJob struct {
	N       int
	SleepMs int
}

func poolLog(line string) error {
	f, err := os.OpenFile("/srv/app/shared/jobs.log", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = fmt.Fprintf(f, "%s %d\n", line, os.Getpid())
	return err
}

func (j PoolJob) Handle(ctx context.Context) error {
	if err := poolLog(fmt.Sprintf("start %d", j.N)); err != nil {
		return err
	}
	if _, err := os.Stat("/srv/app/shared/fixed"); j.SleepMs == 1 && err != nil {
		return fmt.Errorf("MESSAGE-SENTINEL")
	}
	time.Sleep(time.Duration(j.SleepMs) * time.Millisecond)
	return poolLog(fmt.Sprintf("done %d", j.N))
}
