//go:build !windows

package hardware

import (
	"context"
	"time"
)

func processMemory() ([]ProcMem, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out, err := run(ctx, "ps", "-A", "-o", "pid=,ppid=,rss=,comm=")
	if err != nil {
		return nil, false
	}
	ps := ParsePSMemory(out)
	return ps, len(ps) > 0
}
