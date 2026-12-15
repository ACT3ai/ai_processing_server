//go:build windows

package hardware

import (
	"context"
	"time"
)

// processMemory reads Win32_Process (the working set of every process, vmmem / vmmemWSL included: the WSL2 VM).
func processMemory() ([]ProcMem, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	out, err := runFor(ctx, 15*time.Second, "powershell.exe", "-NoProfile", "-NonInteractive", "-Command",
		"Get-CimInstance Win32_Process | ForEach-Object { \"$($_.ProcessId)`t$($_.ParentProcessId)`t$($_.WorkingSetSize)`t$($_.Name)\" }")
	if err != nil {
		return nil, false
	}
	ps := ParseTabMemory(out)
	return ps, len(ps) > 0
}
