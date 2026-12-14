package runners

// Keeping the WSL2 distro up while the open-source audio worker works (B5090, 2026-12-14).
//
// WSL stops an idle distro about 15 s after its last wsl.exe session ends; a systemd service inside (act3-oss-audio)
// does not count as a session. On B5090 the distro, and the worker with it, was stopped and booted again every ~32 s, so
// every Ming-3.0-tts-tiny read died while its weights loaded ("the worker restarted while this job was queued or
// running"). The runner now holds the distro open with a hidden `wsl.exe -- sleep N` from the job's start until
// ossAudioWSLTail after its last poll. WSL still stops the distro (and gives its memory back to Windows, which MAGI-2's
// ~94 GiB relies on, .wslconfig) once audio work has been quiet that long.

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"
)

// ossAudioWSLTail: how long the distro stays held after the last audio job activity (the worker's own idle unload is
// 15 min, so a warm model is still there for the next line).
const ossAudioWSLTail = 20 * time.Minute

// ossAudioWSLDistro: the distro the worker lives in: ACT3_OSS_AUDIO_WSL_DISTRO, else MAGI-2's (the same Ubuntu).
func ossAudioWSLDistro() string {
	if d := strings.TrimSpace(os.Getenv("ACT3_OSS_AUDIO_WSL_DISTRO")); d != "" {
		return d
	}
	return magi2Distro()
}

var ossAudioWSLHold struct {
	sync.Mutex
	until time.Time // the running holder's own end
	start func(distro string, d time.Duration) error
}

// ossAudioStartWSLHolder starts a hidden `wsl.exe -d <distro> -- sleep <d>` and lets it run on its own.
func ossAudioStartWSLHolder(distro string, d time.Duration) error {
	cmd := exec.Command("wsl.exe", "-d", distro, "--", "sleep", fmt.Sprint(int(d.Seconds())))
	hideWindow(cmd)
	if err := cmd.Start(); err != nil {
		return err
	}
	go func() { _ = cmd.Wait() }()
	return nil
}

// ossAudioHoldWSL keeps the worker's distro up for at least ossAudioWSLTail from now. Cheap when a holder already
// covers more than half the tail. started = a new holder was started (the distro may have been down: wait for the
// worker). A no-op off WSL.
func ossAudioHoldWSL() (started bool, err error) {
	if !ossAudioUsesWSL() {
		return false, nil
	}
	ossAudioWSLHold.Lock()
	defer ossAudioWSLHold.Unlock()
	now := time.Now()
	if ossAudioWSLHold.until.Sub(now) > ossAudioWSLTail/2 {
		return false, nil
	}
	start := ossAudioWSLHold.start
	if start == nil {
		start = ossAudioStartWSLHolder
	}
	// a little over the tail: the next renewal starts the next holder before this one ends
	if err := start(ossAudioWSLDistro(), ossAudioWSLTail+time.Minute); err != nil {
		return false, err
	}
	ossAudioWSLHold.until = now.Add(ossAudioWSLTail + time.Minute)
	return true, nil
}

// ossAudioHealthWaitingForWSL is ossAudioHealthCheck that, right after the distro was (maybe) booted, waits up to
// ossAudioWSLBoot for the worker's service to come up instead of failing the job at once.
var ossAudioWSLBoot = 90 * time.Second

func ossAudioHealthWaitingForWSL(ctx context.Context, base string, booted bool) (ossAudioHealth, error) {
	h, err := ossAudioHealthCheck(ctx, base)
	if err == nil || !booted {
		return h, err
	}
	deadline := time.Now().Add(ossAudioWSLBoot)
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return h, err
		case <-time.After(3 * time.Second):
		}
		if h, err = ossAudioHealthCheck(ctx, base); err == nil {
			return h, nil
		}
	}
	return h, err
}
