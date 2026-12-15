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

// ossAudioWSLUser: the user the worker's systemd --user unit runs as (ACT3_OSS_AUDIO_WSL_USER, else act3, the MAGI-2 user).
// The holder's session is opened as that user: a user's systemd manager (and so act3-oss-audio, WantedBy=default.target)
// runs only while the user has a session unless lingering is on. B5090 2026-12-15 00:25 / 01:27 UTC: holders opened as
// the distro's default user booted the distro but never the act3 unit, and every try waited 90 s on "actively refused".
// The installer now also turns linger on (install_audio_oss.sh); the holder's user covers a box installed before that.
func ossAudioWSLUser() string {
	if u := strings.TrimSpace(os.Getenv("ACT3_OSS_AUDIO_WSL_USER")); u != "" {
		return u
	}
	return "act3"
}

// ossAudioWSLHolderArgs: wsl.exe's arguments for a holder session of d.
func ossAudioWSLHolderArgs(distro, user string, d time.Duration) []string {
	args := []string{"-d", distro}
	if user != "" {
		args = append(args, "-u", user)
	}
	return append(args, "--", "sleep", fmt.Sprint(int(d.Seconds())))
}

var ossAudioWSLHold struct {
	sync.Mutex
	until time.Time // the running holder's own end
	gen   int       // which holder `until` belongs to (a holder that ends early clears only its own)
	start func(distro string, d time.Duration, ended func()) error
}

// ossAudioStartWSLHolder starts a hidden `wsl.exe -d <distro> -u <worker user> -- sleep <d>` and lets it run on its own; ended runs
// when it exits, early or not.
func ossAudioStartWSLHolder(distro string, d time.Duration, ended func()) error {
	cmd := exec.Command("wsl.exe", ossAudioWSLHolderArgs(distro, ossAudioWSLUser(), d)...)
	hideWindow(cmd)
	if err := cmd.Start(); err != nil {
		return err
	}
	go func() {
		_ = cmd.Wait()
		ended()
	}()
	return nil
}

// ossAudioHoldWSL keeps the worker's distro up for at least ossAudioWSLTail from now. Cheap when a holder already
// covers more than half the tail. started = a new holder was started (the distro may have been down: wait for the
// worker). A no-op off WSL.
func ossAudioHoldWSL() (started bool, err error) {
	return ossAudioHoldWSLForce(false)
}

// ossAudioHoldWSLForce is ossAudioHoldWSL that, with force, starts a new holder even while one should still be running:
// the worker did not answer, so the distro may be down under a holder we think is alive.
func ossAudioHoldWSLForce(force bool) (started bool, err error) {
	if !ossAudioUsesWSL() {
		return false, nil
	}
	ossAudioWSLHold.Lock()
	defer ossAudioWSLHold.Unlock()
	now := time.Now()
	if !force && ossAudioWSLHold.until.Sub(now) > ossAudioWSLTail/2 {
		return false, nil
	}
	start := ossAudioWSLHold.start
	if start == nil {
		start = ossAudioStartWSLHolder
	}
	ossAudioWSLHold.gen++
	gen := ossAudioWSLHold.gen
	// B5090 2026-12-15 00:25 / 01:27 UTC: a holder that ended early (WSL restarted, the sleep killed) left `until` in
	// the future, so no new holder was started, nobody waited for the worker, and three tries failed "actively
	// refused" within 10 s. A holder that ends now clears its own `until`, and the next job boots the distro again.
	ended := func() {
		ossAudioWSLHold.Lock()
		defer ossAudioWSLHold.Unlock()
		if ossAudioWSLHold.gen == gen {
			ossAudioWSLHold.until = time.Time{}
		}
	}
	// a little over the tail: the next renewal starts the next holder before this one ends
	if err := start(ossAudioWSLDistro(), ossAudioWSLTail+time.Minute, ended); err != nil {
		return false, err
	}
	ossAudioWSLHold.until = now.Add(ossAudioWSLTail + time.Minute)
	return true, nil
}

// ossAudioHealthWaitingForWSL is ossAudioHealthCheck that, right after the distro was (maybe) booted, waits up to
// ossAudioWSLBoot for the worker's service to come up instead of failing the job at once.
var ossAudioWSLBoot = 90 * time.Second

// ossAudioWSLPoll: how often the worker's health is asked while it boots.
var ossAudioWSLPoll = 3 * time.Second

// Under WSL a worker that does not answer is waited for even when no holder was just started: the distro (or the
// act3-oss-audio service in it) may be stopped or restarting under a holder we think is alive, so a new holder is
// started and the worker gets the same boot window. Before 2026-12-15 that case failed each try at once ("actively
// refused") and the job used up its three tries in 10 s on B5090.
func ossAudioHealthWaitingForWSL(ctx context.Context, base string, booted bool) (ossAudioHealth, error) {
	h, err := ossAudioHealthCheck(ctx, base)
	if err == nil {
		return h, nil
	}
	if !booted && ossAudioUsesWSL() {
		if _, herr := ossAudioHoldWSLForce(true); herr == nil {
			booted = true
		}
	}
	if !booted {
		return h, err
	}
	deadline := time.Now().Add(ossAudioWSLBoot)
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return h, err
		case <-time.After(ossAudioWSLPoll):
		}
		if h, err = ossAudioHealthCheck(ctx, base); err == nil {
			return h, nil
		}
	}
	return h, err
}
