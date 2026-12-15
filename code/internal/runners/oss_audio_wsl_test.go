package runners

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// B5090 (2026-12-14): APS runs on Windows, the audio worker in WSL2. Windows paths went in as they were and the
// worker refused every job ("inputs.reference_audio must be an absolute path").
func TestOSSAudioWSLPaths(t *testing.T) {
	t.Setenv("ACT3_OSS_AUDIO_WSL", "1")
	if got := ossAudioWorkerPath(`C:\Users\User\act3_render\oss_audio\jobs\j1\out`); got != "/mnt/c/Users/User/act3_render/oss_audio/jobs/j1/out" {
		t.Fatalf("worker path: %q", got)
	}
	if got := ossAudioHostPath("/mnt/c/Users/User/act3_render/oss_audio/jobs/j1/out/audio_1.wav"); got != `C:\Users\User\act3_render\oss_audio\jobs\j1\out\audio_1.wav` {
		t.Fatalf("host path: %q", got)
	}
	if got := ossAudioHostPath("/home/act3/x.wav"); got != "/home/act3/x.wav" {
		t.Fatalf("a WSL-only path stays: %q", got)
	}
	t.Setenv("ACT3_OSS_AUDIO_WSL", "0")
	if got := ossAudioWorkerPath(`/Users/b/x.wav`); got != "/Users/b/x.wav" {
		t.Fatalf("no WSL: %q", got)
	}
	if got := ossAudioHostPath("/mnt/c/x.wav"); got != "/mnt/c/x.wav" {
		t.Fatalf("no WSL host path: %q", got)
	}
}

func TestOSSAudioHoldWSLRenewsOnlyPastHalfTheTail(t *testing.T) {
	t.Setenv("ACT3_OSS_AUDIO_WSL", "1")
	t.Setenv("ACT3_OSS_AUDIO_WSL_DISTRO", "Test-Distro")
	var calls []string
	ossAudioWSLHold.Lock()
	ossAudioWSLHold.until = time.Time{}
	ossAudioWSLHold.start = func(distro string, d time.Duration, _ func()) error {
		calls = append(calls, distro+" "+d.String())
		return nil
	}
	ossAudioWSLHold.Unlock()
	t.Cleanup(func() {
		ossAudioWSLHold.Lock()
		ossAudioWSLHold.start = nil
		ossAudioWSLHold.until = time.Time{}
		ossAudioWSLHold.Unlock()
	})

	if started, err := ossAudioHoldWSL(); err != nil || !started {
		t.Fatalf("first hold: started=%v err=%v", started, err)
	}
	if started, _ := ossAudioHoldWSL(); started {
		t.Fatal("a fresh holder must not be started again")
	}
	ossAudioWSLHold.Lock()
	ossAudioWSLHold.until = time.Now().Add(ossAudioWSLTail/2 - time.Second)
	ossAudioWSLHold.Unlock()
	if started, _ := ossAudioHoldWSL(); !started {
		t.Fatal("a holder past half its tail must be renewed")
	}
	if len(calls) != 2 || calls[0] != "Test-Distro 21m0s" {
		t.Fatalf("calls: %v", calls)
	}
	t.Setenv("ACT3_OSS_AUDIO_WSL", "0")
	ossAudioWSLHold.Lock()
	ossAudioWSLHold.until = time.Time{}
	ossAudioWSLHold.Unlock()
	if started, _ := ossAudioHoldWSL(); started || len(calls) != 2 {
		t.Fatal("no WSL: no holder")
	}
}

// stubWSLHolder swaps in a fake holder starter for one test and keeps each start's `ended` callback.
func stubWSLHolder(t *testing.T) (calls *[]string, ends *[]func()) {
	t.Helper()
	t.Setenv("ACT3_OSS_AUDIO_WSL", "1")
	t.Setenv("ACT3_OSS_AUDIO_WSL_DISTRO", "Test-Distro")
	var c []string
	var e []func()
	ossAudioWSLHold.Lock()
	ossAudioWSLHold.until = time.Time{}
	ossAudioWSLHold.start = func(distro string, d time.Duration, ended func()) error {
		c = append(c, distro)
		e = append(e, ended)
		return nil
	}
	ossAudioWSLHold.Unlock()
	t.Cleanup(func() {
		ossAudioWSLHold.Lock()
		ossAudioWSLHold.start = nil
		ossAudioWSLHold.until = time.Time{}
		ossAudioWSLHold.Unlock()
	})
	return &c, &e
}

// B5090 2026-12-15 00:25 / 01:27 UTC: the holder ended early, `until` still said "held", so no job booted the distro.
func TestOSSAudioHolderThatEndsEarlyIsReplaced(t *testing.T) {
	calls, ends := stubWSLHolder(t)
	if started, _ := ossAudioHoldWSL(); !started {
		t.Fatal("first hold must start a holder")
	}
	(*ends)[0]() // the wsl.exe sleep died
	if started, _ := ossAudioHoldWSL(); !started {
		t.Fatal("after the holder ended early the next hold must start a new one")
	}
	// an OLD holder ending must not clear the new holder's time
	(*ends)[0]()
	if started, _ := ossAudioHoldWSL(); started {
		t.Fatal("a stale holder's end cleared the live holder")
	}
	if len(*calls) != 2 {
		t.Fatalf("calls: %v", *calls)
	}
}

// A worker that refuses while a holder is believed alive is waited for (a new holder, the boot window) instead of
// failing the try at once.
func TestOSSAudioHealthWaitsUnderWSLEvenWithoutBoot(t *testing.T) {
	calls, _ := stubWSLHolder(t)
	if _, err := ossAudioHoldWSL(); err != nil {
		t.Fatal(err)
	}
	var asks int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&asks, 1) < 3 {
			http.Error(w, "booting", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	oldBoot, oldPoll := ossAudioWSLBoot, ossAudioWSLPoll
	ossAudioWSLBoot, ossAudioWSLPoll = 5*time.Second, 10*time.Millisecond
	defer func() { ossAudioWSLBoot, ossAudioWSLPoll = oldBoot, oldPoll }()

	if _, err := ossAudioHealthWaitingForWSL(context.Background(), srv.URL, false); err != nil {
		t.Fatalf("the worker came up within the boot window: %v", err)
	}
	if len(*calls) != 2 {
		t.Fatalf("a refused worker must start a new holder: %v", *calls)
	}

	// off WSL nothing waits: a refusal is the answer
	t.Setenv("ACT3_OSS_AUDIO_WSL", "0")
	atomic.StoreInt32(&asks, 0)
	if _, err := ossAudioHealthWaitingForWSL(context.Background(), srv.URL, false); err == nil {
		t.Fatal("off WSL the first refusal must fail")
	}
}

// B5090 2026-12-15: the holder opens its session as the worker's user, so that user's systemd manager (and the
// act3-oss-audio unit) starts with the distro even where linger is off.
func TestOSSAudioWSLHolderRunsAsTheWorkerUser(t *testing.T) {
	t.Setenv("ACT3_OSS_AUDIO_WSL_USER", "")
	if got := ossAudioWSLUser(); got != "act3" {
		t.Fatalf("default worker user = %q, want act3", got)
	}
	t.Setenv("ACT3_OSS_AUDIO_WSL_USER", "audio")
	if got := ossAudioWSLUser(); got != "audio" {
		t.Fatalf("worker user = %q, want audio", got)
	}
	got := strings.Join(ossAudioWSLHolderArgs("Ubuntu-24.04", "act3", 21*time.Minute), " ")
	if want := "-d Ubuntu-24.04 -u act3 -- sleep 1260"; got != want {
		t.Fatalf("holder args = %q, want %q", got, want)
	}
}
