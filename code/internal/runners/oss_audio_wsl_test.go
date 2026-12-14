package runners

import (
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
	ossAudioWSLHold.start = func(distro string, d time.Duration) error {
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
