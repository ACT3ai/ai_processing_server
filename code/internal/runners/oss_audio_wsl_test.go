package runners

import "testing"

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
