package runners

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/ACT3ai/ai_processing_server/internal/jobs"
	"github.com/ACT3ai/ai_processing_server/internal/taskhost"
)

// prod 2026-11-26: SeedVR2 on B5090 crashed with 0xc0000409 and production only ever saw the last c10 backtrace frame.
const seedvr2Crash = "[10:01:12.004] 🎨   Using VAE tiled decoding (Tile: (1024, 1024), Overlap: (128, 128))\n" +
	"[10:01:40.120] Decoding batch 3/9\n" +
	"CUDA error: an illegal memory access was encountered\n" +
	"Exception raised from c10_cuda_check_implementation at C:\\actions-runner\\_work\\pytorch\\c10\\cuda\\CUDAException.cpp:43 (most recent call first):\n" +
	"00007FFBD8BC52C700007FFBD8BC5230 c10.dll!c10::Error::Error [<unknown file> @ <unknown line number>]\n" +
	"00007FFBD8BC52C700007FFBD8BC5230 VCRUNTIME140.dll!CxxThrowException [<unknown file> @ <unknown line number>]\n"

func TestLastLineSkipsNativeFrames(t *testing.T) {
	if l := lastLine(seedvr2Crash); l != "CUDA error: an illegal memory access was encountered" {
		t.Errorf("got %q", l)
	}
	// a tail of frames only: still says something
	frames := "00007FFBD8BC52C700007FFBD8BC5230 VCRUNTIME140.dll!CxxThrowException [<unknown file> @ <unknown line number>]\n"
	if l := lastLine(frames); !strings.Contains(l, "CxxThrowException") {
		t.Errorf("frames only: got %q", l)
	}
	linux := "RuntimeError: CUDA error: out of memory\nframe #0: c10::Error::Error(...) + 0x8f (0x7f in /x/libc10.so)\nframe #1: <unknown function> + 0x1 (0x7f in /x/libtorch.so)\n"
	if l := lastLine(linux); l != "RuntimeError: CUDA error: out of memory" {
		t.Errorf("linux frames: got %q", l)
	}
}

func TestFaultHandlerDump(t *testing.T) {
	tail := "[10:01:40.120] Decoding batch 3/9\n" +
		"Windows fatal exception: code 0xc0000409\n\n" +
		"Thread 0x00001a2c (most recent call first):\n" +
		"  File \"C:\\Python311\\Lib\\threading.py\", line 324 in wait\n\n" +
		"Current thread 0x00002f10 (most recent call first):\n" +
		"  File \"C:\\act3_render\\seedvr2\\repo\\src\\core\\generation_phases.py\", line 812 in decode_batch\n" +
		"  File \"C:\\act3_render\\seedvr2\\repo\\inference_cli.py\", line 401 in main\n"
	phases := []taskhost.Phase{{Match: `(?i)encod`}, {Match: `(?i)upscal`}, {Match: `(?i)decod`}}
	got := crashContext(tail, phases)
	if !strings.Contains(got, "python was in decode_batch (generation_phases.py:812)") {
		t.Errorf("python frame: %q", got)
	}
	if !strings.Contains(got, "last phase line: [10:01:40.120] Decoding batch 3/9") {
		t.Errorf("phase: %q", got)
	}
	if l := lastLine(tail); l != "[10:01:40.120] Decoding batch 3/9" {
		t.Errorf("lastLine over a dump: %q", l)
	}
}

func TestDescribeExit(t *testing.T) {
	got := describeExit("exit status 0xc0000409")
	if !strings.HasPrefix(got, "exit status 0xc0000409 = STATUS_STACK_BUFFER_OVERRUN") {
		t.Errorf("got %q", got)
	}
	if got := describeExit("exit status 1"); got != "exit status 1" {
		t.Errorf("plain exit changed: %q", got)
	}
	if got := describeExit("exit status 0x12345678"); got != "exit status 0x12345678" {
		t.Errorf("unknown status changed: %q", got)
	}
}

// The tail (with its real exception) rides on the error as Job.ErrTail; our grammar lines are dropped, the size capped.
func TestErrTail(t *testing.T) {
	e := jobs.Errf(jobs.KindInternal, "render failed").WithTail(errTail("ACT3_PROGRESS 40.0\n" + seedvr2Crash))
	if strings.Contains(e.Tail, "ACT3_PROGRESS") || !strings.Contains(e.Tail, "illegal memory access") {
		t.Errorf("tail: %q", e.Tail)
	}
	if jobs.TailOf(e) != e.Tail {
		t.Error("TailOf")
	}
	big := jobs.Errf(jobs.KindInternal, "x").WithTail(strings.Repeat("line of output\n", 1000) + "the end")
	if len(big.Tail) > jobs.ErrTailMax || !strings.HasSuffix(big.Tail, "the end") || strings.HasPrefix(big.Tail, "ine") {
		t.Errorf("cap: %d bytes, starts %q", len(big.Tail), big.Tail[:10])
	}
}

func TestKeepFailedLog(t *testing.T) {
	state := t.TempDir()
	old := StateDir
	StateDir = state
	defer func() { StateDir = old }()
	env := Env{WorkDir: filepath.Join(state, "work", "j")}
	for i := 0; i < failedLogKeep+3; i++ {
		dir := filepath.Join(state, "runs", "r")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, taskhost.LogFile), []byte("boom\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		id := fmt.Sprintf("job/%02d", i)
		p := keepFailedLog(env, dir, id)
		if p == "" {
			t.Fatal("not kept")
		}
		if b, _ := os.ReadFile(p); string(b) != "boom\n" {
			t.Fatalf("content %q", b)
		}
	}
	ents, _ := os.ReadDir(filepath.Join(state, "failed_logs"))
	if len(ents) != failedLogKeep {
		t.Errorf("kept %d logs, want %d", len(ents), failedLogKeep)
	}
	if p := keepFailedLog(env, filepath.Join(state, "runs", "none"), "x"); p != "" {
		t.Errorf("no log: %q", p)
	}
}

func TestPythonTasksHaveFaultHandler(t *testing.T) {
	task := seedvr2Task(upscaleParams{Quality: "standard", Width: 3840, Height: 2160}, "in.mp4", "out.mp4", "cuda")
	found := false
	for _, e := range task.Env {
		found = found || e == pyFaultHandler
	}
	if !found {
		t.Errorf("seedvr2 env %v", task.Env)
	}
}

// B5090 2026-12-14 (job ca2632c1): the SeedVR2 task names its success line, so a crash after it keeps the output.
func TestSeedVR2NamesItsDoneLine(t *testing.T) {
	task := seedvr2Task(upscaleParams{Quality: "standard", Width: 3840, Height: 2160}, "in.mp4", "out.mp4", "cuda")
	re := regexp.MustCompile(task.DoneLine)
	if !re.MatchString("[19:13:43.661] 🎉 All upscaling processes completed successfully in 699.80s") {
		t.Fatalf("DoneLine %q does not match SeedVR2's success line", task.DoneLine)
	}
	if re.MatchString("[19:13:43.661] 🧹 Process 27804 terminating - VRAM will be automatically freed") {
		t.Fatal("DoneLine matches the cleanup line, which is printed on failures too")
	}
}
