package runners

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ACT3ai/ai_processing_server/internal/jobs"
)

func TestMagi2WSLPath(t *testing.T) {
	for in, want := range map[string]string{
		`C:\Users\Bryan\act3_render\run 1\work`: "/mnt/c/Users/Bryan/act3_render/run 1/work",
		`d:\x.mp4`:                              "/mnt/d/x.mp4",
		`C:\`:                                   "/mnt/c",
		`C:/Users/x`:                            "/mnt/c/Users/x",
		"/home/act3/x":                          "/home/act3/x",
	} {
		if got := wslPath(in); got != want {
			t.Errorf("wslPath(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestMagi2Preset(t *testing.T) {
	for h, want := range map[int]string{256: "272p", 300: "272p", 512: "540p", 600: "540p", 1088: "1080p", 1080: "1080p"} {
		if got := magi2Preset(h); got != want {
			t.Errorf("magi2Preset(%d) = %s, want %s", h, got, want)
		}
	}
	if magi2Frames("1080p") != 249 || magi2Frames("540p") != 125 {
		t.Fatal("frames per preset")
	}
}

func TestMagi2Caption(t *testing.T) {
	var c struct {
		Global struct {
			Context, Description string
			Audio                map[string]string `json:"audio_baseline"`
			Meta                 struct {
				Duration float64 `json:"duration"`
				Aspect   string  `json:"aspect_ratio"`
			} `json:"video_metadata"`
		} `json:"global_layer"`
	}
	if err := json.Unmarshal(magi2Caption("  A fox runs through snow. It stops and looks back.  "), &c); err != nil {
		t.Fatal(err)
	}
	if c.Global.Context != "A fox runs through snow." || c.Global.Description != "A fox runs through snow. It stops and looks back." ||
		c.Global.Audio["ambience"] == "" || c.Global.Meta.Duration != 10 || c.Global.Meta.Aspect != "16:9" {
		t.Fatalf("caption %+v", c)
	}
	own := `{"global_layer":{"context":"mine"}}`
	if got := string(magi2Caption(own)); got != own {
		t.Fatalf("a caption JSON must pass through unchanged, got %s", got)
	}
	// JSON without global_layer is a prompt like any other
	if !strings.Contains(string(magi2Caption(`{"a":1}`)), `"description"`) {
		t.Fatal("non-caption JSON was not wrapped")
	}
}

func TestMagi2Checks(t *testing.T) {
	t.Setenv("APS_FAKE_MODELS", "on")
	ok := videoParams{Model: Magi2Model, Kind: "t2v", Width: 1920, Height: 1088, Prompt: "x", DurationSeconds: 4}
	if err := magi2Check(familyJob(nil), ok); err != nil {
		t.Fatalf("landscape t2v refused: %v", err)
	}
	long := ok
	long.DurationSeconds = 30 // always renders 10 s: accepted
	if err := magi2Check(familyJob(nil), long); err != nil {
		t.Fatalf("a long shot is clamped, not refused: %v", err)
	}
	customer := ok
	customer.Delivery = "customer" // no license gate
	if err := magi2Check(familyJob(nil), customer); err != nil {
		t.Fatalf("customer delivery refused: %v", err)
	}
	for name, p := range map[string]videoParams{
		"portrait": {Model: Magi2Model, Kind: "t2v", Width: 1088, Height: 1920},
		"square":   {Model: Magi2Model, Kind: "t2v", Width: 1024, Height: 1024},
		"v2v":      {Model: Magi2Model, Kind: "v2v", Width: 1920, Height: 1088},
		"i2v":      {Model: Magi2Model, Kind: "i2v", Width: 1920, Height: 1088},
	} {
		if err := magi2Check(familyJob(nil), p); kindOf(err) != jobs.KindInvalidInput {
			t.Errorf("%s: want invalid_input, got %v", name, err)
		}
	}
	if err := magi2Check(familyJob(nil), videoParams{Model: Magi2Model, Kind: "portrait", Width: 1088, Height: 1920}); err == nil {
		t.Fatal("bad kind accepted")
	}
	if err := magi2Check(familyJob(nil), videoParams{Model: Magi2Model, Kind: "t2v", Width: 1088, Height: 1920}); !strings.Contains(err.Error(), magi2LandscapeRefuse) {
		t.Fatalf("portrait refusal says %v", err)
	}
	i2v := ok
	i2v.Kind = "i2v"
	if err := magi2Check(familyJob(nil, "first_frame"), i2v); err != nil {
		t.Fatalf("i2v with a first frame refused: %v", err)
	}
}

// Production's 480p / 720p MAGI-2 Preview tiers draw the 540p stage at 12.5 fps and send that rate as the job's fps.
func TestMagi2FractionalFPSDecodes(t *testing.T) {
	t.Setenv("APS_FAKE_MODELS", "on")
	job := familyJob(map[string]any{"render_type": "magi_2_preview", "model": Magi2Model, "kind": "t2v", "width": 896,
		"height": 512, "fps": 12.5, "frames": 125, "duration_seconds": 10, "prompt": "A fox runs through snow."})
	if err := (OSSVideo{}).Check(t.Context(), job, Env{}); err != nil {
		t.Fatalf("a 12.5 fps MAGI-2 job must pass Check: %v", err)
	}
	var p videoParams
	if err := decodeParams(job, &p); err != nil || p.FPS != 12.5 || magi2Preset(p.Height) != "540p" {
		t.Fatalf("decoded %+v (%v)", p, err)
	}
}

func TestMagi2Argv(t *testing.T) {
	t.Setenv("ACT3_MAGI2_WSL_DISTRO", "")
	t.Setenv("ACT3_MAGI2_HOME", "")
	seed := int64(7)
	p := videoParams{Model: Magi2Model, Kind: "i2v", Width: 1920, Height: 1088, Seed: &seed}
	got := strings.Join(magi2Argv(p, `C:\r\work`, `C:\r\work\prompt.json`, `C:\r\inputs\first_frame.png`, `C:\r\out\output.mp4`, true), " ")
	want := "wsl.exe -d Ubuntu-24.04 -u act3 -- bash /home/act3/act3_render/magi_2_preview/run_magi2.sh" +
		" --home /home/act3/act3_render/magi_2_preview --work /mnt/c/r/work --resolution 1080p --seed 7 --steps 100" +
		" --prompt-file /mnt/c/r/work/prompt.json --image /mnt/c/r/inputs/first_frame.png --output /mnt/c/r/out/output.mp4"
	if got != want {
		t.Fatalf("argv\n got %s\nwant %s", got, want)
	}
	t.Setenv("ACT3_MAGI2_HOME", "/opt/magi")
	steps := 32
	p = videoParams{Model: Magi2Model, Kind: "t2v", Width: 896, Height: 512, Steps: &steps}
	got = strings.Join(magi2Argv(p, "/r/work", "/r/work/prompt.json", "/r/in.png", "/r/out.mp4", false), " ")
	want = "bash /opt/magi/run_magi2.sh --home /opt/magi --work /r/work --resolution 540p --seed 42 --steps 32 --prompt-file /r/work/prompt.json --output /r/out.mp4"
	if got != want {
		t.Fatalf("linux argv\n got %s\nwant %s", got, want)
	}
}

func TestMagi2TaskWritesCaptionAndProfile(t *testing.T) {
	dir := t.TempDir()
	out := filepath.Join(dir, "out", "output.mp4")
	task, err := magi2Task(videoParams{Model: Magi2Model, Kind: "t2v", Width: 1920, Height: 1088, Prompt: "A boat."}, "", out)
	if err != nil {
		t.Fatal(err)
	}
	if task.Cancel != ProfileMagi2 || ProfileMagi2.Grace != time.Minute || !ProfileMagi2.GPU || task.ExpectFrames != 249 {
		t.Fatalf("task %+v", task)
	}
	b, err := os.ReadFile(filepath.Join(dir, "work", "prompt.json"))
	if err != nil || !strings.Contains(string(b), `"A boat."`) {
		t.Fatalf("prompt.json %s %v", b, err)
	}
	if _, ok := profileByName("magi_2_preview"); !ok {
		t.Fatal("profile not listed")
	}
}

func TestMagi2RunTimeoutFloor(t *testing.T) {
	if RunTimeoutFloor("act3.video_gen_open_source", json.RawMessage(`{"model":"magi-2-preview"}`)) != 6*time.Hour {
		t.Fatal("magi floor")
	}
	if RunTimeoutFloor("act3.video_gen_open_source", json.RawMessage(`{"model":"ltx-2.5"}`)) != 0 ||
		RunTimeoutFloor("act3.upscale_open_source", json.RawMessage(`{"model":"magi-2-preview"}`)) != 0 ||
		RunTimeoutFloor("act3.video_gen_open_source", nil) != 0 {
		t.Fatal("floor for others")
	}
}
