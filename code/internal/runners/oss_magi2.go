package runners

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/ACT3ai/ai_processing_server/internal/jobs"
)

// MAGI-2 Preview (model "magi-2-preview") for act3.video_gen_open_source: Sand AI's open-weight MAGI-2 Preview (~114B
// MoE, video + audio in one pass, Apache 2.0) through the community low-memory fork MAGI-2-preview-lowmem, on B5090
// (RTX 5090, Windows) inside WSL2 Ubuntu. Admin only (production gates who may queue it). NOT the cloud MAGI-2.
//
// The model makes 10 s clips only: 1080p = 1920x1088 @ 25 fps, 249 frames (preview 540p + refiner); 540p = 896x512 @
// 12.5 fps, 125 frames; 272p = 448x256 (smoke tests). Landscape only on our servers (portrait is uncalibrated).
// The runner writes the structured caption (prompt.json) into the work dir and calls the install's wrapper:
//
//	wsl.exe -d <distro> -u act3 -- bash <home>/run_magi2.sh --home <home> --work <dir> --resolution <p> --seed N
//	        --steps N --prompt-file <prompt.json> [--image <img>] --output <out.mp4>
//
// (on Linux the same `bash <home>/run_magi2.sh …` with plain paths). The wrapper (installed by the Ansible role
// act3_magi2_onprem, ~/BGit/all/film/devops/deploy/ansible/roles/act3_magi2_onprem/files/run_magi2.sh) exports the
// memory profile (experts in RAM when WSL has ~96 GiB, else streamed from SSD), prints ACT3_PROGRESS <pct>, ends a
// failure with "ACT3_ERROR <kind>: <sentence>", and watches <work>/cancel (killing the Linux process group) because
// killing wsl.exe does not reliably stop the process inside.
//
// Spec: ~/BGit/all/film/pm/subp/video_gen_ai/sand/5090_magi_2/5090_magi_2.mdx §9.4, §12, §14, §18.
const (
	Magi2Model           = "magi-2-preview"
	magi2Seconds         = 10.0
	magi2DefaultSteps    = 100
	magi2MaxSteps        = 200
	magi2DefaultDistro   = "Ubuntu-24.04"
	magi2DefaultHome     = "/home/act3/act3_render/magi_2_preview"
	magi2RunTimeout      = 6 * time.Hour
	magi2MinOutputBytes  = 100 << 10
	magi2LandscapeRefuse = "MAGI-2 Preview renders landscape (16:9) only on our servers"
)

// magi2Distro / magi2Home: the WSL distro and the install's home INSIDE Linux.
func magi2Distro() string {
	if d := os.Getenv("ACT3_MAGI2_WSL_DISTRO"); d != "" {
		return d
	}
	return magi2DefaultDistro
}

func magi2Home() string {
	if h := os.Getenv("ACT3_MAGI2_HOME"); h != "" {
		return h
	}
	return magi2DefaultHome
}

// magi2UsesWSL: on Windows the model runs inside WSL2; elsewhere (a Linux render server) directly.
var magi2UsesWSL = func() bool { return runtime.GOOS == "windows" }

// wslPath turns a Windows path into the path WSL sees it at: C:\Users\x → /mnt/c/Users/x. A path that is not a
// drive path (already POSIX) is returned with its separators turned to '/'.
func wslPath(win string) string {
	p := strings.ReplaceAll(win, `\`, "/")
	if len(p) >= 2 && p[1] == ':' {
		drive := strings.ToLower(p[:1])
		rest := strings.TrimPrefix(p[2:], "/")
		if rest == "" {
			return "/mnt/" + drive
		}
		return "/mnt/" + drive + "/" + rest
	}
	return p
}

// magi2Preset: the fork's resolution preset from the job's height (production frames 1920x1088 or 896x512).
func magi2Preset(height int) string {
	switch {
	case height <= 300:
		return "272p"
	case height <= 600:
		return "540p"
	}
	return "1080p"
}

// magi2Frames: what the preset delivers (the output check), 10 s whatever the job asked.
func magi2Frames(preset string) int {
	if preset == "1080p" {
		return 249
	}
	return 125
}

func magi2Check(job *jobs.Job, p videoParams) error {
	if p.Kind != "t2v" && p.Kind != "i2v" {
		return jobs.Errf(jobs.KindInvalidInput, "MAGI-2 Preview makes video from text or a first frame, not %q", p.Kind)
	}
	if p.Width <= p.Height {
		return jobs.Errf(jobs.KindInvalidInput, "%s; this job is %dx%d", magi2LandscapeRefuse, p.Width, p.Height)
	}
	if p.Steps != nil && (*p.Steps < 1 || *p.Steps > magi2MaxSteps) {
		return jobs.Errf(jobs.KindInvalidInput, "%d steps is outside 1..%d", *p.Steps, magi2MaxSteps)
	}
	if p.Kind == "i2v" && !hasInput(job, "first_frame") {
		return jobs.Errf(jobs.KindInvalidInput, "an i2v job needs the input \"first_frame\"")
	}
	if FakeModels() {
		return nil
	}
	if accelerator() != "cuda" && !magi2UsesWSL() {
		return jobs.Errf(jobs.KindInfra, "MAGI-2 Preview runs on CUDA only")
	}
	return nil
}

// magi2InstallProblem: the install wrote install.json after its verify; without it the model is not installed.
var magi2InstallProblem = func() string {
	home := magi2Home()
	f := home + "/install.json"
	if magi2UsesWSL() {
		cmd := exec.Command("wsl.exe", "-d", magi2Distro(), "-u", "act3", "--", "test", "-f", f)
		hideWindow(cmd)
		if err := cmd.Run(); err != nil {
			return fmt.Sprintf("MAGI-2 Preview is not installed on this server: %s missing in WSL distro %s (%v) "+
				"(install: ~/BGit/all/film/devops/deploy/ansible/roles/act3_magi2_onprem/files/install_magi2.sh)", f, magi2Distro(), err)
		}
		return ""
	}
	if !fileAtLeast(f, 2) {
		return fmt.Sprintf("MAGI-2 Preview is not installed on this server: missing %s "+
			"(install: ~/BGit/all/film/devops/deploy/ansible/roles/act3_magi2_onprem/files/install_magi2_linux.sh)", f)
	}
	return ""
}

// magi2Caption is the structured caption the model reads (the fork's prompts/fox_structured.json schema): a plain
// prompt is wrapped (MAGI-2 Preview gives near-silent audio for a one-line prompt), a caption JSON that already has
// global_layer passes through unchanged.
func magi2Caption(prompt string) []byte {
	prompt = strings.TrimSpace(prompt)
	var probe map[string]json.RawMessage
	if json.Unmarshal([]byte(prompt), &probe) == nil {
		if _, ok := probe["global_layer"]; ok {
			return []byte(prompt)
		}
	}
	caption := map[string]any{
		"global_layer": map[string]any{
			"context":        firstSentence(prompt),
			"description":    prompt,
			"audio_baseline": map[string]any{"ambience": "natural room tone of the setting"},
			"video_metadata": map[string]any{"duration": magi2Seconds, "aspect_ratio": "16:9"},
		},
	}
	b, _ := json.MarshalIndent(caption, "", "  ")
	return b
}

func firstSentence(s string) string {
	s = strings.TrimSpace(s)
	for i, r := range s {
		if (r == '.' || r == '!' || r == '?' || r == '\n') && i > 0 {
			return strings.TrimSpace(s[:i+1])
		}
	}
	return s
}

// magi2Argv: the wrapper call. path turns a run-directory path into the path the wrapper sees (wslPath on Windows).
func magi2Argv(p videoParams, work, promptFile, image, out string, wsl bool) []string {
	path := func(s string) string { return s }
	if wsl {
		path = wslPath
	}
	steps := magi2DefaultSteps
	if p.Steps != nil && *p.Steps > 0 {
		steps = *p.Steps
	}
	seed := int64(42)
	if p.Seed != nil && *p.Seed >= 0 {
		seed = *p.Seed
	}
	home := magi2Home()
	args := []string{
		"bash", home + "/run_magi2.sh",
		"--home", home,
		"--work", path(work),
		"--resolution", magi2Preset(p.Height),
		"--seed", fmt.Sprint(seed),
		"--steps", fmt.Sprint(steps),
		"--prompt-file", path(promptFile),
	}
	if p.Kind == "i2v" && image != "" {
		args = append(args, "--image", path(image))
	}
	args = append(args, "--output", path(out))
	if wsl {
		return append([]string{"wsl.exe", "-d", magi2Distro(), "-u", "act3", "--"}, args...)
	}
	return args
}

func magi2Task(p videoParams, image, out string) (detachedTask, error) {
	work := filepath.Join(filepath.Dir(filepath.Dir(out)), "work")
	if err := os.MkdirAll(work, 0o700); err != nil {
		return detachedTask{}, jobs.Wrap(jobs.KindInfra, err, "create the work dir")
	}
	promptFile := filepath.Join(work, "prompt.json")
	if err := os.WriteFile(promptFile, magi2Caption(p.Prompt), 0o600); err != nil {
		return detachedTask{}, jobs.Wrap(jobs.KindInfra, err, "write the caption file")
	}
	preset := magi2Preset(p.Height)
	return detachedTask{
		Argv:         magi2Argv(p, work, promptFile, image, out, magi2UsesWSL()),
		Dir:          work,
		Env:          []string{"PYTHONUNBUFFERED=1"},
		Output:       out,
		ExpectFrames: magi2Frames(preset),
		Cancel:       ProfileMagi2,
	}, nil
}

// magi2StopInside kills the render inside WSL after a cancel's grace: killing wsl.exe does not reliably stop the
// Linux process holding the GPU. Called from the cancel path for the magi_2_preview profile (cancel.go).
func magi2StopInside() {
	if !magi2UsesWSL() {
		return
	}
	cmd := exec.Command("wsl.exe", "-d", magi2Distro(), "-u", "act3", "--", "pkill", "-f", "inference.pipeline.entry")
	hideWindow(cmd)
	_ = cmd.Run() // exit 1 = nothing left to kill
}

// RunTimeoutFloor: the shortest run timeout a job's model needs. A MAGI-2 Preview clip takes 2.5-3.7 h on the 5090,
// longer than the service's 180 min default, so its jobs get 6 h (the scheduler raises the timeout to this).
func RunTimeoutFloor(service string, params json.RawMessage) time.Duration {
	if service != "act3.video_gen_open_source" || len(params) == 0 {
		return 0
	}
	var p struct {
		Model string `json:"model"`
	}
	if json.Unmarshal(params, &p) == nil && p.Model == Magi2Model {
		return magi2RunTimeout
	}
	return 0
}
