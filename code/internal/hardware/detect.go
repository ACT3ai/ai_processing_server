package hardware

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"
)

const (
	cmdTimeout = 5 * time.Second
	urlTimeout = 2 * time.Second
)

// Options control detection.
type Options struct {
	// WorkDir is the disk whose free space matters most (paths.work_dir). Always probed.
	WorkDir string
	// StateDir is data/git_ignore: run directories (task host inputs, segments, outputs) and code snapshots live
	// there, often on a different disk from WorkDir. Monitor samples both and reports the lower free space (D-026).
	StateDir string
	// EnginePaths overrides where to look for an engine (this_server.yaml `engines:`), name → path or URL.
	EnginePaths map[string]string
	// RunOptIn names the opt-in engines (engineProbe.optIn) this server may EXECUTE to read their version: an
	// opt-in engine is otherwise found by path only and never started. Blender is opt-in (Bryan, 2026-11-19): a
	// server that does not run act3.blender_render must never launch Blender, not even `blender --version`.
	RunOptIn map[string]bool
}

// Detect probes the machine. It never fails as a whole: probe errors are collected in Facts.Errors.
func Detect(ctx context.Context, opts Options) Facts {
	f := Facts{OS: runtime.GOOS, Arch: runtime.GOARCH, Engines: map[string]*Engine{}}
	f.Hostname, _ = os.Hostname()
	f.CPU.LogicalCores = runtime.NumCPU()
	f.CPU.PhysicalCores = runtime.NumCPU()

	detectOS(ctx, &f) // per-OS: CPU model, cores, RAM, GPUs, machine id

	if gpus := detectNvidia(ctx, &f); len(gpus) > 0 {
		// NVIDIA is authoritative for CUDA cards; keep any Apple entry (cannot coexist in practice).
		var keep []GPU
		for _, g := range f.GPUs {
			if g.Vendor != "nvidia" {
				keep = append(keep, g)
			}
		}
		f.GPUs = append(keep, gpus...)
	}

	dir := opts.WorkDir
	if dir == "" {
		dir, _ = os.Getwd()
	}
	if d, err := diskUsage(dir); err == nil {
		f.Disks = append(f.Disks, d)
	} else {
		f.Errors = append(f.Errors, "disk: "+err.Error())
	}

	detectEngines(ctx, &f, opts.EnginePaths, opts.RunOptIn)
	return f
}

func detectNvidia(ctx context.Context, f *Facts) []GPU {
	smi, err := exec.LookPath("nvidia-smi")
	if err != nil {
		return nil
	}
	out, err := run(ctx, smi, "--query-gpu=index,uuid,name,memory.total,driver_version,compute_cap",
		"--format=csv,noheader,nounits")
	if err != nil {
		f.Errors = append(f.Errors, "nvidia-smi: "+err.Error())
		return nil
	}
	return ParseNvidiaSMI(out)
}

// engineProbe describes how to find one engine and read its version (spec §7.2).
type engineProbe struct {
	name     string
	binaries []string
	extra    map[string][]string // GOOS → common install paths
	args     []string
	url      string // HTTP engines: health URL
	// noRun: found by path only, never executed (the openai-whisper CLI takes ~10 s to print its help, past the
	// probe timeout); its version reads "unknown"
	noRun bool
	// optIn: found by path only (version "unknown") unless Options.RunOptIn names it; only then executed
	optIn bool
	// ollama: found by HTTP (GET /api/version) on loopback, at the override, OLLAMA_HOST, then 11434 and 19391 (BMS)
	ollama bool
	// candidates: more places to look, computed at probe time (environment variables, version-named cache folders),
	// tried after the this_server.yaml override and before PATH
	candidates func() []string
}

var engineProbes = []engineProbe{
	{name: "ffmpeg", binaries: []string{"ffmpeg"}, args: []string{"-version"}},
	{name: "ffprobe", binaries: []string{"ffprobe"}, args: []string{"-version"}},
	{name: "blender", binaries: []string{"blender"}, args: []string{"--version"}, optIn: true, extra: map[string][]string{
		"darwin":  {"/Applications/Blender.app/Contents/MacOS/Blender"},
		"windows": {`C:\Program Files\Blender Foundation\Blender 4.5\blender.exe`, `C:\Program Files\Blender Foundation\Blender 4.2\blender.exe`},
	}},
	{name: "python", binaries: []string{"python3", "python"}, args: []string{"--version"}},
	{name: "docker", binaries: []string{"docker"}, args: []string{"--version"}},
	// openai-whisper's CLI (act3.transcription / wtc.transcription, runners/whisper.go); pip --user installs land in
	// ~/.local/bin, which a launchd/systemd service PATH often lacks
	{name: "whisper", binaries: []string{"whisper"}, noRun: true, extra: map[string][]string{
		"darwin": {"~/.local/bin/whisper", "/opt/homebrew/bin/whisper"},
		"linux":  {"~/.local/bin/whisper", "/usr/local/bin/whisper"},
	}},
	// act3.layers_render (runners/layers_render.go): the two Rust render tasks from ~/BGit/all/film/code/render_tasks
	// (cargo build --release --workspace; act3-motion-join too), Node for its HTML runner, and a headless Chromium. The motion binaries run
	// `--version` only when act3.layers_render is enabled (opt-in); Chromium is never started by a probe.
	{name: "act3_motion_video", binaries: []string{"act3-motion-video"}, args: []string{"--version"}, optIn: true,
		candidates: func() []string { return MotionBinCandidates("act3-motion-video") }},
	{name: "act3_motion_audio", binaries: []string{"act3-motion-audio"}, args: []string{"--version"}, optIn: true,
		candidates: func() []string { return MotionBinCandidates("act3-motion-audio") }},
	// the third render task, the join of picture and sound (mode join); optional: the whole-shot job joins by itself
	{name: "act3_motion_join", binaries: []string{"act3-motion-join"}, args: []string{"--version"}, optIn: true,
		candidates: func() []string { return MotionBinCandidates("act3-motion-join") }},
	// the output check (mode verify, motion.mdx §74); optional like the join
	{name: "act3_motion_verify", binaries: []string{"act3-motion-verify"}, args: []string{"--version"}, optIn: true,
		candidates: func() []string { return MotionBinCandidates("act3-motion-verify") }},
	// act3.avif_backfill (runners/avif_backfill.go): the AVIF back-fill render task act3-avif-backfill, built beside the
	// motion binaries (render_tasks/avif_backfill); runs `--version` only when act3.avif_backfill is enabled (opt-in)
	{name: "act3_avif_backfill", binaries: []string{"act3-avif-backfill"}, args: []string{"--version"}, optIn: true,
		candidates: func() []string { return MotionBinCandidates("act3-avif-backfill") }},
	{name: "node", binaries: []string{"node"}, args: []string{"--version"}, extra: map[string][]string{
		"darwin": {"/opt/homebrew/bin/node", "/usr/local/bin/node"},
		"linux":  {"/usr/local/bin/node", "/usr/bin/node"},
	}},
	{name: "chromium", noRun: true, candidates: ChromiumCandidates},
	{name: "comfyui", url: "http://127.0.0.1:8188/system_stats"},
	// the local LLM server behind act3.llm_batch (runners/llm_batch.go); see detectOllama for where it is looked for
	{name: "ollama", ollama: true},
}

func detectEngines(ctx context.Context, f *Facts, overrides map[string]string, runOptIn map[string]bool) {
	for _, p := range engineProbes {
		if p.ollama {
			f.Engines[p.name] = detectOllama(ctx, overrides[p.name])
			continue
		}
		if p.url != "" {
			u := p.url
			if o := overrides[p.name]; o != "" {
				u = strings.TrimRight(o, "/") + "/system_stats"
			}
			f.Engines[p.name] = probeURL(ctx, u)
			continue
		}
		path := findBinary(p, overrides[p.name])
		if path == "" {
			f.Engines[p.name] = nil
			continue
		}
		if p.noRun || (p.optIn && !runOptIn[p.name]) {
			f.Engines[p.name] = &Engine{Path: path, Version: "unknown"}
			continue
		}
		out, err := run(ctx, path, p.args...)
		if err != nil {
			f.Errors = append(f.Errors, fmt.Sprintf("%s --version: %v", p.name, err))
			f.Engines[p.name] = nil
			continue
		}
		f.Engines[p.name] = &Engine{Path: path, Version: ParseVersion(out)}
		if p.name == "ffmpeg" {
			if enc, err := run(ctx, path, "-hide_banner", "-encoders"); err == nil {
				addEncoders(f, ParseEncoders(enc))
			}
		}
	}
}

func addEncoders(f *Facts, enc []string) {
	for i := range f.GPUs {
		for _, e := range enc {
			v := f.GPUs[i].Vendor
			if (v == "nvidia" && strings.Contains(e, "nvenc")) || (v == "apple" && strings.Contains(e, "videotoolbox")) ||
				(v == "intel" && strings.Contains(e, "qsv")) || (v == "amd" && strings.Contains(e, "amf")) {
				f.GPUs[i].Encoders = append(f.GPUs[i].Encoders, e)
			}
		}
	}
}

func findBinary(p engineProbe, override string) string {
	if override != "" {
		if _, err := os.Stat(expandHome(override)); err == nil {
			return expandHome(override)
		}
	}
	if p.candidates != nil {
		for _, c := range p.candidates() {
			if st, err := os.Stat(expandHome(c)); err == nil && !st.IsDir() {
				return expandHome(c)
			}
		}
	}
	for _, b := range p.binaries {
		if path, err := exec.LookPath(b); err == nil {
			return path
		}
	}
	for _, c := range p.extra[runtime.GOOS] {
		if _, err := os.Stat(expandHome(c)); err == nil {
			return expandHome(c)
		}
	}
	return ""
}

// OllamaCandidates is where detectOllama looks, in order: the this_server.yaml override, OLLAMA_HOST (0.0.0.0 read as
// loopback), the stock port, then 19391 (BMS: OpenClaw's Ollama since 2026-10, servers/Bryan_Mac_Studio/server.yaml).
func OllamaCandidates(override, ollamaHost string) []string {
	var out []string
	add := func(u string) {
		u = strings.TrimRight(strings.TrimSpace(u), "/")
		if u == "" {
			return
		}
		if !strings.Contains(u, "://") {
			u = "http://" + u
		}
		u = strings.Replace(u, "0.0.0.0", "127.0.0.1", 1)
		for _, o := range out {
			if o == u {
				return
			}
		}
		out = append(out, u)
	}
	add(override)
	add(ollamaHost)
	add("http://127.0.0.1:11434")
	add("http://127.0.0.1:19391")
	return out
}

// detectOllama returns the first candidate whose /api/version answers, with its version; nil when none does.
func detectOllama(ctx context.Context, override string) *Engine {
	for _, base := range OllamaCandidates(override, os.Getenv("OLLAMA_HOST")) {
		c, cancel := context.WithTimeout(ctx, urlTimeout)
		req, err := http.NewRequestWithContext(c, http.MethodGet, base+"/api/version", nil)
		if err != nil {
			cancel()
			continue
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			cancel()
			continue
		}
		var v struct {
			Version string `json:"version"`
		}
		ok := resp.StatusCode == http.StatusOK && json.NewDecoder(resp.Body).Decode(&v) == nil
		resp.Body.Close()
		cancel()
		if ok {
			if v.Version == "" {
				v.Version = "unknown"
			}
			return &Engine{URL: base, Version: v.Version}
		}
	}
	return nil
}

func probeURL(ctx context.Context, u string) *Engine {
	ctx, cancel := context.WithTimeout(ctx, urlTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil
	}
	return &Engine{URL: strings.TrimSuffix(u, "/system_stats"), Version: "unknown"}
}

// slowCmdTimeout is for probes that are slow on a loaded machine: system_profiler takes about 1 s idle and over 5 s
// on a busy Mac (load 24 on 2026-10-27), and a GPU missed at startup stays missed, turning off every GPU service.
var slowCmdTimeout = 30 * time.Second

// run executes a probe command with a timeout and empty stdin, returning combined output.
func run(ctx context.Context, name string, args ...string) (string, error) {
	return runFor(ctx, cmdTimeout, name, args...)
}

// runSlow is run with slowCmdTimeout and one retry.
func runSlow(ctx context.Context, name string, args ...string) (string, error) {
	out, err := runFor(ctx, slowCmdTimeout, name, args...)
	if err != nil && ctx.Err() == nil {
		out, err = runFor(ctx, slowCmdTimeout, name, args...)
	}
	return out, err
}

func runFor(ctx context.Context, cmdTimeout time.Duration, name string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, cmdTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	err := cmd.Run()
	if ctx.Err() != nil {
		return out.String(), fmt.Errorf("timed out after %s", cmdTimeout)
	}
	return out.String(), err
}

func expandHome(p string) string {
	if strings.HasPrefix(p, "~/") || p == "~" {
		home, _ := os.UserHomeDir()
		return filepath.Join(home, strings.TrimPrefix(p, "~"))
	}
	return p
}

// MotionBinDirs is where the act3-motion-video / act3-motion-audio binaries are looked for, in order:
// $ACT3_MOTION_BIN_DIR, then the release build of the render_tasks workspace in $ACT3_ALL_REPO (the all checkout the
// render engine and act3-render-update use: D:\repos\all on the 5090 PC), the ~/BGit/all checkout (dev) or the
// ~/repos/all checkout (render servers). this_server.yaml `engines.act3_motion_video` / `act3_motion_audio` override all.
func MotionBinDirs() []string {
	var out []string
	if d := strings.TrimSpace(os.Getenv("ACT3_MOTION_BIN_DIR")); d != "" {
		out = append(out, d)
	}
	if d := strings.TrimSpace(os.Getenv("ACT3_ALL_REPO")); d != "" {
		out = append(out, filepath.Join(d, "film/code/render_tasks/target/release"))
	}
	return append(out, "~/BGit/all/film/code/render_tasks/target/release", "~/repos/all/film/code/render_tasks/target/release")
}

// MotionBinCandidates is MotionBinDirs joined with one binary name (".exe" on Windows).
func MotionBinCandidates(name string) []string {
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	var out []string
	for _, d := range MotionBinDirs() {
		out = append(out, filepath.Join(d, name))
	}
	return out
}

// ChromiumCandidates is where act3-motion-video's HTML runner finds a Chromium (render_tasks motion_video/src/html.rs
// find_chrome, same order): $ACT3_CHROMIUM, Playwright's headless shell (newest first), then a system Chromium/Chrome.
func ChromiumCandidates() []string {
	var out []string
	if p := strings.TrimSpace(os.Getenv("ACT3_CHROMIUM")); p != "" {
		out = append(out, p)
	}
	home, _ := os.UserHomeDir()
	subs := []string{"chrome-headless-shell-mac-arm64/chrome-headless-shell", "chrome-headless-shell-mac-x64/chrome-headless-shell",
		"chrome-headless-shell-linux64/chrome-headless-shell", "chrome-linux/headless_shell",
		"chrome-headless-shell-win64/chrome-headless-shell.exe", "chrome-win/headless_shell.exe"}
	caches := []string{}
	if p := strings.TrimSpace(os.Getenv("PLAYWRIGHT_BROWSERS_PATH")); p != "" && p != "0" {
		caches = append(caches, p)
	}
	caches = append(caches, filepath.Join(home, "Library/Caches/ms-playwright"), filepath.Join(home, ".cache/ms-playwright"))
	if l := os.Getenv("LOCALAPPDATA"); l != "" { // Windows (the 5090 PC, motion.mdx §41.5)
		caches = append(caches, filepath.Join(l, "ms-playwright"))
	}
	for _, cache := range caches {
		dirs, _ := filepath.Glob(filepath.Join(cache, "chromium_headless_shell-*"))
		sort.Sort(sort.Reverse(sort.StringSlice(dirs)))
		for _, d := range dirs {
			for _, s := range subs {
				out = append(out, filepath.Join(d, s))
			}
		}
	}
	out = append(out, "/usr/bin/chromium", "/usr/bin/chromium-browser", "/Applications/Chromium.app/Contents/MacOS/Chromium",
		"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome")
	for _, w := range [][2]string{{"ProgramFiles", "Google/Chrome/Application/chrome.exe"}, {"ProgramFiles(x86)", "Google/Chrome/Application/chrome.exe"},
		{"LOCALAPPDATA", "Google/Chrome/Application/chrome.exe"}, {"ProgramFiles(x86)", "Microsoft/Edge/Application/msedge.exe"},
		{"ProgramFiles", "Microsoft/Edge/Application/msedge.exe"}} {
		if root := os.Getenv(w[0]); root != "" {
			out = append(out, filepath.Join(root, w[1]))
		}
	}
	return out
}
