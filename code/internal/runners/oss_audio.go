package runners

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"time"

	"github.com/ACT3ai/ai_processing_server/internal/jobs"
)

// OSSAudio is the runner behind act3.audio_gen_open_source: ACT3's open-source Gen AI audio (voice, SFX, voice training)
// on our own render servers. Spec: ~/BGit/all/film/pm/subp/audio/gen_ai_audio/open_source/audio_gen_ai_open_source.mdx
// §21 (task types, properties, outputs), §22 (this service and runner), §68.2 (the worker contract).
//
// It does no audio work itself. Each machine runs one RESIDENT worker (`act3-oss-audio`, Python FastAPI, home
// ~/act3_render/oss_audio/, installed by the Ansible role act3_audio_oss) that keeps the models warm; this runner talks
// to it over loopback HTTP:
//
//	GET    /v1/health          → {ok, version, installed:[{id,revision,licence}], loaded_models, device, vram_free_gb}
//	POST   /v1/jobs            {jobId, taskType, properties, inputs:{name:absPath}, outputDir} → 202 {jobId} (idempotent)
//	GET    /v1/jobs/{jobId}    → {state, stage, progress, outputs:[{kind,path,sampleRate,channels,durationMs,seed,
//	                              nativeSampleRate?,bandExtended?,bandExtender?,nativePath?}], qc,
//	                              model, modelRevision, gpuSeconds, error:{kind,message}|null}
//	DELETE /v1/jobs/{jobId}    → cancel the request (the model stays loaded)
//
// Worker URL: $ACT3_OSS_AUDIO_URL (loopback only), else http://127.0.0.1:$ACT3_OSS_AUDIO_PORT (default 5310).
// Worker home: $ACT3_OSS_AUDIO_HOME, else ~/act3_render/oss_audio (installed.json lives there).
//
// The envelope (fixed by the ACT3 render server's internal web app):
//   - params: {render_type, task_type: oss_audio_voice|oss_audio_sfx|oss_audio_train, model, properties:{§21.3}, kind,
//     quality, ...}; other keys are ignored.
//   - staged inputs by name: any of reference_audio, source_audio, video (every staged input is passed on).
//
// Outputs: audio_1 … audio_n (audio/wav, RIFF/WAVE checked) and json (application/json, schema act3.oss_audio_result.v1,
// see OSSAudioResult); Result.Data is the same object.
//
// Restarts: the worker job id is the APS job id and POST is idempotent, so Run is idempotent per job (Reattachable):
// a controller that stops (not a cancel) leaves the worker job running, and the next controller re-adopts the claim,
// re-POSTs and collects. For that reason the worker writes into its own per-job directory under the worker home
// (<home>/jobs/<jobId>/out), not into the APS work dir, which a restart deletes; the runner copies the files into
// env.OutDir and removes that directory.
type OSSAudio struct{}

// ProfileOSSAudio: a cancel only drops the worker's request (DELETE /v1/jobs/{id}); the resident worker keeps its models
// loaded, so no GPU release is awaited (spec §22).
var ProfileOSSAudio = CancelProfile{Name: "oss_audio", Grace: 10 * time.Second}

// OSSAudioTaskTypes are the render task types of spec §21.1.
var OSSAudioTaskTypes = map[string]bool{"oss_audio_voice": true, "oss_audio_sfx": true, "oss_audio_train": true}

// OSSAudioDefaultPort is the resident worker's port (spec §68.2).
const OSSAudioDefaultPort = "5310"

// ossAudioPoll is how often the runner asks the worker for the job's state (spec §68.2: every 1 s). Tests shorten it.
var ossAudioPoll = time.Second

// ossAudioProgressEvery: a progress line at least this often, even when the worker's number did not move (spec §22).
var ossAudioProgressEvery = 5 * time.Second

// ossAudioWorkerSilence: how long the worker may stop answering during a job before the job fails transient.
var ossAudioWorkerSilence = 60 * time.Second

// ossAudioDenied are the excluded models of spec §12 / §22 (non-commercial, research-only, GPL or no licence), matched
// as substrings of the normalised model id (lower case, letters and digits only). The owner's models.deny fence in
// this_server.yaml is per machine and owner-edited, so the list is compiled in: no machine can run these by mistake.
var ossAudioDenied = []struct{ token, name string }{
	{"f5tts", "F5-TTS"}, {"e2tts", "E2-TTS"}, {"xtts", "XTTS-v2 (Coqui)"}, {"coqui", "Coqui"},
	{"mmaudio", "MMAudio"}, {"fishs1", "Fish S1"}, {"fishs2", "Fish S2"}, {"fishspeech", "Fish Speech"},
	{"fishaudio", "Fish Audio"}, {"openaudios1", "Fish OpenAudio S1"}, {"omnivoice", "OmniVoice"},
	{"sparktts", "Spark-TTS"}, {"llasa", "Llasa"}, {"maskgct", "MaskGCT"}, {"audiox", "AudioX"},
	{"thinksound", "ThinkSound"}, {"prismaudio", "PrismAudio"}, {"woosh", "Woosh"}, {"tangoflux", "TangoFlux"},
	{"audioldm", "AudioLDM2"}, {"audiogen", "AudioGen"}, {"magnet", "MAGNeT"}, {"seedvc", "Seed-VC"},
	{"vibevoice", "VibeVoice"}, {"tokan", "TokAN"}, {"dlman", "DLM-AN"}, {"fireredtts", "FireRedTTS3"},
	{"stepaudio", "Step-Audio-EditX"}, {"voxtral", "Voxtral TTS"}, {"breezetts", "Breeze TTS"},
}

var nonAlnum = regexp.MustCompile(`[^a-z0-9]+`)

// OSSAudioDenied reports whether a model id is excluded by licence, and which model it matched.
func OSSAudioDenied(model string) (bool, string) {
	n := nonAlnum.ReplaceAllString(strings.ToLower(model), "")
	for _, d := range ossAudioDenied {
		if strings.Contains(n, d.token) {
			return true, d.name
		}
	}
	return false, ""
}

func (OSSAudio) Name() string { return "oss_audio" }

// Reattachable: Run is idempotent per job id (the worker dedupes POST by jobId and keeps finished outputs in its own
// directory until the runner collects them), so a restart re-adopts the job instead of requeueing it.
func (OSSAudio) Reattachable() bool { return true }

type ossAudioParams struct {
	TaskType   string          `json:"task_type"`
	RenderType string          `json:"render_type"`
	Model      string          `json:"model"`
	Properties json.RawMessage `json:"properties"`
}

type ossAudioJob struct {
	TaskType   string
	Model      string
	Properties map[string]any
}

func parseOSSAudioParams(job *jobs.Job) (ossAudioJob, error) {
	var p ossAudioParams
	var out ossAudioJob
	if len(job.Payload.Params) == 0 {
		return out, jobs.Errf(jobs.KindInvalidInput, "open-source audio needs params {task_type, model, properties}")
	}
	if err := decodeParams(job, &p); err != nil {
		return out, err
	}
	out.TaskType = p.TaskType
	if out.TaskType == "" {
		out.TaskType = p.RenderType
	}
	if !OSSAudioTaskTypes[out.TaskType] {
		return out, jobs.Errf(jobs.KindInvalidInput, "task_type %q is not one of oss_audio_voice, oss_audio_sfx, oss_audio_train", out.TaskType)
	}
	if p.RenderType != "" && p.TaskType != "" && p.RenderType != p.TaskType {
		return out, jobs.Errf(jobs.KindInvalidInput, "render_type %q disagrees with task_type %q", p.RenderType, p.TaskType)
	}
	if len(p.Properties) == 0 || string(p.Properties) == "null" {
		return out, jobs.Errf(jobs.KindInvalidInput, "params.properties is missing")
	}
	if err := json.Unmarshal(p.Properties, &out.Properties); err != nil || out.Properties == nil {
		return out, jobs.Errf(jobs.KindInvalidInput, "params.properties must be a JSON object")
	}
	pm, _ := out.Properties["model"].(string)
	pm, top := strings.TrimSpace(pm), strings.TrimSpace(p.Model)
	switch {
	case pm != "" && top != "" && pm != top:
		return out, jobs.Errf(jobs.KindInvalidInput, "properties.model %q disagrees with params.model %q", pm, top)
	case pm != "":
		out.Model = pm
	default:
		out.Model = top
	}
	if out.Model == "" {
		return out, jobs.Errf(jobs.KindInvalidInput, "no model: set properties.model (or params.model)")
	}
	if bad, name := OSSAudioDenied(out.Model); bad {
		return out, jobs.Errf(jobs.KindInvalidInput, "model %s is excluded (licence: %s, audio_gen_ai_open_source.mdx §12)", out.Model, name)
	}
	out.Properties["model"] = out.Model
	return out, nil
}

// ossAudioWorkerURL is the resident worker's base URL; it must be this machine's loopback.
func ossAudioWorkerURL() (string, error) {
	raw := strings.TrimRight(strings.TrimSpace(os.Getenv("ACT3_OSS_AUDIO_URL")), "/")
	if raw == "" {
		port := strings.TrimSpace(os.Getenv("ACT3_OSS_AUDIO_PORT"))
		if port == "" {
			port = OSSAudioDefaultPort
		}
		raw = "http://127.0.0.1:" + port
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", jobs.Errf(jobs.KindInfra, "ACT3_OSS_AUDIO_URL %q is not an http(s) URL", raw)
	}
	if h := u.Hostname(); h != "127.0.0.1" && h != "localhost" && h != "::1" {
		return "", jobs.Errf(jobs.KindInfra, "the open-source audio worker must be on loopback (127.0.0.1, localhost or ::1), got %q", h)
	}
	return raw, nil
}

// ossAudioUsesWSL: on Windows the resident worker runs inside WSL2 (B5090), so every path crossing the HTTP API is
// turned into the path WSL sees (C:\x → /mnt/c/x) on the way in and back on the way out. Before 2026-12-14 Windows paths
// went in as they were and the worker refused every job ("inputs.reference_audio must be an absolute path").
// ACT3_OSS_AUDIO_WSL=0|1 overrides the guess (a native Windows worker, a test).
var ossAudioUsesWSL = func() bool {
	switch strings.TrimSpace(os.Getenv("ACT3_OSS_AUDIO_WSL")) {
	case "1", "true", "yes":
		return true
	case "0", "false", "no":
		return false
	}
	return runtime.GOOS == "windows"
}

// ossAudioWorkerPath: a path on this machine as the worker sees it.
func ossAudioWorkerPath(p string) string {
	if !ossAudioUsesWSL() {
		return p
	}
	return wslPath(p)
}

// ossAudioHostPath: a path the worker reported, as this machine sees it (/mnt/d/x → D:\x under WSL). A WSL-only path
// (/home/...) is returned as it is: the caller's Stat then reports the file gone.
func ossAudioHostPath(p string) string {
	if !ossAudioUsesWSL() || !strings.HasPrefix(p, "/mnt/") || len(p) < 6 {
		return p
	}
	rest := p[len("/mnt/"):]
	drive, tail, _ := strings.Cut(rest, "/")
	if len(drive) != 1 {
		return p
	}
	return strings.ToUpper(drive) + `:\` + strings.ReplaceAll(tail, "/", `\`)
}

// OSSAudioHome is the resident worker's home: $ACT3_OSS_AUDIO_HOME, else ~/act3_render/oss_audio.
func OSSAudioHome() string {
	if h := strings.TrimSpace(os.Getenv("ACT3_OSS_AUDIO_HOME")); h != "" {
		return h
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, "act3_render", "oss_audio")
}

// ---- worker wire types (spec §68.2) ----

type ossAudioInstalled struct {
	ID       string `json:"id"`
	Revision string `json:"revision"`
	Licence  string `json:"licence"`
}

type ossAudioHealth struct {
	OK           bool                `json:"ok"`
	Version      string              `json:"version"`
	Installed    []ossAudioInstalled `json:"installed"`
	LoadedModels []string            `json:"loaded_models"`
	Device       string              `json:"device"`
	VRAMFreeGB   *float64            `json:"vram_free_gb"`
}

type ossAudioWorkerOutput struct {
	Kind       string `json:"kind"`
	Path       string `json:"path"`
	SampleRate int    `json:"sampleRate"`
	Channels   int    `json:"channels"`
	DurationMs int64  `json:"durationMs"`
	Seed       *int64 `json:"seed"`
	// The model's own rate and the band extension the worker did (a 24 kHz model's take lifted to a 48 kHz band by
	// AP-BWE; ACT3ai/all #1071, spec audio_gen_ai_open_source.mdx "24 kHz models: band extension"). Absent from older
	// workers; nativePath = the native-rate original the worker keeps as provenance on this server.
	NativeSampleRate *int    `json:"nativeSampleRate"`
	BandExtended     *bool   `json:"bandExtended"`
	BandExtender     *string `json:"bandExtender"`
	NativePath       string  `json:"nativePath"`
}

type ossAudioWorkerError struct {
	Kind    string `json:"kind"`
	Message string `json:"message"`
}

type ossAudioStatus struct {
	State         string                 `json:"state"`
	Stage         string                 `json:"stage"`
	Progress      float64                `json:"progress"`
	Outputs       []ossAudioWorkerOutput `json:"outputs"`
	QC            json.RawMessage        `json:"qc"`
	Model         string                 `json:"model"`
	ModelRevision *string                `json:"modelRevision"`
	GPUSeconds    *float64               `json:"gpuSeconds"`
	Error         *ossAudioWorkerError   `json:"error"`
}

// OSSAudioResultOutput is one audio output in the json output. The band fields (contract.ts OssAudioResult) are left
// out when the worker did not report them, so production can tell "not extended" from "an older worker".
type OSSAudioResultOutput struct {
	Name             string  `json:"name"`
	SampleRate       int     `json:"sampleRate"`
	Channels         int     `json:"channels"`
	DurationMs       int64   `json:"durationMs"`
	Seed             *int64  `json:"seed"`
	NativeSampleRate *int    `json:"nativeSampleRate,omitempty"`
	BandExtended     *bool   `json:"bandExtended,omitempty"`
	BandExtender     *string `json:"bandExtender,omitempty"`
	NativePath       string  `json:"nativePath,omitempty"`
}

// OSSAudioResult is the `json` output and Result.Data: schema act3.oss_audio_result.v1 (the ACT3 web app reads it).
type OSSAudioResult struct {
	Schema        string                 `json:"schema"`
	JobID         string                 `json:"jobId"`
	TaskType      string                 `json:"taskType"`
	Model         string                 `json:"model"`
	ModelRevision *string                `json:"modelRevision"`
	GPUSeconds    *float64               `json:"gpuSeconds"`
	Device        string                 `json:"device"`
	QC            json.RawMessage        `json:"qc"`
	Outputs       []OSSAudioResultOutput `json:"outputs"`
}

var ossAudioHTTP = &http.Client{Timeout: 30 * time.Second}

// ossAudioCall does one JSON request to the worker. status is the HTTP status (0 when the worker did not answer).
func ossAudioCall(ctx context.Context, method, u string, body, into any) (int, error) {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, rd)
	if err != nil {
		return 0, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := ossAudioHTTP.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode >= 300 {
		return resp.StatusCode, fmt.Errorf("%s %s: HTTP %d: %s", method, u, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if into != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, into); err != nil {
			return resp.StatusCode, fmt.Errorf("%s %s: unreadable answer: %w", method, u, err)
		}
	}
	return resp.StatusCode, nil
}

// ossAudioHealthCheck asks the worker whether it is up; an unreachable or unhealthy worker is infra.
func ossAudioHealthCheck(ctx context.Context, base string) (ossAudioHealth, error) {
	var h ossAudioHealth
	hctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if _, err := ossAudioCall(hctx, http.MethodGet, base+"/v1/health", nil, &h); err != nil {
		return h, jobs.Wrap(jobs.KindInfra, err, "the open-source audio worker (act3-oss-audio) is not answering at "+base+
			" (is the service running? Ansible role act3_audio_oss)")
	}
	if !h.OK {
		return h, jobs.Errf(jobs.KindInfra, "the open-source audio worker at %s reports not ok", base)
	}
	return h, nil
}

// ossAudioInstalledIDs is the set of installed model ids: the worker's health answer plus <home>/installed.json.
func ossAudioInstalledIDs(h ossAudioHealth) map[string]bool {
	ids := map[string]bool{}
	for _, m := range h.Installed {
		ids[m.ID] = true
	}
	if b, err := os.ReadFile(filepath.Join(OSSAudioHome(), "installed.json")); err == nil {
		var list []ossAudioInstalled
		if json.Unmarshal(b, &list) == nil {
			for _, m := range list {
				ids[m.ID] = true
			}
		}
	}
	return ids
}

func ossAudioNotInstalled(model string) error {
	return jobs.Errf(jobs.KindInfra, "model %s is not installed on this server (open-source audio worker; Ansible role act3_audio_oss)", model)
}

func (OSSAudio) Check(ctx context.Context, job *jobs.Job, _ Env) error {
	p, err := parseOSSAudioParams(job)
	if err != nil {
		return err
	}
	base, err := ossAudioWorkerURL()
	if err != nil {
		return err
	}
	booted, _ := ossAudioHoldWSL() // the distro may be stopped (WSL idles it out): boot it and wait for the worker
	h, err := ossAudioHealthWaitingForWSL(ctx, base, booted)
	if err != nil {
		return err
	}
	if !ossAudioInstalledIDs(h)[p.Model] {
		return ossAudioNotInstalled(p.Model)
	}
	return nil
}

// ossAudioWorkerErr maps a worker error kind onto an APS error the ACT3 render server's failKindFrom understands:
// not_installed → infra "… not installed …"; limit → infra "out of memory …"; invalid_input; content_policy;
// transient; fatal (and anything unknown) → internal.
func ossAudioWorkerErr(e *ossAudioWorkerError, model string) error {
	if e == nil {
		return jobs.Errf(jobs.KindInternal, "the open-source audio worker failed the job without saying why")
	}
	msg := strings.TrimSpace(e.Message)
	switch e.Kind {
	case "invalid_input":
		return jobs.Errf(jobs.KindInvalidInput, "%s", msg)
	case "not_installed":
		return jobs.Errf(jobs.KindInfra, "model %s is not installed on this server: %s", model, msg)
	case "limit":
		return jobs.Errf(jobs.KindInfra, "out of memory (GPU/VRAM limit) running %s: %s", model, msg)
	case "content_policy":
		return jobs.Errf(jobs.KindContentPolicy, "%s", msg)
	case "transient":
		return jobs.Errf(jobs.KindTransient, "%s", msg)
	default: // fatal
		return jobs.Errf(jobs.KindInternal, "open-source audio worker (%s): %s", e.Kind, msg)
	}
}

// isRIFFWave reports whether path starts with a RIFF/WAVE header.
func isRIFFWave(path string) bool {
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()
	var hdr [12]byte
	if _, err := io.ReadFull(f, hdr[:]); err != nil {
		return false
	}
	return string(hdr[0:4]) == "RIFF" && string(hdr[8:12]) == "WAVE"
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst+".part", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	return os.Rename(dst+".part", dst)
}

func (OSSAudio) Run(ctx context.Context, job *jobs.Job, env Env, rep Reporter) (*Result, error) {
	p, err := parseOSSAudioParams(job)
	if err != nil {
		return nil, err
	}
	base, err := ossAudioWorkerURL()
	if err != nil {
		return nil, err
	}
	rep.Stage("check")
	booted, herr := ossAudioHoldWSL()
	if herr != nil {
		rep.Log("oss_audio: could not hold the WSL distro open: " + herr.Error())
	}
	h, err := ossAudioHealthWaitingForWSL(ctx, base, booted)
	if err != nil {
		return nil, err
	}
	if !ossAudioInstalledIDs(h)[p.Model] {
		return nil, ossAudioNotInstalled(p.Model)
	}
	inputs := map[string]string{}
	for name, path := range env.Inputs {
		abs, err := filepath.Abs(path)
		if err != nil {
			return nil, jobs.Wrap(jobs.KindInternal, err, "input path "+name)
		}
		inputs[name] = ossAudioWorkerPath(abs)
	}
	workerID := job.ID
	if workerID == "" {
		workerID = job.Payload.JobID
	}
	if workerID == "" {
		return nil, jobs.Errf(jobs.KindInternal, "job has no id")
	}

	// A finished worker job whose files were already collected (a re-run after the upload failed) is posted again
	// under a fresh id once, so the job can still succeed here.
	for attempt := 0; ; attempt++ {
		res, gone, err := ossAudioRunOnce(ctx, base, workerID, p, inputs, h.Device, env, rep)
		if !gone || attempt > 0 {
			return res, err
		}
		workerID = fmt.Sprintf("%s-rerun-%d", job.ID, time.Now().Unix())
		rep.Log("oss_audio: the worker's earlier outputs for this job are gone; running it again as " + workerID)
	}
}

// ossAudioRunOnce posts one worker job and follows it to the end. gone = the worker said done but its files are missing.
func ossAudioRunOnce(ctx context.Context, base, workerID string, p ossAudioJob, inputs map[string]string, device string,
	env Env, rep Reporter) (*Result, bool, error) {
	jobDir := filepath.Join(OSSAudioHome(), "jobs", workerID)
	outDir := filepath.Join(jobDir, "out")
	if err := os.MkdirAll(outDir, 0o700); err != nil {
		return nil, false, jobs.Wrap(jobs.KindInfra, err, "create the worker output directory")
	}
	rep.Stage("submit")
	body := map[string]any{"jobId": workerID, "taskType": p.TaskType, "properties": p.Properties, "inputs": inputs,
		"outputDir": ossAudioWorkerPath(outDir)}
	if code, err := ossAudioCall(ctx, http.MethodPost, base+"/v1/jobs", body, nil); err != nil {
		if ctx.Err() != nil {
			return nil, false, context.Cause(ctx)
		}
		if code == http.StatusBadRequest || code == http.StatusUnprocessableEntity {
			return nil, false, jobs.Wrap(jobs.KindInvalidInput, err, "the open-source audio worker refused the job")
		}
		return nil, false, jobs.Wrap(jobs.KindTransient, err, "could not submit the job to the open-source audio worker")
	}
	rep.Log("oss_audio: worker job " + workerID + " (" + p.TaskType + ", " + p.Model + ")")

	statusURL := base + "/v1/jobs/" + url.PathEscape(workerID)
	var st ossAudioStatus
	lastStage, lastProg, lastSent := "", -1.0, time.Time{}
	lastAnswer := time.Now()
	tick := time.NewTicker(ossAudioPoll)
	defer tick.Stop()
	for {
		_, _ = ossAudioHoldWSL() // a long job keeps the distro up (cheap: renews only past half the tail)
		var cur ossAudioStatus
		_, err := ossAudioCall(ctx, http.MethodGet, statusURL, nil, &cur)
		if ctx.Err() != nil {
			return nil, false, ossAudioStop(ctx, statusURL, rep)
		}
		if err != nil {
			if time.Since(lastAnswer) > ossAudioWorkerSilence {
				return nil, false, jobs.Wrap(jobs.KindTransient, err, "the open-source audio worker stopped answering")
			}
			rep.Log("oss_audio: " + err.Error())
		} else {
			lastAnswer, st = time.Now(), cur
			if st.Stage != "" && st.Stage != lastStage {
				rep.Stage(st.Stage)
				lastStage = st.Stage
			}
			if st.Progress != lastProg || time.Since(lastSent) >= ossAudioProgressEvery {
				rep.Progress(min(max(st.Progress, 0), 1), st.State+" "+st.Stage)
				lastProg, lastSent = st.Progress, time.Now()
			}
			switch st.State {
			case "done":
				res, gone, err := ossAudioCollect(st, workerID, p, device, env, rep)
				if err == nil {
					elog.Ignore("removing the worker's collected job directory", os.RemoveAll(jobDir), "job_id", workerID)
				}
				return res, gone, err
			case "failed":
				return nil, false, ossAudioWorkerErr(st.Error, p.Model)
			case "cancelled":
				return nil, false, jobs.Errf(jobs.KindCancelled, "the open-source audio worker cancelled the job")
			}
		}
		select {
		case <-ctx.Done():
			return nil, false, ossAudioStop(ctx, statusURL, rep)
		case <-tick.C:
		}
	}
}

// ossAudioStop handles the end of ctx. A cancel, a timeout or a shutdown drops the worker's request (DELETE) and waits
// up to the profile's grace for the worker to say so; a controller stopping for a restart leaves the worker job running
// for the next controller to re-adopt.
func ossAudioStop(ctx context.Context, statusURL string, rep Reporter) error {
	cause := context.Cause(ctx)
	if !stopsTheTask(cause) && !strings.Contains(strings.ToLower(fmt.Sprint(cause)), "shutting down") {
		rep.Log("oss_audio: controller stopping: the worker keeps the job and the next controller re-adopts it")
		return cause
	}
	dctx, cancel := context.WithTimeout(context.Background(), ProfileOSSAudio.Grace)
	defer cancel()
	if _, err := ossAudioCall(dctx, http.MethodDelete, statusURL, nil, nil); err != nil {
		rep.Log("oss_audio: cancel request to the worker failed: " + err.Error())
		return cause
	}
	for dctx.Err() == nil {
		var st ossAudioStatus
		if _, err := ossAudioCall(dctx, http.MethodGet, statusURL, nil, &st); err == nil &&
			(st.State == "cancelled" || st.State == "failed" || st.State == "done") {
			rep.Log("oss_audio: worker job stopped (" + st.State + ")")
			return cause
		}
		select {
		case <-dctx.Done():
		case <-time.After(min(ossAudioPoll, 500*time.Millisecond)):
		}
	}
	rep.Log("oss_audio: the worker did not confirm the cancel within " + ProfileOSSAudio.Grace.String())
	return cause
}

// ossAudioCollect copies the worker's audio files into env.OutDir as audio_<n>.wav and writes the json output.
func ossAudioCollect(st ossAudioStatus, workerID string, p ossAudioJob, device string, env Env, rep Reporter) (*Result, bool, error) {
	if err := os.MkdirAll(env.OutDir, 0o700); err != nil {
		return nil, false, jobs.Wrap(jobs.KindInfra, err, "create the output directory")
	}
	model := p.Model
	if st.Model != "" {
		model = st.Model
	}
	qc := st.QC
	if len(qc) == 0 {
		qc = json.RawMessage("null")
	}
	result := OSSAudioResult{Schema: "act3.oss_audio_result.v1", JobID: workerID, TaskType: p.TaskType, Model: model,
		ModelRevision: st.ModelRevision, GPUSeconds: st.GPUSeconds, Device: device, QC: qc, Outputs: []OSSAudioResultOutput{}}
	var outs []jobs.Output
	n := 0
	for _, o := range st.Outputs {
		if o.Kind != "" && o.Kind != "audio" {
			continue
		}
		n++
		name := fmt.Sprintf("audio_%d", n)
		if o.Path == "" {
			return nil, false, jobs.Errf(jobs.KindInternal, "the worker reported %s without a path", name)
		}
		o.Path = ossAudioHostPath(o.Path)
		if o.NativePath != "" {
			o.NativePath = ossAudioHostPath(o.NativePath)
		}
		if _, err := os.Stat(o.Path); err != nil {
			return nil, true, jobs.Errf(jobs.KindTransient, "the worker's %s is gone (%s)", name, o.Path)
		}
		if !isRIFFWave(o.Path) {
			return nil, false, jobs.Errf(jobs.KindInternal, "the worker's %s is not a RIFF/WAVE file", name)
		}
		dst := filepath.Join(env.OutDir, name+".wav")
		same := false
		if a, err := filepath.Abs(o.Path); err == nil {
			same = a == dst
		}
		if !same {
			if err := copyFile(o.Path, dst); err != nil {
				return nil, false, jobs.Wrap(jobs.KindInfra, err, "copy "+name)
			}
		}
		ro := OSSAudioResultOutput{Name: name, SampleRate: o.SampleRate, Channels: o.Channels, DurationMs: o.DurationMs, Seed: o.Seed,
			NativeSampleRate: o.NativeSampleRate, BandExtended: o.BandExtended, BandExtender: o.BandExtender, NativePath: o.NativePath}
		result.Outputs = append(result.Outputs, ro)
		meta := map[string]any{"sampleRate": o.SampleRate, "channels": o.Channels, "durationMs": o.DurationMs, "seed": o.Seed}
		if o.NativeSampleRate != nil {
			meta["nativeSampleRate"] = *o.NativeSampleRate
		}
		if o.BandExtended != nil {
			meta["bandExtended"] = *o.BandExtended
		}
		if o.BandExtender != nil {
			meta["bandExtender"] = *o.BandExtender
		}
		outs = append(outs, jobs.Output{Name: name, Path: dst, ContentType: "audio/wav", Meta: meta})
	}
	if n == 0 {
		return nil, false, jobs.Errf(jobs.KindInternal, "the open-source audio worker finished with no audio output")
	}
	js, err := writeJSONOutput(env, "json", result)
	if err != nil {
		return nil, false, err
	}
	rep.Progress(1, fmt.Sprintf("%d audio file(s) from %s", n, model))
	return &Result{Outputs: append(outs, js), Data: result}, false, nil
}
