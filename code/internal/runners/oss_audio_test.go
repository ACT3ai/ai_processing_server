package runners

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ACT3ai/ai_processing_server/internal/jobs"
)

// tinyWAV writes a valid 48 kHz mono 16-bit PCM WAV of n samples.
func tinyWAV(t *testing.T, path string, n int) {
	t.Helper()
	data := make([]byte, n*2)
	hdr := make([]byte, 44)
	copy(hdr[0:], "RIFF")
	binary.LittleEndian.PutUint32(hdr[4:], uint32(36+len(data)))
	copy(hdr[8:], "WAVEfmt ")
	binary.LittleEndian.PutUint32(hdr[16:], 16)
	binary.LittleEndian.PutUint16(hdr[20:], 1)
	binary.LittleEndian.PutUint16(hdr[22:], 1)
	binary.LittleEndian.PutUint32(hdr[24:], 48000)
	binary.LittleEndian.PutUint32(hdr[28:], 96000)
	binary.LittleEndian.PutUint16(hdr[32:], 2)
	binary.LittleEndian.PutUint16(hdr[34:], 16)
	copy(hdr[36:], "data")
	binary.LittleEndian.PutUint32(hdr[40:], uint32(len(data)))
	if err := os.WriteFile(path, append(hdr, data...), 0o600); err != nil {
		t.Fatal(err)
	}
}

// fakeAudioWorker mimics the resident worker of spec §68.2: health, POST 202 (idempotent by jobId), GET walking
// queued → running → done|failed, DELETE → cancelled.
type fakeAudioWorker struct {
	t         *testing.T
	mu        sync.Mutex
	installed []string
	outputs   int    // audio files to write on done
	failKind  string // non-empty: the job fails with this kind
	hang      bool   // stays running until DELETE
	posts     map[string]int
	polls     map[string]int
	dirs      map[string]string
	bodies    []map[string]any
	deletes   []string
	cancelled map[string]bool
}

func newFakeAudioWorker(t *testing.T, installed ...string) (*fakeAudioWorker, *httptest.Server) {
	w := &fakeAudioWorker{t: t, installed: installed, outputs: 2, posts: map[string]int{}, polls: map[string]int{},
		dirs: map[string]string{}, cancelled: map[string]bool{}}
	srv := httptest.NewServer(w)
	t.Cleanup(srv.Close)
	t.Setenv("ACT3_OSS_AUDIO_URL", srv.URL)
	t.Setenv("ACT3_OSS_AUDIO_HOME", t.TempDir())
	return w, srv
}

func (w *fakeAudioWorker) ServeHTTP(rw http.ResponseWriter, r *http.Request) {
	w.mu.Lock()
	defer w.mu.Unlock()
	rw.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(rw)
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/v1/health":
		inst := []map[string]any{}
		for _, id := range w.installed {
			inst = append(inst, map[string]any{"id": id, "revision": "r1", "licence": "apache-2.0"})
		}
		_ = enc.Encode(map[string]any{"ok": true, "version": "0.1.0", "installed": inst, "loaded_models": []string{},
			"device": "cuda", "vram_free_gb": 20.5})
	case r.Method == http.MethodPost && r.URL.Path == "/v1/jobs":
		var b map[string]any
		if err := json.NewDecoder(r.Body).Decode(&b); err != nil {
			rw.WriteHeader(400)
			return
		}
		id, _ := b["jobId"].(string)
		w.bodies = append(w.bodies, b)
		w.posts[id]++
		if _, ok := w.dirs[id]; !ok { // idempotent: a second POST keeps the first job
			w.dirs[id], _ = b["outputDir"].(string)
		}
		rw.WriteHeader(http.StatusAccepted)
		_ = enc.Encode(map[string]any{"jobId": id})
	case strings.HasPrefix(r.URL.Path, "/v1/jobs/"):
		id := strings.TrimPrefix(r.URL.Path, "/v1/jobs/")
		if _, ok := w.dirs[id]; !ok {
			rw.WriteHeader(404)
			_ = enc.Encode(map[string]any{"error": "no such job"})
			return
		}
		if r.Method == http.MethodDelete {
			w.deletes = append(w.deletes, id)
			w.cancelled[id] = true
			_ = enc.Encode(map[string]any{"jobId": id, "state": "cancelled"})
			return
		}
		w.polls[id]++
		st := map[string]any{"state": "queued", "stage": "queued", "progress": 0.0, "outputs": []any{}, "qc": nil,
			"model": "dots_tts_mf", "modelRevision": "r1", "gpuSeconds": nil, "error": nil}
		switch n := w.polls[id]; {
		case w.cancelled[id]:
			st["state"] = "cancelled"
		case n == 1:
		case n == 2 || w.hang:
			st["state"], st["stage"], st["progress"] = "running", "synthesize", 0.5
		case w.failKind != "":
			st["state"], st["stage"] = "failed", "synthesize"
			st["error"] = map[string]any{"kind": w.failKind, "message": "boom " + w.failKind}
		default:
			outs := []any{}
			for i := 1; i <= w.outputs; i++ {
				p := filepath.Join(w.dirs[id], "take_"+string(rune('0'+i))+".wav")
				if _, err := os.Stat(p); err != nil && w.polls[id] == 3 {
					tinyWAV(w.t, p, 480*i)
				}
				o := map[string]any{"kind": "audio", "path": p, "sampleRate": 48000, "channels": 1,
					"durationMs": 10 * i, "seed": 41 + i}
				if i == 1 { // a 24 kHz model's take the worker band-extended (#1071)
					o["nativeSampleRate"], o["bandExtended"], o["bandExtender"] = 24000, true, "ap_bwe@fa3f46d2"
				}
				outs = append(outs, o)
			}
			st["state"], st["stage"], st["progress"] = "done", "encode", 1.0
			st["outputs"] = outs
			st["qc"] = map[string]any{"passed": true, "lufs": -23}
			st["gpuSeconds"] = 1.25
		}
		_ = enc.Encode(st)
	default:
		rw.WriteHeader(404)
	}
}

func ossAudioTestJob(t *testing.T, params map[string]any) *jobs.Job {
	t.Helper()
	b, _ := json.Marshal(params)
	return &jobs.Job{ID: "aj1", Type: "act3.audio_gen_open_source", Payload: jobs.Envelope{Service: "act3.audio_gen_open_source",
		Params: b, Inputs: []jobs.Input{{Name: "reference_audio"}}, Outputs: []jobs.OutputSpec{{Name: "json", ContentType: "application/json"}}}}
}

func voiceParams(model string) map[string]any {
	return map[string]any{"render_type": "oss_audio_voice", "task_type": "oss_audio_voice", "model": model, "kind": "audio_gen",
		"quality": "standard", "properties": map[string]any{"op": "tts", "model": model, "text": "Hello.", "seed": 7,
			"qualityCheck": true, "output": map[string]any{"format": "wav", "sampleRate": 48000, "channels": 1}}}
}

func ossAudioEnv(t *testing.T) Env {
	dir := t.TempDir()
	ref := filepath.Join(dir, "in", "reference_audio")
	_ = os.MkdirAll(filepath.Dir(ref), 0o700)
	tinyWAV(t, ref, 10)
	out := filepath.Join(dir, "out")
	_ = os.MkdirAll(out, 0o700)
	return Env{WorkDir: dir, OutDir: out, Inputs: map[string]string{"reference_audio": ref}}
}

func fastAudioPoll(t *testing.T) {
	old, oldP := ossAudioPoll, ossAudioProgressEvery
	ossAudioPoll, ossAudioProgressEvery = 5*time.Millisecond, 20*time.Millisecond
	t.Cleanup(func() { ossAudioPoll, ossAudioProgressEvery = old, oldP })
}

func TestOSSAudioParamValidation(t *testing.T) {
	newFakeAudioWorker(t, "dots_tts_mf")
	ctx := context.Background()
	if err := (OSSAudio{}).Check(ctx, ossAudioTestJob(t, voiceParams("dots_tts_mf")), Env{}); err != nil {
		t.Fatalf("valid params: %v", err)
	}
	// model only at the top level is enough
	p := voiceParams("dots_tts_mf")
	delete(p["properties"].(map[string]any), "model")
	if err := (OSSAudio{}).Check(ctx, ossAudioTestJob(t, p), Env{}); err != nil {
		t.Fatalf("model in params only: %v", err)
	}
	bad := []map[string]any{
		nil,
		{"task_type": "oss_audio_music", "model": "dots_tts_mf", "properties": map[string]any{}},
		{"task_type": "oss_audio_voice", "model": "dots_tts_mf"},
		{"task_type": "oss_audio_voice", "model": "dots_tts_mf", "properties": "text"},
		{"task_type": "oss_audio_voice", "properties": map[string]any{"op": "tts"}},
		{"task_type": "oss_audio_voice", "model": "a", "properties": map[string]any{"model": "b"}},
		{"task_type": "oss_audio_voice", "render_type": "oss_audio_sfx", "model": "a", "properties": map[string]any{}},
	}
	for _, b := range bad {
		job := ossAudioTestJob(t, b)
		if b == nil {
			job.Payload.Params = nil
		}
		if err := (OSSAudio{}).Check(ctx, job, Env{}); kindOf(err) != jobs.KindInvalidInput {
			t.Errorf("%v: want invalid_input, got %v", b, err)
		}
	}
}

func TestOSSAudioDenyList(t *testing.T) {
	newFakeAudioWorker(t, "f5_tts_v1", "dots_tts_mf")
	for _, m := range []string{"f5_tts_v1", "F5-TTS", "xtts_v2", "mmaudio_large", "fish_speech_1_5", "omnivoice",
		"spark_tts", "llasa_3b", "maskgct", "audiox", "thinksound", "prismaudio", "woosh", "tangoflux", "audioldm2",
		"audiogen_medium", "magnet_small", "seed_vc", "vibevoice_1_5b", "tokan", "dlm_an", "fireredtts3",
		"step_audio_editx", "e2_tts"} {
		err := (OSSAudio{}).Check(context.Background(), ossAudioTestJob(t, voiceParams(m)), Env{})
		if kindOf(err) != jobs.KindInvalidInput || !strings.Contains(err.Error(), "excluded (licence") {
			t.Errorf("%s: want excluded invalid_input, got %v", m, err)
		}
	}
	for _, m := range []string{"dots_tts_mf", "dots_tts_soar", "dots_tts_edit_1_1", "ming_tts_3_0_0_5b", "moss_tts_local_1_5",
		"moss_ttsd_1_0", "qwen3_tts_1_7b_voice_design", "qwen3_tts_1_7b_base", "voxcpm2", "chatterbox_vc", "kokoro_82m",
		"moss_sound_effect_2_0", "event_foley_1", "stable_audio_3_small_sfx", "hunyuan_video_foley_xl"} {
		if bad, why := OSSAudioDenied(m); bad {
			t.Errorf("allowed model %s denied as %s", m, why)
		}
	}
}

func TestOSSAudioNotInstalled(t *testing.T) {
	newFakeAudioWorker(t, "ming_tts_3_0_0_5b")
	err := (OSSAudio{}).Check(context.Background(), ossAudioTestJob(t, voiceParams("dots_tts_mf")), Env{})
	if kindOf(err) != jobs.KindInfra || !strings.Contains(err.Error(), "not installed") {
		t.Fatalf("want infra not installed, got %v", err)
	}
	// installed.json in the worker home counts too
	b, _ := json.Marshal([]map[string]any{{"id": "dots_tts_mf", "plugin": "dots", "revision": "r1", "sha256": "x",
		"licence": "apache-2.0", "path": "/m", "venv": "/v"}})
	if err := os.WriteFile(filepath.Join(OSSAudioHome(), "installed.json"), b, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := (OSSAudio{}).Check(context.Background(), ossAudioTestJob(t, voiceParams("dots_tts_mf")), Env{}); err != nil {
		t.Fatalf("installed.json lists it: %v", err)
	}
	// no worker at all: infra, and not mistaken for "not installed"
	t.Setenv("ACT3_OSS_AUDIO_URL", "http://127.0.0.1:1")
	err = (OSSAudio{}).Check(context.Background(), ossAudioTestJob(t, voiceParams("dots_tts_mf")), Env{})
	if kindOf(err) != jobs.KindInfra || strings.Contains(err.Error(), "not installed") {
		t.Fatalf("no worker: %v", err)
	}
	t.Setenv("ACT3_OSS_AUDIO_URL", "http://10.0.0.5:5310")
	if err := (OSSAudio{}).Check(context.Background(), ossAudioTestJob(t, voiceParams("dots_tts_mf")), Env{}); kindOf(err) != jobs.KindInfra {
		t.Fatalf("non-loopback worker URL accepted: %v", err)
	}
}

func TestOSSAudioRunSuccess(t *testing.T) {
	fastAudioPoll(t)
	w, _ := newFakeAudioWorker(t, "dots_tts_mf")
	env := ossAudioEnv(t)
	rep := &recRep{}
	res, err := (OSSAudio{}).Run(context.Background(), ossAudioTestJob(t, voiceParams("dots_tts_mf")), env, rep)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	names := []string{}
	for _, o := range res.Outputs {
		names = append(names, o.Name)
	}
	if strings.Join(names, ",") != "audio_1,audio_2,json" {
		t.Fatalf("outputs %v", names)
	}
	for _, o := range res.Outputs[:2] {
		if o.ContentType != "audio/wav" || filepath.Dir(o.Path) != env.OutDir || !isRIFFWave(o.Path) {
			t.Errorf("audio output %+v", o)
		}
	}
	if res.Outputs[2].ContentType != "application/json" || res.Outputs[2].Path != filepath.Join(env.OutDir, "json.json") {
		t.Errorf("json output %+v", res.Outputs[2])
	}
	raw, _ := os.ReadFile(res.Outputs[2].Path)
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	if doc["schema"] != "act3.oss_audio_result.v1" || doc["jobId"] != "aj1" || doc["taskType"] != "oss_audio_voice" ||
		doc["model"] != "dots_tts_mf" || doc["modelRevision"] != "r1" || doc["gpuSeconds"] != 1.25 || doc["device"] != "cuda" {
		t.Errorf("json %s", raw)
	}
	if qc, _ := doc["qc"].(map[string]any); qc["passed"] != true {
		t.Errorf("qc %v", doc["qc"])
	}
	outs, _ := doc["outputs"].([]any)
	if len(outs) != 2 {
		t.Fatalf("json outputs %v", doc["outputs"])
	}
	o2 := outs[1].(map[string]any)
	if o2["name"] != "audio_2" || o2["sampleRate"] != 48000.0 || o2["channels"] != 1.0 || o2["durationMs"] != 20.0 || o2["seed"] != 43.0 {
		t.Errorf("audio_2 entry %v", o2)
	}
	// #1071: the band extension of a 24 kHz take reaches production; an output without it carries no band fields
	o1 := outs[0].(map[string]any)
	if o1["nativeSampleRate"] != 24000.0 || o1["bandExtended"] != true || o1["bandExtender"] != "ap_bwe@fa3f46d2" {
		t.Errorf("audio_1 band fields %v", o1)
	}
	if _, has := o2["bandExtended"]; has {
		t.Errorf("audio_2 has band fields it was never given: %v", o2)
	}
	if res.Outputs[0].Meta["bandExtended"] != true || res.Outputs[0].Meta["nativeSampleRate"] != 24000 {
		t.Errorf("audio_1 meta %v", res.Outputs[0].Meta)
	}
	if d, ok := res.Data.(OSSAudioResult); !ok || d.JobID != "aj1" || len(d.Outputs) != 2 {
		t.Errorf("Data %+v", res.Data)
	}
	// the POST carried the envelope the worker expects
	b := w.bodies[0]
	if b["jobId"] != "aj1" || b["taskType"] != "oss_audio_voice" || b["outputDir"] == "" {
		t.Errorf("POST body %v", b)
	}
	if in, _ := b["inputs"].(map[string]any); in["reference_audio"] != env.Inputs["reference_audio"] {
		t.Errorf("inputs %v", b["inputs"])
	}
	if pr, _ := b["properties"].(map[string]any); pr["model"] != "dots_tts_mf" || pr["text"] != "Hello." {
		t.Errorf("properties %v", b["properties"])
	}
	if !strings.Contains(strings.Join(rep.stages, ","), "synthesize") || rep.prog != 1 {
		t.Errorf("stages %v progress %v", rep.stages, rep.prog)
	}
	// the worker's per-job directory is removed once collected
	if _, err := os.Stat(filepath.Join(OSSAudioHome(), "jobs", "aj1")); !os.IsNotExist(err) {
		t.Errorf("worker job dir kept: %v", err)
	}
}

// A re-run (restart re-adopt, or a retry after the upload failed) re-POSTs the same id: the worker answers the same
// job; when its files were already collected, the runner runs it again under a fresh id instead of failing.
func TestOSSAudioIdempotentRePost(t *testing.T) {
	fastAudioPoll(t)
	w, _ := newFakeAudioWorker(t, "dots_tts_mf")
	job := ossAudioTestJob(t, voiceParams("dots_tts_mf"))
	if _, err := (OSSAudio{}).Run(context.Background(), job, ossAudioEnv(t), &recRep{}); err != nil {
		t.Fatal(err)
	}
	res, err := (OSSAudio{}).Run(context.Background(), job, ossAudioEnv(t), &recRep{})
	if err != nil {
		t.Fatalf("second run: %v", err)
	}
	if w.posts["aj1"] != 2 || len(w.bodies) != 3 || !strings.HasPrefix(w.bodies[2]["jobId"].(string), "aj1-rerun-") {
		t.Fatalf("posts %v bodies %d", w.posts, len(w.bodies))
	}
	if len(res.Outputs) != 3 {
		t.Fatalf("outputs %v", res.Outputs)
	}
	if !(OSSAudio{}).Reattachable() {
		t.Fatal("oss_audio should be reattachable")
	}
}

func TestOSSAudioErrorKinds(t *testing.T) {
	fastAudioPoll(t)
	cases := []struct {
		kind string
		want jobs.ErrorKind
		msg  string
	}{
		{"invalid_input", jobs.KindInvalidInput, ""},
		{"not_installed", jobs.KindInfra, "not installed"},
		{"limit", jobs.KindInfra, "out of memory"},
		{"transient", jobs.KindTransient, ""},
		{"content_policy", jobs.KindContentPolicy, ""},
		{"fatal", jobs.KindInternal, ""},
	}
	for _, c := range cases {
		t.Run(c.kind, func(t *testing.T) {
			w, _ := newFakeAudioWorker(t, "dots_tts_mf")
			w.failKind = c.kind
			_, err := (OSSAudio{}).Run(context.Background(), ossAudioTestJob(t, voiceParams("dots_tts_mf")), ossAudioEnv(t), &recRep{})
			if kindOf(err) != c.want || !strings.Contains(err.Error(), c.msg) || !strings.Contains(err.Error(), "boom") {
				t.Fatalf("%s: got %v (%v)", c.kind, kindOf(err), err)
			}
		})
	}
}

func TestOSSAudioCancelSendsDelete(t *testing.T) {
	fastAudioPoll(t)
	w, _ := newFakeAudioWorker(t, "dots_tts_mf")
	w.hang = true
	ctx, cancel := context.WithCancelCause(context.Background())
	go func() { time.Sleep(100 * time.Millisecond); cancel(errors.New("cancelled by production")) }()
	_, err := (OSSAudio{}).Run(ctx, ossAudioTestJob(t, voiceParams("dots_tts_mf")), ossAudioEnv(t), &recRep{})
	if err == nil || !strings.Contains(err.Error(), "cancelled") {
		t.Fatalf("want cancellation, got %v", err)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.deletes) != 1 || w.deletes[0] != "aj1" {
		t.Fatalf("deletes %v", w.deletes)
	}
}

// A controller stopping for a restart (not a cancel) leaves the worker job running for the next controller.
func TestOSSAudioDetachLeavesWorkerJob(t *testing.T) {
	fastAudioPoll(t)
	w, _ := newFakeAudioWorker(t, "dots_tts_mf")
	w.hang = true
	ctx, cancel := context.WithCancelCause(context.Background())
	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel(errors.New("controller stopping: the task host keeps rendering and the next controller re-adopts the job"))
	}()
	if _, err := (OSSAudio{}).Run(ctx, ossAudioTestJob(t, voiceParams("dots_tts_mf")), ossAudioEnv(t), &recRep{}); err == nil {
		t.Fatal("no error after ctx ended")
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.deletes) != 0 {
		t.Fatalf("detach sent DELETE %v", w.deletes)
	}
}
