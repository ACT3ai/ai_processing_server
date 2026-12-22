package runners

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ACT3ai/ai_processing_server/internal/jobs"
)

// The task from ~/BGit/all/film/code/render_tasks/nsfw_check/contract/nsfw_check_video.v1.examples.json ("task"),
// with the address pointed at the test storage.
const nsfwVideoExampleTask = `{
  "schema": "act3.nsfw_check_video.v1",
  "origin": { "platform": "act3", "product": "act3_film", "kind": "asset", "ref": "5d2e9c10-0000-4000-8000-0000000000c1", "waiting": false },
  "mode": "full",
  "scanners": ["clip_laion", "nudenet"],
  "sampling": { "fps": 1, "sceneCuts": true, "refine": true, "maxFrames": 0 },
  "item": { "id": "5d2e9c10-0000-4000-8000-0000000000c1", "mimeType": "video/mp4", "sha256": "SHA", "bytes": BYTES, "durationSec": 412.5, "getUrl": "URL" }
}`

// The scanner's answer for a full-mode video (its GET /jobs/{id} result), as jfksocial-nsfw-detect gives it.
const nsfwVideoScannerResult = `{
  "total_frames_analyzed": 483, "max_nsfw_score": 0.93, "flagged_frame_count": 1,
  "frames": [ { "frame_index": 1248, "timestamp": 52.0, "nsfw_score": 0.93,
    "detections": [ { "label": "FEMALE_BREAST_EXPOSED", "confidence": 0.88, "box": [412, 190, 610, 402] } ],
    "scores": { "clip_laion": 0.93, "nudenet": 0.88 } } ],
  "flagged_truncated": false, "timed_out": false,
  "coverage": { "durationSec": 412.5, "readSec": 412.5, "framesPlanned": 483, "framesRead": 483, "sceneCuts": 58,
    "refinedFrames": 12, "complete": true, "reader": "opencv", "sampling": { "fps": 1.0, "sceneCuts": true, "refine": true, "maxFrames": 0 } },
  "reports": [
    { "scanner": "clip_laion", "version": "clip-vit-l-14-openai+laion-safety", "status": "ok", "scores": { "nsfw": 0.93 },
      "labels": [ { "label": "nsfw", "confidence": 0.93 } ], "durationMs": 40210.5, "frames": 483, "framesFailed": 0,
      "timeline": [ { "t": 52, "scores": { "nsfw": 0.93 } } ],
      "ranges": [ { "fromSec": 51.0, "toSec": 63.0, "label": "nsfw", "peak": 0.93, "frames": 44 } ] },
    { "scanner": "nudenet", "version": "nudenet-3.4.2", "status": "ok", "scores": { "exposed": 0.88 },
      "labels": [], "durationMs": 61002.9, "frames": 483, "framesFailed": 0, "timeline": [], "ranges": [] }
  ]
}`

type fakeVideoScanner struct {
	mu       sync.Mutex
	posts    []string // query of each POST /detect/video
	names    []string
	sizes    []int64
	auth     []string
	polls    int
	submit   int    // HTTP status for POST /detect/video (0 = 202)
	lose     int    // answer 404 to this many jobs before keeping one
	final    string // the finished /jobs answer (default: completed with nsfwVideoScannerResult)
	progress bool   // answer "processing" with progress once before finishing
}

func (f *fakeVideoScanner) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte(`{"api":"ok"}`)) })
	mux.HandleFunc("/detect/video", func(w http.ResponseWriter, r *http.Request) {
		file, hdr, err := r.FormFile("file")
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		n, _ := io.Copy(io.Discard, file)
		f.mu.Lock()
		f.posts = append(f.posts, r.URL.RawQuery)
		f.names = append(f.names, hdr.Filename)
		f.sizes = append(f.sizes, n)
		f.auth = append(f.auth, r.Header.Get("Authorization"))
		id := len(f.posts)
		f.mu.Unlock()
		if f.submit != 0 {
			w.WriteHeader(f.submit)
			w.Write([]byte(`{"detail":"Unsupported video format: .xyz"}`))
			return
		}
		w.WriteHeader(202)
		fmt.Fprintf(w, `{"job_id":"job-%d","status":"queued","poll_url":"/jobs/job-%d"}`, id, id)
	})
	mux.HandleFunc("/jobs/", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.polls++
		id, _ := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/jobs/job-"))
		if id <= f.lose {
			http.Error(w, `{"detail":"Job not found."}`, 404)
			return
		}
		if f.progress {
			f.progress = false
			w.Write([]byte(`{"job_id":"j","status":"processing","progress":{"readSec":760,"durationSec":2470,"framesRead":800}}`))
			return
		}
		if f.final != "" {
			w.Write([]byte(f.final))
			return
		}
		w.Write([]byte(`{"job_id":"j","status":"completed","processing_time_ms":5,"result":` + nsfwVideoScannerResult + `}`))
	})
	return mux
}

// rangeStorage serves files, honours Range, and can cut the first response half way.
type rangeStorage struct {
	mu      sync.Mutex
	files   map[string][]byte
	cutOnce bool
	ranges  []string
}

func (s *rangeStorage) server(t *testing.T) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("X-Amz-Signature") == "" {
			http.Error(w, "unsigned", 403)
			return
		}
		b, ok := s.files[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		s.mu.Lock()
		s.ranges = append(s.ranges, r.Header.Get("Range"))
		cut := s.cutOnce
		s.cutOnce = false
		s.mu.Unlock()
		start := 0
		if rg := r.Header.Get("Range"); rg != "" {
			start, _ = strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(rg, "bytes="), "-"))
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, len(b)-1, len(b)))
			w.Header().Set("Content-Length", strconv.Itoa(len(b)-start))
			w.WriteHeader(http.StatusPartialContent)
		} else {
			w.Header().Set("Content-Length", strconv.Itoa(len(b)))
		}
		if cut {
			w.Write(b[start : start+(len(b)-start)/2])
			if hj, ok := w.(http.Hijacker); ok {
				conn, _, _ := hj.Hijack()
				conn.Close()
			}
			return
		}
		w.Write(b[start:])
	}))
	t.Cleanup(srv.Close)
	return srv
}

func videoTask(t *testing.T, getURL string, body []byte, mutate func(map[string]any)) map[string]any {
	t.Helper()
	sum := sha256.Sum256(body)
	js := strings.NewReplacer("SHA", hex.EncodeToString(sum[:]), "BYTES", strconv.Itoa(len(body)), "URL", getURL).
		Replace(nsfwVideoExampleTask)
	var m map[string]any
	if err := json.Unmarshal([]byte(js), &m); err != nil {
		t.Fatal(err)
	}
	if mutate != nil {
		mutate(m)
	}
	return m
}

func videoJob(t *testing.T, service string, params any) *jobs.Job {
	t.Helper()
	b, _ := json.Marshal(params)
	return &jobs.Job{ID: "nv1", Type: service, Payload: jobs.Envelope{Service: service, Params: b}}
}

type logRep struct {
	nopRep
	mu    sync.Mutex
	notes []string
	logs  []string
}

func (r *logRep) Progress(f float64, note string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.notes = append(r.notes, note)
}
func (r *logRep) Log(l string) { r.mu.Lock(); r.logs = append(r.logs, l); r.mu.Unlock() }

func fastVideoPolls(t *testing.T) {
	t.Helper()
	old, oldGrace, oldFree := nsfwPollInterval, nsfwPollGrace, nsfwFreeGB
	nsfwPollInterval, nsfwPollGrace = 5*time.Millisecond, 200*time.Millisecond
	nsfwFreeGB = func(string) (float64, error) { return 500, nil }
	t.Cleanup(func() { nsfwPollInterval, nsfwPollGrace, nsfwFreeGB = old, oldGrace, oldFree })
}

func runNsfwVideo(t *testing.T, sc *fakeVideoScanner, params any) (*NsfwVideoResult, *Result, *logRep, error) {
	t.Helper()
	fastVideoPolls(t)
	scanner := httptest.NewServer(sc.handler())
	t.Cleanup(scanner.Close)
	isolateNsfw(t, scanner.URL)
	work := t.TempDir()
	env := Env{WorkDir: work, OutDir: filepath.Join(work, "out")}
	rep := &logRep{}
	res, err := (NsfwCheck{}).Run(context.Background(), videoJob(t, NsfwVideoService, params), env, rep)
	if _, statErr := os.Stat(filepath.Join(work, "video")); !os.IsNotExist(statErr) {
		t.Errorf("the downloaded video was not deleted")
	}
	if err != nil {
		return nil, nil, rep, err
	}
	b, rerr := os.ReadFile(res.Outputs[0].Path)
	if rerr != nil {
		t.Fatal(rerr)
	}
	var out NsfwVideoResult
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	raw := string(b)
	if strings.Contains(raw, "null") {
		t.Errorf("the result carries a null (contract: leave the field out): %s", raw)
	}
	if strings.Contains(raw, "SECRET") {
		t.Errorf("the presigned signature leaked into the result: %s", raw)
	}
	return &out, res, rep, nil
}

const sign = "?X-Amz-Signature=SECRET123"

func TestNsfwVideoRun(t *testing.T) {
	video := []byte(strings.Repeat("not-really-an-mp4 ", 5000))
	st := &rangeStorage{files: map[string][]byte{"/clip.mp4": video}}
	srv := st.server(t)
	sc := &fakeVideoScanner{progress: true}
	out, res, rep, err := runNsfwVideo(t, sc, map[string]any{"nsfwVideo": videoTask(t, srv.URL+"/clip.mp4"+sign, video, nil)})
	if err != nil {
		t.Fatal(err)
	}
	if out.Schema != NsfwVideoResultSchema || !out.OK || out.Attempts != 1 || out.Bytes != int64(len(video)) {
		t.Fatalf("bad result: %+v", out)
	}
	sum := sha256.Sum256(video)
	if out.Sha256 != hex.EncodeToString(sum[:]) {
		t.Errorf("sha256 %s", out.Sha256)
	}
	var cov map[string]any
	if json.Unmarshal(out.Coverage, &cov) != nil || cov["complete"] != true || cov["framesRead"] != float64(483) {
		t.Errorf("coverage not passed on: %s", out.Coverage)
	}
	if len(out.Reports) != 2 || !strings.Contains(string(out.Reports[0]), `"ranges"`) {
		t.Errorf("reports: %d", len(out.Reports))
	}
	var raw map[string]json.RawMessage
	if json.Unmarshal(out.Raw, &raw) != nil || raw["frames"] == nil || raw["coverage"] != nil || raw["reports"] != nil {
		t.Errorf("raw must keep the old answer without coverage and reports: %s", out.Raw)
	}
	var origin map[string]any
	if json.Unmarshal(out.Origin, &origin) != nil || origin["ref"] != "5d2e9c10-0000-4000-8000-0000000000c1" {
		t.Errorf("origin not copied unchanged: %s", out.Origin)
	}
	if len(sc.posts) != 1 || sc.names[0] != "video.mp4" || sc.sizes[0] != int64(len(video)) || sc.auth[0] != "Bearer tok" {
		t.Fatalf("scanner saw posts %v names %v sizes %v auth %v", sc.posts, sc.names, sc.sizes, sc.auth)
	}
	want := "fps=1&max_frames=0&mode=full&product=act3_film&refine=true&scanners=clip_laion%2Cnudenet&scene_cuts=true"
	if sc.posts[0] != want {
		t.Errorf("query %q, want %q", sc.posts[0], want)
	}
	found := false
	for _, n := range rep.notes {
		if n == "read 12:40 of 41:10" {
			found = true
		}
	}
	if !found {
		t.Errorf("no progress note in %v", rep.notes)
	}
	if res.Outputs[0].Name != "nsfw_video" || res.Outputs[0].ContentType != "application/json" {
		t.Errorf("output: %+v", res.Outputs[0])
	}
	if d := res.Data.(map[string]any); d["complete"] != true || d["ok"] != true {
		t.Errorf("data: %v", d)
	}
}

func TestNsfwVideoResumesABrokenDownload(t *testing.T) {
	video := []byte(strings.Repeat("0123456789", 20000))
	st := &rangeStorage{files: map[string][]byte{"/v.mp4": video}, cutOnce: true}
	srv := st.server(t)
	out, _, _, err := runNsfwVideo(t, &fakeVideoScanner{}, videoTask(t, srv.URL+"/v.mp4"+sign, video, nil))
	if err != nil {
		t.Fatal(err)
	}
	if !out.OK || out.Bytes != int64(len(video)) {
		t.Fatalf("resume failed: %+v", out)
	}
	if len(st.ranges) != 2 || st.ranges[0] != "" || !strings.HasPrefix(st.ranges[1], "bytes=") || st.ranges[1] == "bytes=0-" {
		t.Errorf("want one plain GET then one Range GET, got %q", st.ranges)
	}
}

func TestNsfwVideoLostJobIsSentAgain(t *testing.T) {
	video := []byte("v")
	srv := (&rangeStorage{files: map[string][]byte{"/v.mp4": video}}).server(t)
	sc := &fakeVideoScanner{lose: 2}
	out, _, _, err := runNsfwVideo(t, sc, videoTask(t, srv.URL+"/v.mp4"+sign, video, nil))
	if err != nil {
		t.Fatal(err)
	}
	if !out.OK || out.Attempts != 3 || len(sc.posts) != 3 {
		t.Fatalf("want ok on the 3rd send: %+v posts %d", out, len(sc.posts))
	}

	sc = &fakeVideoScanner{lose: 3}
	out, _, _, err = runNsfwVideo(t, sc, videoTask(t, srv.URL+"/v.mp4"+sign, video, nil))
	if err != nil {
		t.Fatal(err)
	}
	if out.OK || out.Code != NsfwCodeScanFailed || out.Permanent || len(sc.posts) != NsfwVideoMaxSubmits {
		t.Fatalf("lost 3 times must be scan_failed, retryable: %+v", out)
	}
}

func TestNsfwVideoItemFailures(t *testing.T) {
	video := []byte(strings.Repeat("x", 4096))
	srv := (&rangeStorage{files: map[string][]byte{"/v.mp4": video}}).server(t)
	ok := srv.URL + "/v.mp4" + sign
	for name, c := range map[string]struct {
		mutate    func(map[string]any)
		sc        *fakeVideoScanner
		limit     int64
		code      string
		permanent bool
		scanned   bool
	}{
		"missing":     {mutate: func(m map[string]any) { item(m)["getUrl"] = srv.URL + "/gone.mp4" + sign }, code: NsfwCodeMissing, permanent: true},
		"expired":     {mutate: func(m map[string]any) { item(m)["getUrl"] = srv.URL + "/v.mp4" }, code: NsfwCodeGetFailed},
		"wrong hash":  {mutate: func(m map[string]any) { item(m)["sha256"] = strings.Repeat("0", 64) }, code: NsfwCodeHashMismatch, permanent: true},
		"lies small":  {mutate: func(m map[string]any) { item(m)["bytes"] = 100 }, code: NsfwCodeHashMismatch, permanent: true},
		"lies big":    {mutate: func(m map[string]any) { item(m)["bytes"] = 9000 }, code: NsfwCodeHashMismatch, permanent: true},
		"over cap":    {mutate: func(m map[string]any) { delete(item(m), "bytes") }, limit: 1000, code: NsfwCodeTooLarge, permanent: true},
		"says huge":   {mutate: func(m map[string]any) { item(m)["bytes"] = 2000 }, limit: 1000, code: NsfwCodeTooLarge, permanent: true},
		"undecodable": {sc: &fakeVideoScanner{final: `{"job_id":"j","status":"failed","error":"Cannot open video: ffprobe found no readable video stream"}`}, code: NsfwCodeUndecodable, permanent: true, scanned: true},
		"scan failed": {sc: &fakeVideoScanner{final: `{"job_id":"j","status":"failed","error":"CUDA out of memory"}`}, code: NsfwCodeScanFailed, scanned: true},
		"old scanner": {sc: &fakeVideoScanner{final: `{"job_id":"j","status":"completed","result":{"total_frames_analyzed":300,"max_nsfw_score":0.1,"flagged_frame_count":0,"frames":[],"flagged_truncated":false,"timed_out":false}}`}, code: NsfwCodeScanFailed, scanned: true},
		"bad format":  {sc: &fakeVideoScanner{submit: 400}, code: NsfwCodeUndecodable, permanent: true, scanned: true},
	} {
		t.Run(name, func(t *testing.T) {
			if c.limit > 0 {
				old := nsfwVideoByteLimit
				nsfwVideoByteLimit = c.limit
				t.Cleanup(func() { nsfwVideoByteLimit = old })
			}
			sc := c.sc
			if sc == nil {
				sc = &fakeVideoScanner{}
			}
			out, _, _, err := runNsfwVideo(t, sc, videoTask(t, ok, video, c.mutate))
			if err != nil {
				t.Fatal(err)
			}
			if out.OK || out.Code != c.code || out.Permanent != c.permanent || out.Reason == "" {
				t.Fatalf("want %s permanent=%v, got %+v", c.code, c.permanent, out)
			}
			if got := len(sc.posts) > 0; got != c.scanned {
				t.Errorf("scanner called = %v, want %v", got, c.scanned)
			}
		})
	}
}

func item(m map[string]any) map[string]any { return m["item"].(map[string]any) }

func TestNsfwVideoJobErrors(t *testing.T) {
	video := []byte("v")
	srv := (&rangeStorage{files: map[string][]byte{"/v.mp4": video}}).server(t)
	task := func() map[string]any { return videoTask(t, srv.URL+"/v.mp4"+sign, video, nil) }

	if _, _, _, err := runNsfwVideo(t, &fakeVideoScanner{submit: 401}, task()); kindOf(err) != jobs.KindInfra {
		t.Errorf("token refused: want infra, got %v", err)
	}
	if _, _, _, err := runNsfwVideo(t, &fakeVideoScanner{final: `x`}, task()); kindOf(err) != jobs.KindInfra {
		t.Errorf("scanner answering garbage past the grace: want infra, got %v", err)
	}
	// The scanner refusing our options (not the file's format) is our producer's fault.
	refuse := &fakeVideoScanner{}
	h := refuse.handler()
	scanner := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/detect/video" {
			http.Error(w, `{"detail":"fps must be above 0 and at most 30."}`, 400)
			return
		}
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(scanner.Close)
	fastVideoPolls(t)
	isolateNsfw(t, scanner.URL)
	work := t.TempDir()
	_, err := (NsfwCheck{}).Run(context.Background(), videoJob(t, NsfwVideoService, task()),
		Env{WorkDir: work, OutDir: filepath.Join(work, "out")}, &nopRep{})
	if kindOf(err) != jobs.KindInvalidInput {
		t.Errorf("scanner refusing our options: want invalid_input, got %v", err)
	}

	// Not enough disk: refused before the download, as infra, so it is planned elsewhere.
	nsfwFreeGB = func(string) (float64, error) { return 1.5, nil }
	if err := (NsfwCheck{}).Check(context.Background(), videoJob(t, NsfwVideoService, task()), Env{WorkDir: work}); kindOf(err) != jobs.KindInfra ||
		!strings.Contains(err.Error(), "free disk") {
		t.Errorf("disk full: want infra, got %v", err)
	}
}

func TestNsfwVideoFromParams(t *testing.T) {
	good := videoTask(t, "https://s3.example/v.mp4?X-Amz-Signature=s", []byte("v"), nil)
	for _, p := range []any{good, map[string]any{"nsfwVideo": good}, map[string]any{"renderTask": map[string]any{"nsfwVideo": good}}} {
		if _, err := NsfwVideoFromParams(videoJob(t, NsfwVideoService, p)); err != nil {
			t.Errorf("%v: unexpected %v", p, err)
		}
	}
	bad := func(f func(map[string]any)) map[string]any {
		return videoTask(t, "https://s3.example/v.mp4?X-Amz-Signature=s", []byte("v"), f)
	}
	for name, p := range map[string]any{
		"wrong schema":  bad(func(m map[string]any) { m["schema"] = "act3.nsfw_check_video.v2" }),
		"default mode":  bad(func(m map[string]any) { m["mode"] = "default" }),
		"no id":         bad(func(m map[string]any) { item(m)["id"] = " " }),
		"s3 address":    bad(func(m map[string]any) { item(m)["getUrl"] = "s3://bucket/key" }),
		"bad sha":       bad(func(m map[string]any) { item(m)["sha256"] = "zz" }),
		"negative size": bad(func(m map[string]any) { item(m)["bytes"] = -1 }),
		"fps 60":        bad(func(m map[string]any) { m["sampling"].(map[string]any)["fps"] = 60 }),
		"maxFrames -1":  bad(func(m map[string]any) { m["sampling"].(map[string]any)["maxFrames"] = -1 }),
		"scanner list":  bad(func(m map[string]any) { m["scanners"] = []string{"clip_laion,nudenet"} }),
		"wtc origin":    bad(func(m map[string]any) { m["origin"] = map[string]any{"platform": "wtc", "product": "tv"} }),
	} {
		if _, err := NsfwVideoFromParams(videoJob(t, NsfwVideoService, p)); kindOf(err) != jobs.KindInvalidInput {
			t.Errorf("%s: want invalid_input, got %v", name, err)
		}
	}
}

func TestNsfwEachKindStaysOnItsService(t *testing.T) {
	isolateNsfw(t, "http://127.0.0.1:1")
	video := videoTask(t, "https://s3.example/v.mp4?X-Amz-Signature=s", []byte("v"), nil)
	pictures := nsfwBatch(map[string]any{"id": "a", "getUrl": "https://s3/x"})
	work := t.TempDir()
	env := Env{WorkDir: work, OutDir: filepath.Join(work, "out")}
	for name, job := range map[string]*jobs.Job{
		"video on the picture service":  videoJob(t, NsfwPictureService, video),
		"pictures on the video service": videoJob(t, NsfwVideoService, pictures),
	} {
		if err := (NsfwCheck{}).Check(context.Background(), job, env); kindOf(err) != jobs.KindInvalidInput {
			t.Errorf("%s: Check want invalid_input, got %v", name, err)
		}
		if _, err := (NsfwCheck{}).Run(context.Background(), job, env, &nopRep{}); kindOf(err) != jobs.KindInvalidInput {
			t.Errorf("%s: Run want invalid_input, got %v", name, err)
		}
	}
}

func TestNsfwVideoCancelStopsAndDeletes(t *testing.T) {
	fastVideoPolls(t)
	video := []byte("v")
	srv := (&rangeStorage{files: map[string][]byte{"/v.mp4": video}}).server(t)
	sc := &fakeVideoScanner{final: `{"job_id":"j","status":"processing"}`}
	scanner := httptest.NewServer(sc.handler())
	t.Cleanup(scanner.Close)
	isolateNsfw(t, scanner.URL)
	work := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := (NsfwCheck{}).Run(ctx, videoJob(t, NsfwVideoService, videoTask(t, srv.URL+"/v.mp4"+sign, video, nil)),
		Env{WorkDir: work, OutDir: filepath.Join(work, "out")}, &nopRep{})
	if err == nil || ctx.Err() == nil {
		t.Fatalf("want the cancel back, got %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(work, "video")); !os.IsNotExist(statErr) {
		t.Errorf("the video was not deleted after a cancel")
	}
}

func TestParseContentRange(t *testing.T) {
	for in, want := range map[string][2]int64{"bytes 100-199/200": {100, 200}, "bytes 0-0/*": {0, -1}} {
		s, n, ok := parseContentRange(in)
		if !ok || s != want[0] || n != want[1] {
			t.Errorf("%q: %d %d %v", in, s, n, ok)
		}
	}
	if _, _, ok := parseContentRange("nonsense"); ok {
		t.Error("nonsense parsed")
	}
	if clock(760) != "12:40" || clock(2470) != "41:10" || clock(3725) != "1:02:05" {
		t.Errorf("clock: %s %s %s", clock(760), clock(2470), clock(3725))
	}
}
