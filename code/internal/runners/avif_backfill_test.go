package runners

import (
	"bytes"
	"context"
	"encoding/json"
	"image"
	"image/color"
	"image/jpeg"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/ACT3ai/ai_processing_server/internal/hardware"
	"github.com/ACT3ai/ai_processing_server/internal/jobs"
)

func avifItem(base, id string) map[string]any {
	return map[string]any{"assetId": id, "getUrl": base + "/o/" + id + ".jpg?X-Amz-Signature=a&b=1", "putUrl": base + "/o/" + id + ".jpg.avif?X-Amz-Signature=c",
		"putContentType": "image/avif", "origBytes": 100, "setting": map[string]any{"quality": 90, "chromaSubsampling": "4:4:4", "effort": 4}, "minSsimulacra2": 85}
}

func avifJob(t *testing.T, params any) *jobs.Job {
	t.Helper()
	b, _ := json.Marshal(params)
	return &jobs.Job{ID: "av1", Type: "act3.avif_backfill", Payload: jobs.Envelope{Service: "act3.avif_backfill", Params: b}}
}

func avifEnv(bin string) Env {
	return Env{Engines: map[string]*hardware.Engine{"act3_avif_backfill": {Path: bin, Version: "unknown"}}}
}

func TestAvifBackfillCheck(t *testing.T) {
	ctx := context.Background()
	batch := map[string]any{"schema": AvifBatchSchema, "items": []any{avifItem("https://s3.example", "a")}}
	for _, p := range []any{batch, map[string]any{"avifBatch": batch}, map[string]any{"renderTask": map[string]any{"avifBatch": batch}},
		map[string]any{"renderTask": batch}} {
		if err := (AvifBackfill{}).Check(ctx, avifJob(t, p), avifEnv("/x/act3-avif-backfill")); err != nil {
			t.Errorf("%v: unexpected %v", p, err)
		}
	}
	many := []any{}
	for range 21 {
		many = append(many, avifItem("https://s3", "a"))
	}
	noURL := avifItem("https://s3", "a")
	noURL["getUrl"] = "s3://bucket/key"
	noID := avifItem("https://s3", "")
	// the DB-side renderTask (keys, no URLs) is not what a server can run
	dbTask := map[string]any{"renderTask": map[string]any{"renderType": "avif_backfill", "schema": AvifBatchSchema,
		"items": []any{map[string]any{"assetId": "a", "key": "k.jpg", "targetKey": "k.jpg.avif"}}}}
	for name, p := range map[string]any{
		"no params": nil, "wrong schema": map[string]any{"schema": "x", "items": []any{avifItem("https://s3", "a")}},
		"empty": map[string]any{"schema": AvifBatchSchema, "items": []any{}}, "21 items": map[string]any{"schema": AvifBatchSchema, "items": many},
		"not a URL": map[string]any{"schema": AvifBatchSchema, "items": []any{noURL}}, "no assetId": map[string]any{"schema": AvifBatchSchema, "items": []any{noID}},
		"db task": dbTask, "array": []int{1},
	} {
		j := avifJob(t, p)
		if p == nil {
			j.Payload.Params = nil
		}
		if err := (AvifBackfill{}).Check(ctx, j, avifEnv("/x/b")); kindOf(err) != jobs.KindInvalidInput {
			t.Errorf("%s: want invalid_input, got %v", name, err)
		}
	}
	withInput := avifJob(t, batch)
	withInput.Payload.Inputs = []jobs.Input{{Name: "x"}}
	if err := (AvifBackfill{}).Check(ctx, withInput, avifEnv("/x/b")); kindOf(err) != jobs.KindInvalidInput {
		t.Errorf("inputs: want invalid_input, got %v", err)
	}
	if err := (AvifBackfill{}).Check(ctx, avifJob(t, batch), Env{Engines: map[string]*hardware.Engine{}}); kindOf(err) != jobs.KindInfra {
		t.Errorf("no binary: want infra, got %v", err)
	}
	old := curlPath
	curlPath = func() (string, error) { return "", os.ErrNotExist }
	defer func() { curlPath = old }()
	if err := (AvifBackfill{}).Check(ctx, avifJob(t, batch), avifEnv("/x/b")); kindOf(err) != jobs.KindInfra {
		t.Errorf("no curl: want infra, got %v", err)
	}
}

func TestAvifBackfillCommand(t *testing.T) {
	got := strings.Join(AvifBackfillCommand("/w", "/w/out", "/usr/bin/curl", 8), " ")
	want := "run --batch /w/batch.json --out /w/out/avif_batch.json --work /w/scratch --threads 8 --jobs 4 --curl /usr/bin/curl"
	if got != filepath.FromSlash(want) && got != want {
		t.Fatalf("got %q", got)
	}
	if got := strings.Join(AvifBackfillCommand("/w", "/w/out", "", 0), " "); strings.Contains(got, "--threads") || strings.Contains(got, "--curl") {
		t.Fatalf("no slot cores, no curl: %q", got)
	}
}

// fakeAvifBin writes a shell script that prints progress, writes the result and exits with code.
func fakeAvifBin(t *testing.T, code int, result string) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("shell fake")
	}
	dir := t.TempDir()
	p := filepath.Join(dir, "act3-avif-backfill")
	script := `#!/bin/sh
out=""
while [ $# -gt 0 ]; do [ "$1" = "--out" ] && out="$2"; shift; done
echo "progress 1/2 a ok q93 s88" >&2
echo "progress 2/2 b fail GET the original: HTTP 403" >&2
[ -n '` + result + `' ] && printf '%s' '` + result + `' > "$out"
echo '{"ok":true,"command":"run","done":1}'
exit ` + string(rune('0'+code)) + "\n"
	if err := os.WriteFile(p, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

func avifRunEnv(t *testing.T, bin string) Env {
	work := t.TempDir()
	env := avifEnv(bin)
	env.WorkDir, env.OutDir, env.Slot = work, filepath.Join(work, "out"), jobs.Slot{Cores: 4}
	return env
}

func TestAvifBackfillRunFake(t *testing.T) {
	batch := map[string]any{"schema": AvifBatchSchema, "items": []any{avifItem("https://s3", "a"), avifItem("https://s3", "b")}}
	res := `{"schema":"act3.avif_batch_result.v1","server":"x","runtimeMs":5,"items":[{"assetId":"a","ok":true},{"assetId":"b","ok":false,"reason":"HTTP 403"}]}`
	bin := fakeAvifBin(t, 0, res)
	env := avifRunEnv(t, bin)
	rep := &nopRep{}
	r, err := (AvifBackfill{}).Run(context.Background(), avifJob(t, map[string]any{"avifBatch": batch}), env, rep)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Outputs) != 1 || r.Outputs[0].Name != "avif_batch" || r.Outputs[0].ContentType != "application/json" {
		t.Fatalf("outputs %+v", r.Outputs)
	}
	if b, _ := os.ReadFile(r.Outputs[0].Path); string(b) != res {
		t.Fatalf("output %s", b)
	}
	if d := r.Data.(map[string]any); d["done"] != 1 || d["failed"] != 1 {
		t.Fatalf("data %+v", d)
	}
	if rep.last != 1 {
		t.Fatalf("progress %v", rep.last)
	}
	// the batch file is the inner batch, and the binary ran from the job's own copy
	var got map[string]any
	b, _ := os.ReadFile(filepath.Join(env.WorkDir, "batch.json"))
	if json.Unmarshal(b, &got) != nil || got["schema"] != AvifBatchSchema {
		t.Fatalf("batch.json %s", b)
	}
	if _, err := os.Stat(filepath.Join(env.WorkDir, "bin", "act3-avif-backfill")); err != nil {
		t.Fatalf("binary not frozen into the job: %v", err)
	}

	for code, kind := range map[int]jobs.ErrorKind{2: jobs.KindInvalidInput, 3: jobs.KindTransient, 1: jobs.KindTransient} {
		env := avifRunEnv(t, fakeAvifBin(t, code, ""))
		_, err := (AvifBackfill{}).Run(context.Background(), avifJob(t, batch), env, &nopRep{})
		if kindOf(err) != kind {
			t.Errorf("exit %d: want %s, got %v", code, kind, err)
		}
	}
	// exit 0 but no result file: internal
	env = avifRunEnv(t, fakeAvifBin(t, 0, ""))
	if _, err := (AvifBackfill{}).Run(context.Background(), avifJob(t, batch), env, &nopRep{}); kindOf(err) != jobs.KindInternal {
		t.Errorf("no result: want internal, got %v", err)
	}
}

// Runs the real render task ($ACT3_MOTION_BIN_DIR or render_tasks/target/release) against a local GET/PUT server.
func TestAvifBackfillRunReal(t *testing.T) {
	if testing.Short() {
		t.Skip("short")
	}
	bin := ""
	for _, c := range hardware.MotionBinCandidates("act3-avif-backfill") {
		c = strings.Replace(c, "~", os.Getenv("HOME"), 1)
		if _, err := os.Stat(c); err == nil {
			bin = c
			break
		}
	}
	if bin == "" {
		t.Skip("act3-avif-backfill not built (build ~/BGit/all/film/code/render_tasks or set ACT3_MOTION_BIN_DIR)")
	}
	if _, err := curlPath(); err != nil {
		t.Skip("no curl")
	}
	img := image.NewRGBA(image.Rect(0, 0, 320, 180))
	for y := range 180 {
		for x := range 320 {
			img.Set(x, y, color.RGBA{uint8(x * 255 / 320), uint8(y * 255 / 180), uint8((x ^ y) & 0xff), 255})
		}
	}
	var jb bytes.Buffer
	if err := jpeg.Encode(&jb, img, &jpeg.Options{Quality: 95}); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	puts := map[string][]byte{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			if r.URL.Path != "/o/a.jpg" {
				http.NotFound(w, r)
				return
			}
			_, _ = w.Write(jb.Bytes())
		case http.MethodPut:
			b, _ := io.ReadAll(r.Body)
			if r.Header.Get("Content-Type") != "image/avif" {
				http.Error(w, "content type", http.StatusBadRequest)
				return
			}
			mu.Lock()
			puts[r.URL.Path] = b
			mu.Unlock()
		}
	}))
	defer srv.Close()
	it := avifItem(srv.URL, "a")
	it["origBytes"] = jb.Len()
	batch := map[string]any{"schema": AvifBatchSchema, "items": []any{it, avifItem(srv.URL, "missing")}}
	env := avifRunEnv(t, bin)
	r, err := (AvifBackfill{}).Run(context.Background(), avifJob(t, batch), env, &nopRep{})
	if err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(r.Outputs[0].Path)
	var res struct {
		Schema string `json:"schema"`
		Items  []struct {
			AssetID     string  `json:"assetId"`
			OK          bool    `json:"ok"`
			Reason      string  `json:"reason"`
			AvifBytes   int     `json:"avifBytes"`
			Width       int     `json:"width"`
			Ssimulacra2 float64 `json:"ssimulacra2"`
		} `json:"items"`
	}
	if err := json.Unmarshal(b, &res); err != nil || res.Schema != AvifBatchResultSchema || len(res.Items) != 2 {
		t.Fatalf("result %v %s", err, b)
	}
	a := res.Items[0]
	if !a.OK || a.Width != 320 || a.Ssimulacra2 < 85 || a.AvifBytes != len(puts["/o/a.jpg.avif"]) || !bytes.Equal(puts["/o/a.jpg.avif"][4:12], []byte("ftypavif")) {
		t.Fatalf("item a %+v (put %d bytes)", a, len(puts["/o/a.jpg.avif"]))
	}
	if res.Items[1].OK || !strings.Contains(res.Items[1].Reason, "404") {
		t.Fatalf("missing item %+v", res.Items[1])
	}
}
