package runners

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/ACT3ai/ai_processing_server/internal/jobs"
)

func nsfwJob(t *testing.T, params any) *jobs.Job {
	t.Helper()
	b, _ := json.Marshal(params)
	return &jobs.Job{ID: "ns1", Type: "act3.nsfw_check", Payload: jobs.Envelope{Service: "act3.nsfw_check", Params: b}}
}

func nsfwBatch(items ...map[string]any) map[string]any {
	list := []any{}
	for _, it := range items {
		list = append(list, it)
	}
	return map[string]any{
		"schema": NsfwBatchSchema, "mode": "full", "scanners": []string{"clip_laion", "nudenet"},
		"origin": map[string]any{"platform": "act3", "product": "act3_film", "kind": "asset", "ref": "scan-1", "waiting": false},
		"items":  list,
	}
}

// isolate keeps tests off any real scanner on this machine's ports 7126/8000/8001.
func isolateNsfw(t *testing.T, scannerURL string) {
	t.Helper()
	old := DefaultNsfwScannerURLs
	DefaultNsfwScannerURLs = nil
	t.Cleanup(func() { DefaultNsfwScannerURLs = old })
	t.Setenv("APS_NSFW_SCANNER_URL", scannerURL)
	t.Setenv("APS_NSFW_SCANNER_TOKEN", "tok")
}

func TestNsfwBatchFromParams(t *testing.T) {
	ok := map[string]any{"id": "a", "getUrl": "https://s3.example/a.avif?X-Amz-Signature=s", "mimeType": "image/avif"}
	for _, p := range []any{nsfwBatch(ok), map[string]any{"nsfwBatch": nsfwBatch(ok)},
		map[string]any{"renderTask": map[string]any{"nsfwBatch": nsfwBatch(ok)}}} {
		if _, err := NsfwBatchFromParams(nsfwJob(t, p)); err != nil {
			t.Errorf("%v: unexpected %v", p, err)
		}
	}
	many := []map[string]any{}
	for i := range 21 {
		many = append(many, map[string]any{"id": string(rune('a' + i)), "getUrl": "https://s3/x"})
	}
	wtc := nsfwBatch(ok)
	wtc["origin"] = map[string]any{"platform": "wtc", "product": "social"}
	for name, p := range map[string]any{
		"no params":    nil,
		"wrong schema": map[string]any{"schema": "x", "items": []any{ok}},
		"empty":        nsfwBatch(),
		"21 items":     nsfwBatch(many...),
		"no id":        nsfwBatch(map[string]any{"id": " ", "getUrl": "https://s3/x"}),
		"same id":      nsfwBatch(ok, ok),
		"s3 address":   nsfwBatch(map[string]any{"id": "a", "getUrl": "s3://bucket/key"}),
		"bad sha":      nsfwBatch(map[string]any{"id": "a", "getUrl": "https://s3/x", "sha256": "zz"}),
		"bad mode":     map[string]any{"schema": NsfwBatchSchema, "mode": "fast", "items": []any{ok}},
		"wtc origin":   wtc, // the door sets the platform: a social task never runs as act3.nsfw_check
	} {
		if _, err := NsfwBatchFromParams(nsfwJob(t, p)); kindOf(err) != jobs.KindInvalidInput {
			t.Errorf("%s: want invalid_input, got %v", name, err)
		}
	}
}

func TestNsfwScannerMustBeLoopback(t *testing.T) {
	isolateNsfw(t, "http://10.0.0.5:8001")
	if got := nsfwScannerCandidates(); len(got) != 0 {
		t.Fatalf("a non-loopback scanner address survived: %v", got)
	}
	if _, err := findNsfwScanner(context.Background()); kindOf(err) != jobs.KindInfra {
		t.Fatalf("want infra, got %v", err)
	}
}

func TestNsfwCheckNeedsTokenAndScanner(t *testing.T) {
	job := nsfwJob(t, nsfwBatch(map[string]any{"id": "a", "getUrl": "https://s3/x"}))
	isolateNsfw(t, "http://127.0.0.1:1") // nothing listens on port 1
	if err := (NsfwCheck{}).Check(context.Background(), job, Env{}); kindOf(err) != jobs.KindInfra {
		t.Fatalf("scanner down: want infra, got %v", err)
	}
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("APS_NSFW_SCANNER_TOKEN", "")
	if err := (NsfwCheck{}).Check(context.Background(), job, Env{}); kindOf(err) != jobs.KindInfra ||
		!strings.Contains(err.Error(), "nsfw_scanner.token") {
		t.Fatalf("no token: want infra naming the token file, got %v", err)
	}
}

func TestNsfwScannerTokenFromFile(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("APS_NSFW_SCANNER_TOKEN", "")
	if err := os.MkdirAll(filepath.Join(home, ".credentials"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(home, ".credentials", "nsfw_scanner.token"), []byte(" from-file\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if tok, err := nsfwScannerToken(); err != nil || tok != "from-file" {
		t.Fatalf("token file: got %q, %v", tok, err)
	}
	t.Setenv("APS_NSFW_SCANNER_TOKEN", "from-env")
	if tok, _ := nsfwScannerToken(); tok != "from-env" {
		t.Fatalf("the variable wins over the file: got %q", tok)
	}
}

type fakeScanner struct {
	mu        sync.Mutex
	seen      []string // file names posted
	queries   []string
	auth      []string
	status    int    // HTTP status for /detect/image/sync (0 = 200)
	noReports bool   // answer like an old scanner that ignores mode=full
	failName  string // file name answered as an undecodable picture
}

func (f *fakeScanner) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte(`{"api":"ok"}`)) })
	mux.HandleFunc("/detect/image/sync", func(w http.ResponseWriter, r *http.Request) {
		file, hdr, err := r.FormFile("file")
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		io.Copy(io.Discard, file)
		f.mu.Lock()
		f.seen = append(f.seen, hdr.Filename)
		f.queries = append(f.queries, r.URL.RawQuery)
		f.auth = append(f.auth, r.Header.Get("Authorization"))
		f.mu.Unlock()
		if f.status != 0 {
			w.WriteHeader(f.status)
			w.Write([]byte(`{"detail":"nope"}`))
			return
		}
		if hdr.Filename == f.failName {
			w.WriteHeader(500)
			w.Write([]byte(`{"job_id":"j","status":"failed","error":"cannot identify image file '/tmp/x.jpg'"}`))
			return
		}
		res := `{"nsfw_score":0.03,"passed_stage1":false,"detections":[]`
		if !f.noReports {
			res += `,"reports":[{"scanner":"clip_laion","version":"v","status":"ok","scores":{"nsfw":0.03},"labels":[],"durationMs":12},` +
				`{"scanner":"nudenet","version":"nudenet-3.4.2","status":"ok","scores":{"exposed":0},"labels":[],"durationMs":30}]`
		}
		w.Write([]byte(`{"job_id":"j","status":"completed","processing_time_ms":42,"result":` + res + `}}`))
	})
	return mux
}

func storage(t *testing.T, files map[string][]byte) *httptest.Server {
	t.Helper()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("X-Amz-Signature") == "" {
			http.Error(w, "unsigned", 403)
			return
		}
		b, ok := files[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Write(b)
	}))
	t.Cleanup(s.Close)
	return s
}

func runNsfw(t *testing.T, sc *fakeScanner, params any) (*NsfwBatchResult, *Result, error) {
	t.Helper()
	scanner := httptest.NewServer(sc.handler())
	t.Cleanup(scanner.Close)
	isolateNsfw(t, scanner.URL)
	work := t.TempDir()
	env := Env{WorkDir: work, OutDir: filepath.Join(work, "out")}
	res, err := (NsfwCheck{}).Run(context.Background(), nsfwJob(t, params), env, &nopRep{})
	if err != nil {
		return nil, nil, err
	}
	b, rerr := os.ReadFile(res.Outputs[0].Path)
	if rerr != nil {
		t.Fatal(rerr)
	}
	var out NsfwBatchResult
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	if left, _ := os.ReadDir(filepath.Join(work, "pictures")); len(left) != 0 {
		t.Errorf("downloaded pictures were not deleted: %d left", len(left))
	}
	return &out, res, nil
}

func TestNsfwCheckRun(t *testing.T) {
	pic := []byte("\x00\x00\x00\x1cftypavif-not-really-a-picture")
	sum := sha256.Sum256(pic)
	st := storage(t, map[string][]byte{"/a.avif": pic, "/b.jpg": []byte("jpeg"), "/c.png": []byte("png"), "/bad.jpg": []byte("x")})
	sign := "?X-Amz-Signature=SECRET123"
	sc := &fakeScanner{failName: "04.jpg"}
	out, res, err := runNsfw(t, sc, nsfwBatch(
		map[string]any{"id": "a", "getUrl": st.URL + "/a.avif" + sign, "mimeType": "image/avif", "sha256": hex.EncodeToString(sum[:])},
		map[string]any{"id": "b", "getUrl": st.URL + "/b.jpg" + sign, "sha256": strings.Repeat("0", 64)},
		map[string]any{"id": "gone", "getUrl": st.URL + "/missing.png" + sign},
		map[string]any{"id": "c", "getUrl": st.URL + "/c.png" + sign, "mimeType": "image/png"},
		map[string]any{"id": "bad", "getUrl": st.URL + "/bad.jpg" + sign, "mimeType": "image/jpeg"},
	))
	if err != nil {
		t.Fatal(err)
	}
	if out.Schema != NsfwBatchResultSchema || len(out.Items) != 5 {
		t.Fatalf("bad result: %+v", out)
	}
	var origin map[string]any
	if err := json.Unmarshal(out.Origin, &origin); err != nil || origin["ref"] != "scan-1" || origin["product"] != "act3_film" {
		t.Errorf("origin not copied unchanged: %s", out.Origin)
	}
	byID := map[string]NsfwItemResult{}
	for _, it := range out.Items {
		byID[it.ID] = it
	}
	if a := byID["a"]; !a.OK || len(a.Reports) != 2 || a.Sha256 != hex.EncodeToString(sum[:]) || a.Bytes != int64(len(pic)) {
		t.Errorf("a: %+v", a)
	}
	if b := byID["b"]; b.OK || b.Code != NsfwCodeHashMismatch || !b.Permanent {
		t.Errorf("b (wrong hash): %+v", b)
	}
	if g := byID["gone"]; g.OK || g.Code != NsfwCodeMissing || !g.Permanent {
		t.Errorf("gone: %+v", g)
	}
	if c := byID["c"]; !c.OK {
		t.Errorf("c: %+v", c)
	}
	if bad := byID["bad"]; bad.OK || bad.Code != NsfwCodeUndecodable || !bad.Permanent {
		t.Errorf("bad: %+v", bad)
	}
	raw, _ := json.Marshal(out)
	if strings.Contains(string(raw), "SECRET123") {
		t.Errorf("the presigned signature leaked into the result: %s", raw)
	}
	if strings.Contains(string(raw), "null") {
		t.Errorf("the result carries a null (contract: leave the field out): %s", raw)
	}
	// hash mismatch and the missing file never reach the scanner; the others do, with mode=full and our token
	if strings.Join(sc.seen, ",") != "00.avif,03.png,04.jpg" {
		t.Errorf("scanner saw %v", sc.seen)
	}
	for i, q := range sc.queries {
		if q != "mode=full&product=act3_film" || sc.auth[i] != "Bearer tok" {
			t.Errorf("call %d: query %q auth %q", i, q, sc.auth[i])
		}
	}
	if res.Outputs[0].Name != "nsfw_batch" || res.Outputs[0].ContentType != "application/json" {
		t.Errorf("output: %+v", res.Outputs[0])
	}
}

func TestNsfwCheckScannerProblemsFailTheBatch(t *testing.T) {
	st := storage(t, map[string][]byte{"/a.jpg": []byte("jpeg")})
	batch := nsfwBatch(map[string]any{"id": "a", "getUrl": st.URL + "/a.jpg?X-Amz-Signature=s"})
	if _, _, err := runNsfw(t, &fakeScanner{status: 401}, batch); kindOf(err) != jobs.KindInfra {
		t.Fatalf("token refused: want infra for the whole batch, got %v", err)
	}
}

func TestNsfwCheckOldScannerIsNeverClean(t *testing.T) {
	st := storage(t, map[string][]byte{"/a.jpg": []byte("jpeg")})
	out, _, err := runNsfw(t, &fakeScanner{noReports: true},
		nsfwBatch(map[string]any{"id": "a", "getUrl": st.URL + "/a.jpg?X-Amz-Signature=s"}))
	if err != nil {
		t.Fatal(err)
	}
	if it := out.Items[0]; it.OK || it.Code != NsfwCodeScanFailed || it.Permanent {
		t.Fatalf("an answer without reports must fail, retryably: %+v", it)
	}
}

func TestNsfwCheckExpiredAddressIsRetryable(t *testing.T) {
	st := storage(t, map[string][]byte{"/a.jpg": []byte("jpeg")})
	out, _, err := runNsfw(t, &fakeScanner{}, nsfwBatch(map[string]any{"id": "a", "getUrl": st.URL + "/a.jpg"})) // unsigned → 403
	if err != nil {
		t.Fatal(err)
	}
	if it := out.Items[0]; it.OK || it.Code != NsfwCodeGetFailed || it.Permanent {
		t.Fatalf("403 must be retryable (appsrv presigns again): %+v", it)
	}
}

func TestNsfwCheckIsRegistered(t *testing.T) {
	if _, ok := All()["nsfw_check"]; !ok {
		t.Fatal("nsfw_check is not in runners.All()")
	}
}
