package runners

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/ACT3ai/ai_processing_server/internal/jobs"
)

// NsfwCheck is the runner behind act3.nsfw_check: the picture NSFW scan of ACT3 uploads, run on our own render
// servers (BPC first; never the B5090). Spec: ~/BGit/all/film/pm/subp/nsfw/image/image_nsfw_scanner.mdx §10 and §24.7
// (step 1: a Go runner in front of today's Python scanner service, ACT3ai/jfksocial-nsfw-detect, on the same machine).
//
// No inputs: the job params are the manifest's nsfwBatch, schema act3.nsfw_check_batch.v1 — up to 20 items, each with a
// presigned GET of the picture (6 h expiry, never stored). For each item the runner downloads the file, checks its
// SHA-256 when the batch gives one, posts it to the scanner's POST /detect/image/sync?mode=full on loopback, and keeps
// every scanner's report. One output, `nsfw_batch` (application/json, schema act3.nsfw_check_batch_result.v1), which
// appsrv reads into content_scan_report.
//
// Rules (§24.7): the scanner is called only on loopback; one bad picture fails alone (ok:false with a code and whether
// trying again could help); the scanner being down or refusing our token fails the whole batch as infra, so the batch is
// sent again later and nothing is recorded as clean. `origin` is copied into the result unchanged and never changes the
// scan; its platform must be act3 on this service (the door sets the platform, not the sender: §24.5).
//
// Not reattachable: a batch is seconds to minutes, and scanning again after a restart is harmless (appsrv keeps one
// report per scan, scanner and version).
//
// VIDEO (nsfw_check_video.go): the same runner takes ONE video per job, schema act3.nsfw_check_video.v1, on its own
// service act3.nsfw_check_video (video spec §10.1, §27.1); each kind is refused on the other's service.
type NsfwCheck struct{}

// Contract names. Keep them in step with ~/BGit/all/film/code/render_tasks/nsfw_check/contract/.
const (
	NsfwBatchSchema       = "act3.nsfw_check_batch.v1"
	NsfwBatchResultSchema = "act3.nsfw_check_batch_result.v1"
	NsfwBatchMaxItems     = 20
	// NsfwMaxPictureBytes caps one download (a picture, not a video). Bigger is refused as too_large, permanently.
	NsfwMaxPictureBytes = 100 << 20
)

// DefaultNsfwScannerURLs, tried in order: the HOST port docker-compose.prod.yml publishes ("7126:8001"), the API port
// when the service runs outside Docker in prod (8001), and local runs (8000).
var DefaultNsfwScannerURLs = []string{"http://127.0.0.1:7126", "http://127.0.0.1:8001", "http://127.0.0.1:8000"}

// ProfileNsfwCheck: nothing worth saving mid-batch; stop at once.
var ProfileNsfwCheck = CancelProfile{Name: "nsfw_check", Grace: 3 * time.Second}

// NsfwItem is one picture to scan.
type NsfwItem struct {
	ID       string `json:"id"`
	Sha256   string `json:"sha256,omitempty"`
	MimeType string `json:"mimeType,omitempty"`
	GetURL   string `json:"getUrl"`
}

// NsfwBatch is the task: act3.nsfw_check_batch.v1.
type NsfwBatch struct {
	Schema   string          `json:"schema"`
	Origin   json.RawMessage `json:"origin,omitempty"`
	Mode     string          `json:"mode,omitempty"`
	Scanners []string        `json:"scanners,omitempty"`
	Items    []NsfwItem      `json:"items"`
}

// NsfwItemResult is one picture's answer. A failure carries code and permanent; never null fields (contract rule).
type NsfwItemResult struct {
	ID        string            `json:"id"`
	OK        bool              `json:"ok"`
	Sha256    string            `json:"sha256,omitempty"`
	Bytes     int64             `json:"bytes,omitempty"`
	Reports   []json.RawMessage `json:"reports,omitempty"`
	Code      string            `json:"code,omitempty"`
	Permanent bool              `json:"permanent,omitempty"`
	Reason    string            `json:"reason,omitempty"`
	MS        int64             `json:"ms,omitempty"`
}

// NsfwBatchResult is the output: act3.nsfw_check_batch_result.v1.
type NsfwBatchResult struct {
	Schema    string           `json:"schema"`
	Origin    json.RawMessage  `json:"origin,omitempty"`
	Server    string           `json:"server,omitempty"`
	Scanner   string           `json:"scanner,omitempty"`
	RuntimeMS int64            `json:"runtimeMs"`
	Items     []NsfwItemResult `json:"items"`
}

// Item failure codes. Permanent: trying the same picture again gives the same answer.
const (
	NsfwCodeMissing      = "missing"       // the address answered 404 / 410
	NsfwCodeTooLarge     = "too_large"     // over NsfwMaxPictureBytes
	NsfwCodeHashMismatch = "hash_mismatch" // the bytes are not the picture appsrv meant
	NsfwCodeUndecodable  = "undecodable"   // the scanner could not open it as a picture
	NsfwCodeGetFailed    = "get_failed"    // transient: network, 5xx, expired address (appsrv presigns again)
	NsfwCodeScanFailed   = "scan_failed"   // transient: the scanner answered but the scan did not finish
)

func (NsfwCheck) Name() string { return "nsfw_check" }

// nsfwTaskJSON finds the task in the job params: the task itself, {nsfwBatch: ...}, {nsfwVideo: ...} or
// {renderTask: ...} (as the AVIF batch does), and returns it with its schema.
func nsfwTaskJSON(job *jobs.Job) (json.RawMessage, string, error) {
	if len(job.Payload.Params) == 0 {
		return nil, "", jobs.Errf(jobs.KindInvalidInput, "nsfw_check needs the task (%s or %s) in params",
			NsfwBatchSchema, NsfwVideoSchema)
	}
	raw := json.RawMessage(job.Payload.Params)
	for range 3 {
		var w struct {
			NsfwBatch  json.RawMessage `json:"nsfwBatch"`
			NsfwVideo  json.RawMessage `json:"nsfwVideo"`
			RenderTask json.RawMessage `json:"renderTask"`
		}
		if err := json.Unmarshal(raw, &w); err != nil {
			return nil, "", jobs.Wrap(jobs.KindInvalidInput, err, "params are not a JSON object")
		}
		switch {
		case len(w.NsfwBatch) > 0 && string(w.NsfwBatch) != "null":
			raw = w.NsfwBatch
		case len(w.NsfwVideo) > 0 && string(w.NsfwVideo) != "null":
			raw = w.NsfwVideo
		case len(w.RenderTask) > 0 && string(w.RenderTask) != "null":
			raw = w.RenderTask
		default:
			var head struct {
				Schema string `json:"schema"`
			}
			_ = json.Unmarshal(raw, &head)
			return raw, head.Schema, nil
		}
	}
	var head struct {
		Schema string `json:"schema"`
	}
	_ = json.Unmarshal(raw, &head)
	return raw, head.Schema, nil
}

// checkNsfwService keeps each kind on its own service (video spec §10.1, §27.1): a video on the picture service would
// hold a picture slot for hours, and a picture batch on the video service would wait behind films. An empty service
// (direct runs, tests) takes either.
func checkNsfwService(job *jobs.Job, schema string) error {
	svc := job.Payload.Service
	switch {
	case svc == NsfwPictureService && schema == NsfwVideoSchema:
		return jobs.Errf(jobs.KindInvalidInput, "a video task (%s) must run as %s, not %s", schema, NsfwVideoService, svc)
	case svc == NsfwVideoService && schema != NsfwVideoSchema:
		return jobs.Errf(jobs.KindInvalidInput, "%s runs video tasks (%s) only, got %q", svc, NsfwVideoSchema, schema)
	}
	return nil
}

// checkNsfwOrigin: the door sets the platform; this runner's services are act3's (§24.5).
func checkNsfwOrigin(origin json.RawMessage) error {
	if len(origin) == 0 || string(origin) == "null" {
		return nil
	}
	var o struct {
		Platform string `json:"platform"`
	}
	if err := json.Unmarshal(origin, &o); err != nil {
		return jobs.Wrap(jobs.KindInvalidInput, err, "origin is not a JSON object")
	}
	if o.Platform != "" && o.Platform != "act3" {
		return jobs.Errf(jobs.KindInvalidInput, "origin.platform %q cannot run as act3.nsfw_check", o.Platform)
	}
	return nil
}

// NsfwBatchFromParams finds the picture batch in the job params and validates it. Accepts the batch itself,
// {nsfwBatch: ...} or {renderTask: ...}, as the AVIF batch does.
func NsfwBatchFromParams(job *jobs.Job) (*NsfwBatch, error) {
	raw, _, err := nsfwTaskJSON(job)
	if err != nil {
		return nil, err
	}
	var b NsfwBatch
	if err := json.Unmarshal(raw, &b); err != nil {
		return nil, jobs.Wrap(jobs.KindInvalidInput, err, "the batch does not match "+NsfwBatchSchema)
	}
	if b.Schema != NsfwBatchSchema {
		return nil, jobs.Errf(jobs.KindInvalidInput, "the batch schema is %q, expected %s", b.Schema, NsfwBatchSchema)
	}
	if b.Mode != "" && b.Mode != "full" && b.Mode != "default" {
		return nil, jobs.Errf(jobs.KindInvalidInput, "mode %q is not full or default", b.Mode)
	}
	if len(b.Items) == 0 || len(b.Items) > NsfwBatchMaxItems {
		return nil, jobs.Errf(jobs.KindInvalidInput, "the batch has %d items (1 to %d)", len(b.Items), NsfwBatchMaxItems)
	}
	if err := checkNsfwOrigin(b.Origin); err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	for i, it := range b.Items {
		if strings.TrimSpace(it.ID) == "" {
			return nil, jobs.Errf(jobs.KindInvalidInput, "item %d has no id", i)
		}
		if seen[it.ID] {
			return nil, jobs.Errf(jobs.KindInvalidInput, "item %d repeats id %s", i, it.ID)
		}
		seen[it.ID] = true
		if !strings.HasPrefix(it.GetURL, "https://") && !strings.HasPrefix(it.GetURL, "http://") {
			return nil, jobs.Errf(jobs.KindInvalidInput, "item %d (%s) getUrl is not an http(s) URL", i, it.ID)
		}
		if it.Sha256 != "" {
			if _, err := hex.DecodeString(it.Sha256); err != nil || len(it.Sha256) != 64 {
				return nil, jobs.Errf(jobs.KindInvalidInput, "item %d (%s) sha256 is not 64 hex characters", i, it.ID)
			}
		}
	}
	return &b, nil
}

// productOf reads origin.product, defaulting to act3_film (the only product on this service today).
func productOf(origin json.RawMessage) string {
	var o struct {
		Product string `json:"product"`
	}
	if len(origin) > 0 && json.Unmarshal(origin, &o) == nil && o.Product != "" {
		return o.Product
	}
	return "act3_film"
}

// nsfwScannerCandidates: APS_NSFW_SCANNER_URL first, then the defaults. Only loopback addresses survive.
func nsfwScannerCandidates() []string {
	var out []string
	add := func(u string) {
		u = strings.TrimRight(strings.TrimSpace(u), "/")
		if u == "" || checkNsfwLoopback(u) != nil {
			return
		}
		for _, c := range out {
			if c == u {
				return
			}
		}
		out = append(out, u)
	}
	add(os.Getenv("APS_NSFW_SCANNER_URL"))
	for _, d := range DefaultNsfwScannerURLs {
		add(d)
	}
	return out
}

// checkNsfwLoopback refuses any scanner address that is not this machine (§24.7: the runner calls the scanner only at
// 127.0.0.1).
func checkNsfwLoopback(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("scanner URL %q is not an http(s) URL", raw)
	}
	if h := u.Hostname(); h != "127.0.0.1" && h != "localhost" && h != "::1" {
		return fmt.Errorf("scanner URL must be loopback, got %q", h)
	}
	return nil
}

// nsfwHTTP is swapped by tests.
var nsfwHTTP = &http.Client{Timeout: 6 * time.Minute}

// findNsfwScanner returns the first loopback scanner whose /health answers 200 (API, Redis and the detect worker up).
func findNsfwScanner(ctx context.Context) (string, error) {
	cands := nsfwScannerCandidates()
	if len(cands) == 0 {
		return "", jobs.Errf(jobs.KindInfra, "no loopback NSFW scanner address (APS_NSFW_SCANNER_URL must be 127.0.0.1, localhost or ::1)")
	}
	var problems []string
	for _, base := range cands {
		c, cancel := context.WithTimeout(ctx, 5*time.Second)
		req, err := http.NewRequestWithContext(c, http.MethodGet, base+"/health", nil)
		if err != nil {
			cancel()
			problems = append(problems, base+": "+err.Error())
			continue
		}
		resp, err := nsfwHTTP.Do(req)
		if err != nil {
			cancel()
			problems = append(problems, base+": "+err.Error())
			continue
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		cancel()
		if resp.StatusCode == http.StatusOK {
			return base, nil
		}
		problems = append(problems, fmt.Sprintf("%s: /health HTTP %d %s", base, resp.StatusCode, strings.TrimSpace(string(body))))
	}
	return "", jobs.Errf(jobs.KindInfra, "the NSFW scanner service is not answering on this server (%s)", strings.Join(problems, "; "))
}

// NsfwScannerTokenFile is where the scanner service's API_TOKEN is kept on a render server, like the local API's token
// (~/.credentials/ai_processing_server_local.token): a file, because the OS service (launchd, systemd user unit,
// scheduled task) does not carry the owner's shell variables. APS_NSFW_SCANNER_TOKEN, when set, wins.
const NsfwScannerTokenFile = "~/.credentials/nsfw_scanner.token"

// nsfwScannerToken is the bearer token for the local scanner: APS_NSFW_SCANNER_TOKEN, else NsfwScannerTokenFile.
func nsfwScannerToken() (string, error) {
	if t := strings.TrimSpace(os.Getenv("APS_NSFW_SCANNER_TOKEN")); t != "" {
		return t, nil
	}
	p := NsfwScannerTokenFile
	if home, err := os.UserHomeDir(); err == nil {
		p = filepath.Join(home, strings.TrimPrefix(NsfwScannerTokenFile, "~/"))
	}
	b, err := os.ReadFile(p)
	if t := strings.TrimSpace(string(b)); err == nil && t != "" {
		return t, nil
	}
	return "", jobs.Errf(jobs.KindInfra,
		"no NSFW scanner token on this server: put the scanner service's API_TOKEN in %s (or set APS_NSFW_SCANNER_TOKEN)", NsfwScannerTokenFile)
}

func (NsfwCheck) Check(ctx context.Context, job *jobs.Job, env Env) error {
	_, schema, err := nsfwTaskJSON(job)
	if err != nil {
		return err
	}
	if err := checkNsfwService(job, schema); err != nil {
		return err
	}
	if schema == NsfwVideoSchema {
		t, err := NsfwVideoFromParams(job)
		if err != nil {
			return err
		}
		if err := checkNsfwVideoDisk(env.WorkDir, t.Item.Bytes); err != nil {
			return err
		}
	} else if _, err := NsfwBatchFromParams(job); err != nil {
		return err
	}
	if n := len(job.Payload.Inputs); n != 0 {
		return jobs.Errf(jobs.KindInvalidInput, "nsfw_check takes no inputs (the batch carries presigned URLs), got %d", n)
	}
	if _, err := nsfwScannerToken(); err != nil {
		return err
	}
	_, err = findNsfwScanner(ctx)
	return err
}

func (n NsfwCheck) Run(ctx context.Context, job *jobs.Job, env Env, rep Reporter) (*Result, error) {
	_, schema, err := nsfwTaskJSON(job)
	if err != nil {
		return nil, err
	}
	if err := checkNsfwService(job, schema); err != nil {
		return nil, err
	}
	if schema == NsfwVideoSchema {
		return n.runVideo(ctx, job, env, rep)
	}
	b, err := NsfwBatchFromParams(job)
	if err != nil {
		return nil, err
	}
	token, err := nsfwScannerToken()
	if err != nil {
		return nil, err
	}
	rep.Stage("prepare")
	base, err := findNsfwScanner(ctx)
	if err != nil {
		return nil, err
	}
	dl := filepath.Join(env.WorkDir, "pictures")
	if err := os.MkdirAll(dl, 0o700); err != nil {
		return nil, jobs.Wrap(jobs.KindInfra, err, "make the download folder")
	}
	if err := os.MkdirAll(env.OutDir, 0o700); err != nil {
		return nil, jobs.Wrap(jobs.KindInfra, err, "make the output folder")
	}
	mode := b.Mode
	if mode == "" {
		mode = "full"
	}
	product := productOf(b.Origin)
	host, _ := os.Hostname()

	rep.Stage("scan")
	t0 := time.Now()
	res := NsfwBatchResult{Schema: NsfwBatchResultSchema, Origin: b.Origin, Server: host, Scanner: base}
	failed := 0
	for i, it := range b.Items {
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		ir, batchErr := scanNsfwItem(ctx, base, token, mode, product, dl, i, it)
		if batchErr != nil {
			return nil, batchErr
		}
		if !ir.OK {
			failed++
			rep.Log(fmt.Sprintf("nsfw_check: item %s failed: %s (%s)", it.ID, ir.Code, ir.Reason))
		}
		res.Items = append(res.Items, ir)
		rep.Progress(float64(i+1)/float64(len(b.Items)), fmt.Sprintf("%d/%d pictures (%d failed)", i+1, len(b.Items), failed))
	}
	res.RuntimeMS = time.Since(t0).Milliseconds()

	out, err := writeJSONOutput(env, "nsfw_batch", res)
	if err != nil {
		return nil, err
	}
	data := map[string]any{"schema": res.Schema, "items": len(res.Items), "done": len(res.Items) - failed, "failed": failed,
		"runtime_ms": res.RuntimeMS, "product": product}
	out.Meta = data
	return &Result{Outputs: []jobs.Output{out}, Data: data}, nil
}

// scanNsfwItem scans one picture. An item problem comes back as ok:false; a problem with the scanner itself (down, wrong
// token) comes back as the batch error, so nothing is recorded for this batch and it runs again later.
func scanNsfwItem(ctx context.Context, base, token, mode, product, dir string, i int, it NsfwItem) (NsfwItemResult, error) {
	t0 := time.Now()
	r := NsfwItemResult{ID: it.ID}
	fail := func(code string, permanent bool, reason string) (NsfwItemResult, error) {
		r.OK, r.Code, r.Permanent, r.Reason, r.MS = false, code, permanent, reason, time.Since(t0).Milliseconds()
		return r, nil
	}
	name := fmt.Sprintf("%02d%s", i, nsfwExt(it))
	p := filepath.Join(dir, name)
	defer os.Remove(p)

	sum, n, code, permanent, err := downloadNsfwItem(ctx, it.GetURL, p)
	if err != nil {
		if ctx.Err() != nil {
			return r, context.Cause(ctx)
		}
		return fail(code, permanent, err.Error())
	}
	r.Sha256, r.Bytes = sum, n
	if it.Sha256 != "" && !strings.EqualFold(it.Sha256, sum) {
		return fail(NsfwCodeHashMismatch, true, "downloaded bytes do not match the batch's sha256")
	}

	body, status, err := postNsfwScan(ctx, base, token, mode, product, name, p)
	if err != nil {
		if ctx.Err() != nil {
			return r, context.Cause(ctx)
		}
		return r, jobs.Wrap(jobs.KindInfra, err, "the NSFW scanner stopped answering mid-batch")
	}
	switch {
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return r, jobs.Errf(jobs.KindInfra, "the NSFW scanner refused APS_NSFW_SCANNER_TOKEN (HTTP %d)", status)
	case status == http.StatusBadRequest || status == http.StatusRequestEntityTooLarge:
		return fail(NsfwCodeUndecodable, true, fmt.Sprintf("scanner HTTP %d: %s", status, trimBody(body)))
	}
	var ans struct {
		Status string `json:"status"`
		Error  string `json:"error"`
		Result *struct {
			Reports []json.RawMessage `json:"reports"`
		} `json:"result"`
	}
	if err := json.Unmarshal(body, &ans); err != nil {
		return fail(NsfwCodeScanFailed, false, fmt.Sprintf("scanner HTTP %d, not JSON: %s", status, trimBody(body)))
	}
	if ans.Status == "completed" && ans.Result != nil && len(ans.Result.Reports) > 0 {
		r.OK, r.Reports, r.MS = true, ans.Result.Reports, time.Since(t0).Milliseconds()
		return r, nil
	}
	if ans.Status == "completed" {
		// An old scanner that ignores mode=full answers without reports: never treat that as a clean scan.
		return fail(NsfwCodeScanFailed, false, "the scanner answered without per-scanner reports (update jfksocial-nsfw-detect)")
	}
	if isDecodeError(ans.Error) {
		return fail(NsfwCodeUndecodable, true, ans.Error)
	}
	return fail(NsfwCodeScanFailed, false, strings.TrimSpace(ans.Status+" "+ans.Error))
}

// downloadNsfwItem streams the picture to p, capped at NsfwMaxPictureBytes, and returns its SHA-256 and size.
func downloadNsfwItem(ctx context.Context, getURL, p string) (sum string, n int64, code string, permanent bool, err error) {
	c, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	req, err := http.NewRequestWithContext(c, http.MethodGet, getURL, nil)
	if err != nil {
		return "", 0, NsfwCodeGetFailed, true, fmt.Errorf("bad address: %w", err)
	}
	resp, err := nsfwHTTP.Do(req)
	if err != nil {
		return "", 0, NsfwCodeGetFailed, false, fmt.Errorf("GET %s: %v", redactNsfwURL(getURL), innerURLError(err))
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone:
		return "", 0, NsfwCodeMissing, true, fmt.Errorf("GET %s: HTTP %d", redactNsfwURL(getURL), resp.StatusCode)
	case resp.StatusCode != http.StatusOK:
		// 403 is usually an expired presigned address: appsrv presigns again on the next try.
		return "", 0, NsfwCodeGetFailed, false, fmt.Errorf("GET %s: HTTP %d", redactNsfwURL(getURL), resp.StatusCode)
	case resp.ContentLength > NsfwMaxPictureBytes:
		return "", 0, NsfwCodeTooLarge, true, fmt.Errorf("%d bytes is over the %d limit", resp.ContentLength, NsfwMaxPictureBytes)
	}
	f, err := os.OpenFile(p, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return "", 0, NsfwCodeGetFailed, false, err
	}
	h := sha256.New()
	n, err = io.Copy(io.MultiWriter(f, h), io.LimitReader(resp.Body, NsfwMaxPictureBytes+1))
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return "", 0, NsfwCodeGetFailed, false, fmt.Errorf("GET %s: %v", redactNsfwURL(getURL), innerURLError(err))
	}
	if n > NsfwMaxPictureBytes {
		return "", 0, NsfwCodeTooLarge, true, fmt.Errorf("over the %d byte limit", NsfwMaxPictureBytes)
	}
	if resp.ContentLength >= 0 && n != resp.ContentLength {
		return "", 0, NsfwCodeGetFailed, false, fmt.Errorf("download truncated: %d of %d bytes", n, resp.ContentLength)
	}
	return hex.EncodeToString(h.Sum(nil)), n, "", false, nil
}

// postNsfwScan posts one file to the scanner's synchronous image endpoint.
func postNsfwScan(ctx context.Context, base, token, mode, product, name, p string) ([]byte, int, error) {
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	fw, err := mw.CreateFormFile("file", name)
	if err != nil {
		return nil, 0, err
	}
	f, err := os.Open(p)
	if err != nil {
		return nil, 0, err
	}
	_, err = io.Copy(fw, f)
	f.Close()
	if err != nil {
		return nil, 0, err
	}
	if err := mw.Close(); err != nil {
		return nil, 0, err
	}
	q := url.Values{"mode": {mode}, "product": {product}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/detect/image/sync?"+q.Encode(), &buf)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := nsfwHTTP.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	return body, resp.StatusCode, err
}

var nsfwMimeExt = map[string]string{
	"image/jpeg": ".jpg", "image/png": ".png", "image/webp": ".webp", "image/gif": ".gif", "image/avif": ".avif",
	"image/bmp": ".bmp", "image/tiff": ".tiff",
}

// nsfwExt picks the file extension the scanner routes by: the batch's mimeType, else the address's path, else none
// (the scanner then sniffs the bytes).
func nsfwExt(it NsfwItem) string {
	if e, ok := nsfwMimeExt[strings.ToLower(strings.TrimSpace(it.MimeType))]; ok {
		return e
	}
	if u, err := url.Parse(it.GetURL); err == nil {
		e := strings.ToLower(path.Ext(u.Path))
		for _, known := range nsfwMimeExt {
			if e == known || e == ".jpeg" {
				return e
			}
		}
	}
	return ""
}

// innerURLError drops the *url.Error wrapper, whose text repeats the full presigned address.
func innerURLError(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) && ue.Err != nil {
		return ue.Err
	}
	return err
}

func isDecodeError(s string) bool {
	s = strings.ToLower(s)
	return strings.Contains(s, "cannot identify image") || strings.Contains(s, "unsupported") ||
		strings.Contains(s, "truncated") || strings.Contains(s, "decode")
}

func trimBody(b []byte) string {
	s := strings.TrimSpace(string(b))
	if len(s) > 300 {
		s = s[:300] + "…"
	}
	return s
}

// redactNsfwURL drops the query (the presigned signature) before an address reaches a log or a result.
func redactNsfwURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "<address>"
	}
	u.RawQuery, u.Fragment, u.User = "", "", nil
	return u.String()
}
