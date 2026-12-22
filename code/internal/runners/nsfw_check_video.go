package runners

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
	"mime/multipart"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/ACT3ai/ai_processing_server/internal/hardware"
	"github.com/ACT3ai/ai_processing_server/internal/jobs"
)

// The video half of the nsfw_check runner: ONE uploaded video per job, on its own service act3.nsfw_check_video so a
// film never holds a picture's slot. Spec: ~/BGit/all/film/pm/subp/nsfw/video/video_nsfw_scanner.mdx §10 (sending
// video to our servers), §21.1 (failures), §27 (one render layer). Contract:
// ~/BGit/all/film/code/render_tasks/nsfw_check/contract/nsfw_check_video.v1.examples.json.
//
// Steps: check free disk → download the private address to disk (capped, resumed with Range after a broken
// connection, SHA-256 and size checked) → hand the file to the scanner service on this machine (POST /detect/video,
// mode=full, async) → poll GET /jobs/{id} every few seconds, reporting "read 12:40 of 41:10" → one JSON result
// (`nsfw_video`, act3.nsfw_check_video_result.v1) → the video is deleted (also on failure or cancel).
// The scanner forgets a job after an hour and may lose one when it restarts: a lost job is sent again, at most 3 times.

// Video contract names. Keep them in step with ~/BGit/all/film/code/render_tasks/nsfw_check/contract/.
const (
	NsfwVideoSchema       = "act3.nsfw_check_video.v1"
	NsfwVideoResultSchema = "act3.nsfw_check_video_result.v1"
	NsfwPictureService    = "act3.nsfw_check"
	NsfwVideoService      = "act3.nsfw_check_video"
	// NsfwMaxVideoBytes caps one video download: the scanner service's own upload limit (MAX_FILE_SIZE_MB 5120).
	NsfwMaxVideoBytes int64 = 5 << 30
	// NsfwVideoMaxSubmits: a job the scanner lost is sent again, at most this many sends in all (§10.6, as TV does).
	NsfwVideoMaxSubmits = 3
)

// Test seams.
var (
	nsfwVideoByteLimit = NsfwMaxVideoBytes
	nsfwPollInterval   = 5 * time.Second
	// nsfwPollGrace: how long the scanner may stop answering a poll (a restart) before the job fails as infra.
	nsfwPollGrace = 2 * time.Minute
	// nsfwDownloadIdle: a download that receives nothing for this long is cut and resumed.
	nsfwDownloadIdle = 2 * time.Minute
	// nsfwFreeGB reports the free space of the work dir's disk.
	nsfwFreeGB = hardware.FreeGB
	// nsfwVideoHTTP has no overall timeout (a 5 GB download, a long upload): ctx and the idle watchdog bound it.
	nsfwVideoHTTP = &http.Client{Transport: &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ResponseHeaderTimeout: time.Minute,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   30 * time.Second,
	}}
)

// nsfwVideoDiskMarginGB stays free after the download (the scanner keeps its own copy while it reads).
const nsfwVideoDiskMarginGB = 2.0

// NsfwSampling is the scanner's sampling (§9.3, SV1). Left out: the scanner's mode=full defaults (1 frame a second,
// 4 under 10 s, scene cuts and refine on, no frame limit). ACT3 sends maxFrames 0: no limit.
type NsfwSampling struct {
	FPS       float64 `json:"fps,omitempty"`
	SceneCuts *bool   `json:"sceneCuts,omitempty"`
	Refine    *bool   `json:"refine,omitempty"`
	MaxFrames *int    `json:"maxFrames,omitempty"`
}

// NsfwVideoItem is the one video to scan.
type NsfwVideoItem struct {
	ID          string  `json:"id"`
	Sha256      string  `json:"sha256,omitempty"`
	Bytes       int64   `json:"bytes,omitempty"`
	MimeType    string  `json:"mimeType,omitempty"`
	DurationSec float64 `json:"durationSec,omitempty"`
	GetURL      string  `json:"getUrl"`
}

// NsfwVideoTask is the task: act3.nsfw_check_video.v1.
type NsfwVideoTask struct {
	Schema   string          `json:"schema"`
	Origin   json.RawMessage `json:"origin,omitempty"`
	Mode     string          `json:"mode,omitempty"`
	Scanners []string        `json:"scanners,omitempty"`
	Sampling *NsfwSampling   `json:"sampling,omitempty"`
	Item     NsfwVideoItem   `json:"item"`
}

// NsfwVideoResult is the output: act3.nsfw_check_video_result.v1. ok:true means the scanner answered; whether it read
// the WHOLE video is coverage.complete (false is never clean). A failure carries code and permanent. Never null.
type NsfwVideoResult struct {
	Schema    string            `json:"schema"`
	Origin    json.RawMessage   `json:"origin,omitempty"`
	Server    string            `json:"server,omitempty"`
	Scanner   string            `json:"scanner,omitempty"`
	RuntimeMS int64             `json:"runtimeMs"`
	ID        string            `json:"id"`
	OK        bool              `json:"ok"`
	Sha256    string            `json:"sha256,omitempty"`
	Bytes     int64             `json:"bytes,omitempty"`
	Attempts  int               `json:"attempts,omitempty"`
	Coverage  json.RawMessage   `json:"coverage,omitempty"`
	Reports   []json.RawMessage `json:"reports,omitempty"`
	Raw       json.RawMessage   `json:"raw,omitempty"` // the scanner's answer as the social network reads it (§27.3)
	Code      string            `json:"code,omitempty"`
	Permanent bool              `json:"permanent,omitempty"`
	Reason    string            `json:"reason,omitempty"`
	MS        int64             `json:"ms,omitempty"`
}

// NsfwVideoFromParams finds the video task in the job params ({nsfwVideo: ...}, {renderTask: ...} or itself) and
// validates it.
func NsfwVideoFromParams(job *jobs.Job) (*NsfwVideoTask, error) {
	raw, _, err := nsfwTaskJSON(job)
	if err != nil {
		return nil, err
	}
	var t NsfwVideoTask
	if err := json.Unmarshal(raw, &t); err != nil {
		return nil, jobs.Wrap(jobs.KindInvalidInput, err, "the task does not match "+NsfwVideoSchema)
	}
	if t.Schema != NsfwVideoSchema {
		return nil, jobs.Errf(jobs.KindInvalidInput, "the task schema is %q, expected %s", t.Schema, NsfwVideoSchema)
	}
	if t.Mode != "" && t.Mode != "full" {
		return nil, jobs.Errf(jobs.KindInvalidInput, "mode %q: a video scan runs in mode full", t.Mode)
	}
	if err := checkNsfwOrigin(t.Origin); err != nil {
		return nil, err
	}
	it := t.Item
	if strings.TrimSpace(it.ID) == "" {
		return nil, jobs.Errf(jobs.KindInvalidInput, "the item has no id")
	}
	if !strings.HasPrefix(it.GetURL, "https://") && !strings.HasPrefix(it.GetURL, "http://") {
		return nil, jobs.Errf(jobs.KindInvalidInput, "item %s getUrl is not an http(s) URL", it.ID)
	}
	if it.Sha256 != "" {
		if _, err := hex.DecodeString(it.Sha256); err != nil || len(it.Sha256) != 64 {
			return nil, jobs.Errf(jobs.KindInvalidInput, "item %s sha256 is not 64 hex characters", it.ID)
		}
	}
	if it.Bytes < 0 || it.DurationSec < 0 || math.IsNaN(it.DurationSec) {
		return nil, jobs.Errf(jobs.KindInvalidInput, "item %s has a negative size or length", it.ID)
	}
	if s := t.Sampling; s != nil {
		if s.FPS < 0 || s.FPS > 30 || math.IsNaN(s.FPS) {
			return nil, jobs.Errf(jobs.KindInvalidInput, "sampling.fps %v is not in (0, 30]", s.FPS)
		}
		if s.MaxFrames != nil && *s.MaxFrames < 0 {
			return nil, jobs.Errf(jobs.KindInvalidInput, "sampling.maxFrames %d is negative (0 means no limit)", *s.MaxFrames)
		}
	}
	for _, sc := range t.Scanners {
		if strings.TrimSpace(sc) == "" || strings.ContainsAny(sc, ", ") {
			return nil, jobs.Errf(jobs.KindInvalidInput, "scanner name %q is not valid", sc)
		}
	}
	return &t, nil
}

// checkNsfwVideoDisk refuses the job before the download when the work dir's disk cannot hold the video plus a margin
// (§21.1 "Server disk full: the job is refused before the download and planned elsewhere"). Unknown size: margin only.
func checkNsfwVideoDisk(dir string, bytes int64) error {
	if dir == "" {
		return nil
	}
	free, err := nsfwFreeGB(dir)
	if err != nil {
		return nil // the disk cannot be measured here: the download's own cap still holds
	}
	need := float64(bytes)/(1<<30) + nsfwVideoDiskMarginGB
	if free < need {
		return jobs.Errf(jobs.KindInfra, "not enough free disk for this video: %.1f GB free, %.1f GB needed", free, need)
	}
	return nil
}

func (NsfwCheck) runVideo(ctx context.Context, job *jobs.Job, env Env, rep Reporter) (*Result, error) {
	t, err := NsfwVideoFromParams(job)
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
	if err := checkNsfwVideoDisk(env.WorkDir, t.Item.Bytes); err != nil {
		return nil, err
	}
	dir := filepath.Join(env.WorkDir, "video")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, jobs.Wrap(jobs.KindInfra, err, "make the download folder")
	}
	defer os.RemoveAll(dir) // the video goes as soon as the job ends, whatever the outcome
	if err := os.MkdirAll(env.OutDir, 0o700); err != nil {
		return nil, jobs.Wrap(jobs.KindInfra, err, "make the output folder")
	}
	product := productOf(t.Origin)
	host, _ := os.Hostname()

	t0 := time.Now()
	res := NsfwVideoResult{Schema: NsfwVideoResultSchema, Origin: t.Origin, Server: host, Scanner: base, ID: t.Item.ID}
	if err := scanNsfwVideo(ctx, base, token, product, dir, t, rep, &res); err != nil {
		return nil, err
	}
	res.MS = time.Since(t0).Milliseconds()
	res.RuntimeMS = res.MS
	if !res.OK {
		rep.Log(fmt.Sprintf("nsfw_check: video %s failed: %s (%s)", t.Item.ID, res.Code, res.Reason))
	}

	out, err := writeJSONOutput(env, "nsfw_video", res)
	if err != nil {
		return nil, err
	}
	var cov struct {
		Complete bool   `json:"complete"`
		Stopped  string `json:"stopped"`
	}
	_ = json.Unmarshal(res.Coverage, &cov)
	data := map[string]any{"schema": res.Schema, "ok": res.OK, "code": res.Code, "complete": cov.Complete,
		"stopped": cov.Stopped, "attempts": res.Attempts, "bytes": res.Bytes, "runtime_ms": res.RuntimeMS, "product": product}
	out.Meta = data
	return &Result{Outputs: []jobs.Output{out}, Data: data}, nil
}

// scanNsfwVideo fills res. A video problem ends as res.OK false with a code; a problem with the scanner itself (down,
// wrong token, our own bad request) comes back as the job error, so nothing is recorded and the job runs again later.
func scanNsfwVideo(ctx context.Context, base, token, product, dir string, t *NsfwVideoTask, rep Reporter,
	res *NsfwVideoResult) error {
	it := t.Item
	fail := func(code string, permanent bool, reason string) error {
		res.OK, res.Code, res.Permanent, res.Reason = false, code, permanent, reason
		return nil
	}
	if it.Bytes > nsfwVideoByteLimit {
		return fail(NsfwCodeTooLarge, true, fmt.Sprintf("%d bytes is over the %d limit", it.Bytes, nsfwVideoByteLimit))
	}

	rep.Stage("download")
	name := "video" + nsfwVideoExt(it)
	p := filepath.Join(dir, name)
	sum, n, code, permanent, err := downloadNsfwVideo(ctx, it.GetURL, p, it.Bytes, rep)
	if err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return fail(code, permanent, err.Error())
	}
	res.Sha256, res.Bytes = sum, n
	if it.Sha256 != "" && !strings.EqualFold(it.Sha256, sum) {
		return fail(NsfwCodeHashMismatch, true, "downloaded bytes do not match the task's sha256")
	}

	rep.Stage("scan")
	q := nsfwVideoQuery(t, product)
	for attempt := 1; attempt <= NsfwVideoMaxSubmits; attempt++ {
		res.Attempts = attempt
		jobID, status, body, err := submitNsfwVideo(ctx, base, token, q, name, p)
		if err != nil {
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			return jobs.Wrap(jobs.KindInfra, err, "the NSFW scanner stopped answering while the video was handed over")
		}
		switch {
		case status == http.StatusUnauthorized || status == http.StatusForbidden:
			return jobs.Errf(jobs.KindInfra, "the NSFW scanner refused APS_NSFW_SCANNER_TOKEN (HTTP %d)", status)
		case status == http.StatusRequestEntityTooLarge:
			return fail(NsfwCodeTooLarge, true, fmt.Sprintf("scanner HTTP 413: %s", trimBody(body)))
		case status == http.StatusBadRequest:
			if b := strings.ToLower(string(body)); strings.Contains(b, "unsupported") || strings.Contains(b, "truncated") {
				return fail(NsfwCodeUndecodable, true, fmt.Sprintf("scanner HTTP 400: %s", trimBody(body)))
			}
			// The scanner refused our options: our producer's fault, not the video's.
			return jobs.Errf(jobs.KindInvalidInput, "the NSFW scanner refused the request: %s", trimBody(body))
		case status != http.StatusAccepted && status != http.StatusOK:
			return fail(NsfwCodeScanFailed, false, fmt.Sprintf("scanner HTTP %d: %s", status, trimBody(body)))
		}
		ans, lost, err := pollNsfwVideo(ctx, base, token, jobID, rep)
		if err != nil {
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			return err
		}
		if lost {
			rep.Log(fmt.Sprintf("nsfw_check: the scanner lost job %s (send %d of %d)", jobID, attempt, NsfwVideoMaxSubmits))
			continue
		}
		return readNsfwVideoAnswer(ans, res)
	}
	return fail(NsfwCodeScanFailed, false, fmt.Sprintf("the scanner lost the job %d times", NsfwVideoMaxSubmits))
}

// nsfwJobAnswer is GET /jobs/{id}.
type nsfwJobAnswer struct {
	Status   string          `json:"status"`
	Error    string          `json:"error"`
	Result   json.RawMessage `json:"result"`
	Progress *struct {
		ReadSec     float64 `json:"readSec"`
		DurationSec float64 `json:"durationSec"`
		FramesRead  int     `json:"framesRead"`
	} `json:"progress"`
}

func readNsfwVideoAnswer(ans *nsfwJobAnswer, res *NsfwVideoResult) error {
	fail := func(code string, permanent bool, reason string) error {
		res.OK, res.Code, res.Permanent, res.Reason = false, code, permanent, reason
		return nil
	}
	if ans.Status != "completed" {
		if isDecodeError(ans.Error) || strings.Contains(strings.ToLower(ans.Error), "cannot open video") {
			return fail(NsfwCodeUndecodable, true, ans.Error)
		}
		return fail(NsfwCodeScanFailed, false, strings.TrimSpace(ans.Status+" "+ans.Error))
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(ans.Result, &fields); err != nil || fields == nil {
		return fail(NsfwCodeScanFailed, false, "the scanner answered without a result")
	}
	cov, reports := fields["coverage"], fields["reports"]
	var list []json.RawMessage
	if len(reports) > 0 && string(reports) != "null" {
		_ = json.Unmarshal(reports, &list)
	}
	if len(cov) == 0 || string(cov) == "null" || len(list) == 0 {
		// An old scanner ignores mode=full: never treat that as a clean scan.
		return fail(NsfwCodeScanFailed, false, "the scanner answered without coverage and per-scanner reports (update jfksocial-nsfw-detect)")
	}
	delete(fields, "coverage")
	delete(fields, "reports")
	raw, err := json.Marshal(fields)
	if err != nil {
		return fail(NsfwCodeScanFailed, false, "could not keep the scanner's answer: "+err.Error())
	}
	res.OK, res.Coverage, res.Reports, res.Raw = true, cov, list, raw
	return nil
}

// nsfwVideoQuery is the scanner's query string: mode=full, product, and the task's sampling when given.
func nsfwVideoQuery(t *NsfwVideoTask, product string) url.Values {
	q := url.Values{"mode": {"full"}, "product": {product}}
	if s := t.Sampling; s != nil {
		if s.FPS > 0 {
			q.Set("fps", strconv.FormatFloat(s.FPS, 'f', -1, 64))
		}
		if s.MaxFrames != nil {
			q.Set("max_frames", strconv.Itoa(*s.MaxFrames))
		}
		if s.SceneCuts != nil {
			q.Set("scene_cuts", strconv.FormatBool(*s.SceneCuts))
		}
		if s.Refine != nil {
			q.Set("refine", strconv.FormatBool(*s.Refine))
		}
	}
	if len(t.Scanners) > 0 {
		q.Set("scanners", strings.Join(t.Scanners, ","))
	}
	return q
}

// downloadNsfwVideo streams the video to p: capped (the task's bytes when given, else nsfwVideoByteLimit), cut after
// nsfwDownloadIdle of silence, resumed with a Range request after a broken connection (3 tries), hashed on the way.
func downloadNsfwVideo(ctx context.Context, getURL, p string, declared int64, rep Reporter) (sum string, n int64,
	code string, permanent bool, err error) {
	limit := nsfwVideoByteLimit
	if declared > 0 && declared < limit {
		limit = declared
	}
	over := func(size int64) (string, bool, error) {
		if declared > 0 && size > declared {
			return NsfwCodeHashMismatch, true, fmt.Errorf("the file is larger than the %d bytes the task declared", declared)
		}
		return NsfwCodeTooLarge, true, fmt.Errorf("over the %d byte limit", nsfwVideoByteLimit)
	}
	f, err := os.OpenFile(p, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return "", 0, NsfwCodeGetFailed, false, err
	}
	defer f.Close()
	h := sha256.New()
	total := int64(-1)
	var lastErr error
	lastReport := time.Time{}
	for try := 0; try < 3; try++ {
		if ctx.Err() != nil {
			return "", 0, NsfwCodeGetFailed, false, context.Cause(ctx)
		}
		if try > 0 {
			select {
			case <-ctx.Done():
				return "", 0, NsfwCodeGetFailed, false, context.Cause(ctx)
			case <-time.After(time.Duration(try) * time.Second):
			}
		}
		done, status, err := func() (bool, int, error) {
			c, cancel := context.WithCancel(ctx)
			defer cancel()
			req, err := http.NewRequestWithContext(c, http.MethodGet, getURL, nil)
			if err != nil {
				return false, 0, err
			}
			if n > 0 {
				req.Header.Set("Range", fmt.Sprintf("bytes=%d-", n))
			}
			resp, err := nsfwVideoHTTP.Do(req)
			if err != nil {
				return false, 0, fmt.Errorf("GET %s: %v", redactNsfwURL(getURL), innerURLError(err))
			}
			defer resp.Body.Close()
			switch resp.StatusCode {
			case http.StatusOK:
				if n > 0 { // the server ignored our Range: start again
					if err := restartNsfwDownload(f, h); err != nil {
						return false, 0, err
					}
					n = 0
				}
				total = resp.ContentLength
			case http.StatusPartialContent:
				start, size, ok := parseContentRange(resp.Header.Get("Content-Range"))
				if !ok || start != n {
					if err := restartNsfwDownload(f, h); err != nil {
						return false, 0, err
					}
					n = 0
					return false, 0, fmt.Errorf("GET %s: unusable Content-Range %q", redactNsfwURL(getURL), resp.Header.Get("Content-Range"))
				}
				total = size
			default:
				return false, resp.StatusCode, fmt.Errorf("GET %s: HTTP %d", redactNsfwURL(getURL), resp.StatusCode)
			}
			if total > limit {
				return false, -1, nil
			}
			timer := time.AfterFunc(nsfwDownloadIdle, cancel)
			defer timer.Stop()
			body := &idleReader{r: resp.Body, timer: timer, idle: nsfwDownloadIdle}
			w, err := io.Copy(io.MultiWriter(f, h), io.LimitReader(body, limit-n+1))
			n += w
			if n > limit {
				return false, -1, nil
			}
			if rep != nil && total > 0 && time.Since(lastReport) > 2*time.Second {
				lastReport = time.Now()
				rep.Progress(0.2*float64(n)/float64(total), fmt.Sprintf("downloaded %.1f of %.1f GB", gibOf(n), gibOf(total)))
			}
			if err != nil {
				return false, 0, fmt.Errorf("GET %s: %v", redactNsfwURL(getURL), innerURLError(err))
			}
			if total >= 0 && n != total {
				return false, 0, fmt.Errorf("download truncated: %d of %d bytes", n, total)
			}
			return true, 0, nil
		}()
		switch {
		case status == -1:
			size := n
			if total > size {
				size = total
			}
			code, permanent, err := over(size)
			return "", 0, code, permanent, err
		case status == http.StatusNotFound || status == http.StatusGone:
			return "", 0, NsfwCodeMissing, true, err
		case status != 0:
			// 403 is usually an expired private address: appsrv makes a new one on the next try.
			return "", 0, NsfwCodeGetFailed, false, err
		case done:
			if declared > 0 && n != declared {
				return "", 0, NsfwCodeHashMismatch, true, fmt.Errorf("got %d bytes, the task declared %d", n, declared)
			}
			if rep != nil {
				rep.Progress(0.2, fmt.Sprintf("downloaded %.1f GB", gibOf(n)))
			}
			return hex.EncodeToString(h.Sum(nil)), n, "", false, nil
		}
		lastErr = err
	}
	if lastErr == nil {
		lastErr = errors.New("download failed")
	}
	return "", 0, NsfwCodeGetFailed, false, lastErr
}

func restartNsfwDownload(f *os.File, h hash.Hash) error {
	if err := f.Truncate(0); err != nil {
		return err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	h.Reset()
	return nil
}

// parseContentRange reads "bytes START-END/SIZE" (SIZE may be "*": -1).
func parseContentRange(v string) (start, size int64, ok bool) {
	v = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(v), "bytes"))
	rng, sz, found := strings.Cut(v, "/")
	if !found {
		return 0, 0, false
	}
	a, _, found := strings.Cut(rng, "-")
	if !found {
		return 0, 0, false
	}
	start, err := strconv.ParseInt(strings.TrimSpace(a), 10, 64)
	if err != nil {
		return 0, 0, false
	}
	if strings.TrimSpace(sz) == "*" {
		return start, -1, true
	}
	size, err = strconv.ParseInt(strings.TrimSpace(sz), 10, 64)
	if err != nil {
		return 0, 0, false
	}
	return start, size, true
}

// idleReader pushes the idle timer back on every read; the timer cancels the request when the server goes silent.
type idleReader struct {
	r     io.Reader
	timer *time.Timer
	idle  time.Duration
}

func (i *idleReader) Read(p []byte) (int, error) {
	n, err := i.r.Read(p)
	if n > 0 {
		i.timer.Reset(i.idle)
	}
	return n, err
}

func gibOf(n int64) float64 { return float64(n) / (1 << 30) }

// submitNsfwVideo streams the file to the scanner's asynchronous POST /detect/video and returns its job id. The body
// is piped, never held in memory.
func submitNsfwVideo(ctx context.Context, base, token string, q url.Values, name, p string) (string, int, []byte, error) {
	pr, pw := io.Pipe()
	mw := multipart.NewWriter(pw)
	go func() {
		err := func() error {
			fw, err := mw.CreateFormFile("file", name)
			if err != nil {
				return err
			}
			f, err := os.Open(p)
			if err != nil {
				return err
			}
			defer f.Close()
			if _, err := io.Copy(fw, f); err != nil {
				return err
			}
			return mw.Close()
		}()
		pw.CloseWithError(err)
	}()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/detect/video?"+q.Encode(), pr)
	if err != nil {
		pr.CloseWithError(err)
		return "", 0, nil, err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := nsfwVideoHTTP.Do(req)
	if err != nil {
		pr.CloseWithError(err)
		return "", 0, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", resp.StatusCode, nil, err
	}
	var acc struct {
		JobID string `json:"job_id"`
	}
	if resp.StatusCode == http.StatusAccepted || resp.StatusCode == http.StatusOK {
		if json.Unmarshal(body, &acc) != nil || acc.JobID == "" {
			return "", http.StatusBadGateway, body, nil
		}
	}
	return acc.JobID, resp.StatusCode, body, nil
}

// pollNsfwVideo asks GET /jobs/{id} every nsfwPollInterval until the scan ends. lost: the scanner no longer knows the
// job (404). A scanner that stops answering for nsfwPollGrace fails the job as infra.
func pollNsfwVideo(ctx context.Context, base, token, jobID string, rep Reporter) (*nsfwJobAnswer, bool, error) {
	var failingSince time.Time
	lastNote := ""
	for {
		ans, status, err := getNsfwJob(ctx, base, token, jobID)
		switch {
		case ctx.Err() != nil:
			return nil, false, context.Cause(ctx)
		case err != nil || status >= 500:
			if failingSince.IsZero() {
				failingSince = time.Now()
			} else if time.Since(failingSince) > nsfwPollGrace {
				why := fmt.Sprintf("HTTP %d", status)
				if err != nil {
					why = err.Error()
				}
				return nil, false, jobs.Errf(jobs.KindInfra, "the NSFW scanner stopped answering about job %s: %s", jobID, why)
			}
		case status == http.StatusUnauthorized || status == http.StatusForbidden:
			return nil, false, jobs.Errf(jobs.KindInfra, "the NSFW scanner refused APS_NSFW_SCANNER_TOKEN (HTTP %d)", status)
		case status == http.StatusNotFound:
			return nil, true, nil
		case status != http.StatusOK:
			return nil, false, jobs.Errf(jobs.KindInfra, "the NSFW scanner answered HTTP %d about job %s", status, jobID)
		default:
			failingSince = time.Time{}
			switch ans.Status {
			case "completed", "failed", "revoked":
				return ans, false, nil
			}
			if pr := ans.Progress; pr != nil && pr.DurationSec > 0 {
				note := fmt.Sprintf("read %s of %s", clock(pr.ReadSec), clock(pr.DurationSec))
				if note != lastNote {
					lastNote = note
					rep.Progress(0.2+0.8*math.Min(1, pr.ReadSec/pr.DurationSec), note)
				}
			} else if ans.Status == "queued" && lastNote != "queued" {
				lastNote = "queued"
				rep.Progress(0.2, "waiting for the scanner")
			}
		}
		select {
		case <-ctx.Done():
			return nil, false, context.Cause(ctx)
		case <-time.After(nsfwPollInterval):
		}
	}
}

func getNsfwJob(ctx context.Context, base, token, jobID string) (*nsfwJobAnswer, int, error) {
	c, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(c, http.MethodGet, base+"/jobs/"+url.PathEscape(jobID), nil)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := nsfwVideoHTTP.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return nil, resp.StatusCode, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, resp.StatusCode, nil
	}
	var ans nsfwJobAnswer
	if err := json.Unmarshal(body, &ans); err != nil {
		return nil, http.StatusBadGateway, fmt.Errorf("not JSON: %s", trimBody(body))
	}
	return &ans, resp.StatusCode, nil
}

// clock formats seconds as M:SS or H:MM:SS ("read 12:40 of 41:10").
func clock(sec float64) string {
	s := int(sec)
	if s >= 3600 {
		return fmt.Sprintf("%d:%02d:%02d", s/3600, s%3600/60, s%60)
	}
	return fmt.Sprintf("%d:%02d", s/60, s%60)
}

var nsfwVideoMimeExt = map[string]string{
	"video/mp4": ".mp4", "application/mp4": ".mp4", "video/quicktime": ".mov", "video/x-matroska": ".mkv",
	"video/webm": ".webm", "video/x-msvideo": ".avi", "video/x-m4v": ".m4v", "application/mxf": ".mxf",
	"video/mp2t": ".ts", "video/mpeg": ".mpg", "video/3gpp": ".3gp", "video/ogg": ".ogv", "video/x-flv": ".flv",
	"video/x-ms-wmv": ".wmv",
}

// nsfwVideoExt picks the name the scanner routes by: the task's mimeType, else the address's path, else .mp4. The
// readers trust the bytes, not the name (§21.2), so a wrong guess only matters for the scanner's type check.
func nsfwVideoExt(it NsfwVideoItem) string {
	if e, ok := nsfwVideoMimeExt[strings.ToLower(strings.TrimSpace(it.MimeType))]; ok {
		return e
	}
	if u, err := url.Parse(it.GetURL); err == nil {
		e := strings.ToLower(path.Ext(u.Path))
		for _, known := range nsfwVideoMimeExt {
			if e == known {
				return e
			}
		}
		if e == ".mts" || e == ".m2ts" || e == ".mpeg" {
			return e
		}
	}
	return ".mp4"
}
