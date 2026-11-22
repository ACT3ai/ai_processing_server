package runners

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/ACT3ai/ai_processing_server/internal/jobs"
	"github.com/ACT3ai/ai_processing_server/internal/procs"
)

// AvifBackfill is the runner behind act3.avif_backfill: the AVIF back-fill of old generated images, moved off the
// production box onto our render servers (BPC and BMS, never the B5090; ~/BGit/all/film/pm/subp/backend/
// video_image_formats.mdx §38; contract ~/T/vf2_M/avif_backfill_contract.md).
//
// No inputs: the job params are the manifest's avifBatch, schema act3.avif_batch.v1 — up to 20 items, each with a
// presigned GET of the original and a presigned PUT of `<original>.avif` (6 h expiry, never stored). The Rust render task
// act3-avif-backfill (~/BGit/all/film/code/render_tasks/avif_backfill) GETs, decodes, AVIF-encodes, checks SSIMULACRA2
// and PUTs each item itself. One output, `avif_batch` (application/json, schema act3.avif_batch_result.v1), which appsrv
// reads to verify and repoint each asset.
//
// Params: the batch itself ({schema, items}), or {avifBatch: {...}}, or {renderTask: {avifBatch | schema+items}}.
// Exit 2 → invalid_input, exit 3 (nothing could run: the network is gone) → transient.
//
// Not reattachable: a batch is seconds to minutes, and running it again after a restart is idempotent (same PUT keys).
// The binary is copied into the job folder first, so a rebuild or a git pull mid-batch never touches the running one.
type AvifBackfill struct{}

// AvifBatchSchema / AvifBatchResultSchema are the contract's schema names.
const (
	AvifBatchSchema       = "act3.avif_batch.v1"
	AvifBatchResultSchema = "act3.avif_batch_result.v1"
	AvifBatchMaxItems     = 20
)

// ProfileAvifBackfill: the encoder stops on the interrupt at once (no state worth saving).
var ProfileAvifBackfill = CancelProfile{Name: "avif_backfill", Grace: 3 * time.Second}

// AvifItem is one item of the batch (only what the runner checks; the binary reads the rest).
type AvifItem struct {
	AssetID string `json:"assetId"`
	GetURL  string `json:"getUrl"`
	PutURL  string `json:"putUrl"`
}

func (AvifBackfill) Name() string { return "avif_backfill" }

// AvifBatchFromParams finds the batch in the job params and validates it. It returns the batch's raw JSON (written to
// batch.json unchanged) and its items.
func AvifBatchFromParams(job *jobs.Job) (json.RawMessage, []AvifItem, error) {
	if len(job.Payload.Params) == 0 {
		return nil, nil, jobs.Errf(jobs.KindInvalidInput, "avif_backfill needs the batch (%s) in params", AvifBatchSchema)
	}
	raw := json.RawMessage(job.Payload.Params)
	for range 3 { // unwrap {renderTask: ...} and {avifBatch: ...}
		var w struct {
			AvifBatch  json.RawMessage `json:"avifBatch"`
			RenderTask json.RawMessage `json:"renderTask"`
		}
		if err := json.Unmarshal(raw, &w); err != nil {
			return nil, nil, jobs.Wrap(jobs.KindInvalidInput, err, "params are not a JSON object")
		}
		if len(w.AvifBatch) > 0 && string(w.AvifBatch) != "null" {
			raw = w.AvifBatch
		} else if len(w.RenderTask) > 0 && string(w.RenderTask) != "null" {
			raw = w.RenderTask
		} else {
			break
		}
	}
	var b struct {
		Schema string     `json:"schema"`
		Items  []AvifItem `json:"items"`
	}
	if err := json.Unmarshal(raw, &b); err != nil {
		return nil, nil, jobs.Wrap(jobs.KindInvalidInput, err, "the batch does not match "+AvifBatchSchema)
	}
	if b.Schema != AvifBatchSchema {
		return nil, nil, jobs.Errf(jobs.KindInvalidInput, "the batch schema is %q, expected %s", b.Schema, AvifBatchSchema)
	}
	if len(b.Items) == 0 || len(b.Items) > AvifBatchMaxItems {
		return nil, nil, jobs.Errf(jobs.KindInvalidInput, "the batch has %d items (1 to %d)", len(b.Items), AvifBatchMaxItems)
	}
	for i, it := range b.Items {
		if strings.TrimSpace(it.AssetID) == "" {
			return nil, nil, jobs.Errf(jobs.KindInvalidInput, "item %d has no assetId", i)
		}
		for k, u := range map[string]string{"getUrl": it.GetURL, "putUrl": it.PutURL} {
			if !strings.HasPrefix(u, "https://") && !strings.HasPrefix(u, "http://") {
				return nil, nil, jobs.Errf(jobs.KindInvalidInput, "item %d (%s) %s is not an http(s) URL", i, it.AssetID, k)
			}
		}
	}
	return raw, b.Items, nil
}

// curlPath is the curl the render task GETs and PUTs with (every render server has one; Windows 10+ ships curl.exe).
var curlPath = func() (string, error) { return exec.LookPath("curl") }

func (AvifBackfill) Check(_ context.Context, job *jobs.Job, env Env) error {
	if _, _, err := AvifBatchFromParams(job); err != nil {
		return err
	}
	if n := len(job.Payload.Inputs); n != 0 {
		return jobs.Errf(jobs.KindInvalidInput, "avif_backfill takes no inputs (the batch carries presigned URLs), got %d", n)
	}
	if env.Engines["act3_avif_backfill"] == nil {
		return jobs.Errf(jobs.KindInfra, "act3-avif-backfill is not installed on this server (build ~/BGit/all/film/code/render_tasks with `cargo build --release --workspace`, or set ACT3_MOTION_BIN_DIR)")
	}
	if _, err := curlPath(); err != nil {
		return jobs.Errf(jobs.KindInfra, "curl is not on this server's PATH (act3-avif-backfill GETs and PUTs with it)")
	}
	return nil
}

var avifProgressRe = regexp.MustCompile(`^progress (\d+)/(\d+) (\S+) (ok|fail)\b(.*)$`)

// AvifBackfillCommand is the render task's argument list.
func AvifBackfillCommand(workDir, outDir, curl string, cores int) []string {
	args := []string{"run", "--batch", filepath.Join(workDir, "batch.json"), "--out", filepath.Join(outDir, "avif_batch.json"),
		"--work", filepath.Join(workDir, "scratch")}
	if cores > 0 {
		args = append(args, "--threads", strconv.Itoa(cores), "--jobs", strconv.Itoa(max(1, cores/2)))
	}
	if curl != "" {
		args = append(args, "--curl", curl)
	}
	return args
}

func (AvifBackfill) Run(ctx context.Context, job *jobs.Job, env Env, rep Reporter) (*Result, error) {
	raw, items, err := AvifBatchFromParams(job)
	if err != nil {
		return nil, err
	}
	eng := env.Engines["act3_avif_backfill"]
	if eng == nil {
		return nil, jobs.Errf(jobs.KindInfra, "act3-avif-backfill is not installed on this server")
	}
	curl, err := curlPath()
	if err != nil {
		return nil, jobs.Errf(jobs.KindInfra, "curl is not on this server's PATH")
	}

	rep.Stage("prepare")
	exe := ""
	if runtime.GOOS == "windows" {
		exe = ".exe"
	}
	bin := filepath.Join(env.WorkDir, "bin", "act3-avif-backfill"+exe)
	if err := copyExecutable(eng.Path, bin); err != nil {
		return nil, jobs.Wrap(jobs.KindInfra, err, "copy act3-avif-backfill into the job")
	}
	if err := os.WriteFile(filepath.Join(env.WorkDir, "batch.json"), raw, 0o600); err != nil {
		return nil, jobs.Wrap(jobs.KindInfra, err, "write batch.json")
	}
	if err := os.MkdirAll(env.OutDir, 0o700); err != nil {
		return nil, jobs.Wrap(jobs.KindInfra, err, "make the output folder")
	}

	rep.Stage("encode")
	rep.Progress(0.02, fmt.Sprintf("%d images", len(items)))
	var stdout, tail []string
	failed := 0
	t0 := time.Now()
	err = procs.Run(ctx, procs.Spec{
		Name: bin, Args: AvifBackfillCommand(env.WorkDir, env.OutDir, curl, env.Slot.Cores), Dir: env.WorkDir,
		Grace: ProfileAvifBackfill.Grace, StdinNil: true,
		Stdout: func(line string) { stdout = appendTail(stdout, line, 20) },
		Stderr: func(line string) {
			if m := avifProgressRe.FindStringSubmatch(line); m != nil {
				n, _ := strconv.Atoi(m[1])
				total, _ := strconv.Atoi(m[2])
				if m[4] == "fail" {
					failed++
				}
				if total > 0 {
					rep.Progress(0.02+0.96*float64(n)/float64(total), fmt.Sprintf("%d/%d images (%d failed)", n, total, failed))
				}
				rep.Log("act3-avif-backfill: " + line)
				return
			}
			rep.Log("act3-avif-backfill: " + line)
			tail = appendTail(tail, line, 10)
		},
	})
	runtimeMS := time.Since(t0).Milliseconds()
	summary := lastJSONObject(stdout)
	if err != nil {
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		msg := strings.Join(tail, " | ")
		if msg == "" {
			msg = err.Error()
		}
		switch code := LayersExitCode(err); {
		case code == 2:
			return nil, jobs.Wrap(jobs.KindInvalidInput, err, "act3-avif-backfill refused the batch: "+msg)
		case code == 3:
			return nil, jobs.Wrap(jobs.KindTransient, err, "act3-avif-backfill could not run the batch: "+msg)
		case strings.HasPrefix(err.Error(), "start "):
			return nil, jobs.Wrap(jobs.KindInfra, err, "act3-avif-backfill could not start: "+msg)
		default:
			elog.Warn("running act3-avif-backfill", fmt.Errorf("exit %d: %s", code, msg), "job_id", job.ID)
			return nil, jobs.Wrap(jobs.KindTransient, err, "act3-avif-backfill failed: "+msg)
		}
	}
	outPath := filepath.Join(env.OutDir, "avif_batch.json")
	b, err := os.ReadFile(outPath)
	if err != nil {
		return nil, jobs.Wrap(jobs.KindInternal, err, "act3-avif-backfill wrote no avif_batch.json")
	}
	var res struct {
		Schema string `json:"schema"`
		Items  []struct {
			OK bool `json:"ok"`
		} `json:"items"`
	}
	if err := json.Unmarshal(b, &res); err != nil || res.Schema != AvifBatchResultSchema {
		return nil, jobs.Errf(jobs.KindInternal, "avif_batch.json is not %s (%v)", AvifBatchResultSchema, err)
	}
	ok := 0
	for _, it := range res.Items {
		if it.OK {
			ok++
		}
	}
	data := map[string]any{"schema": res.Schema, "items": len(res.Items), "done": ok, "failed": len(res.Items) - ok, "runtime_ms": runtimeMS}
	if summary != nil {
		data["summary"] = summary
	}
	out := jobs.Output{Name: "avif_batch", Path: outPath, ContentType: "application/json", Meta: data}
	rep.Progress(1, fmt.Sprintf("%d of %d images as AVIF", ok, len(res.Items)))
	return &Result{Outputs: []jobs.Output{out}, Data: data}, nil
}
