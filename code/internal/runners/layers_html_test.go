package runners

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/ACT3ai/ai_processing_server/internal/hardware"
)

// Mode html (join spec ~/BGit/all/film/pm/subp/render_queue/render_task/motion/join/join_render_task.mdx §7.2 stage 3.2):
// one html_render step per task, its frames left in this server's cache; and the `runner` advertisement every summary
// carries so production can tell whether a server takes one task per stage.

func TestParseLayersHTMLMode(t *testing.T) {
	plan := layersTestPlan()
	lj, err := parseLayersParams(layersJobWith(t, map[string]any{"renderTask": map[string]any{"mode": "html", "step": "lt", "plan": plan, "htmlLayers": 4}}))
	if err != nil || lj.Mode != ModeHTML || lj.Step != "lt" || lj.HTMLLayers != 1 {
		t.Fatalf("html mode: %+v %v", lj, err)
	}
	for _, c := range []struct {
		params map[string]any
		err    string
	}{
		{map[string]any{"mode": "html", "plan": plan}, "needs params.step"},
		{map[string]any{"mode": "html", "step": "../x", "plan": plan}, "needs params.step"},
		{map[string]any{"mode": "html", "step": "combine", "plan": plan}, `no html_render step "combine"`},
		{map[string]any{"mode": "html", "step": "nope", "plan": plan}, `no html_render step "nope"`},
	} {
		if _, err := parseLayersParams(layersJobWith(t, c.params)); err == nil || !strings.Contains(err.Error(), c.err) {
			t.Fatalf("%v: want %q, got %v", c.params, c.err, err)
		}
	}
}

func TestLayersHTMLOutputEnginesCommand(t *testing.T) {
	n, f, k := layersOutput(layersJob{Mode: ModeHTML, Plan: map[string]any{}})
	if n != "html" || f != "html.json" || k != "application/json" {
		t.Fatalf("html output %s %s %s", n, f, k)
	}
	if got := layersEnginesFor(ModeHTML); slices.Contains(got, "act3_motion_audio") || !slices.Contains(got, "act3_motion_video") || !slices.Contains(got, "node") {
		t.Fatalf("html engines %v", got)
	}
	args := LayersHTMLCommand(LayersBins{FFmpeg: "/f", Node: "/n", Templates: "/t"}, "/job", "/cache", "lt")
	want := "html --plan /job/plan.json --step lt --cache /cache --ffmpeg /f --node /n --templates /t"
	if strings.Join(args, " ") != want {
		t.Fatalf("html args %q", strings.Join(args, " "))
	}
	if !slices.Equal(LayersModes(), []string{"shot", "picture", "audio", "join", "verify", "html"}) {
		t.Fatalf("modes %v", LayersModes())
	}
}

func TestLayersRunHTMLMode(t *testing.T) {
	dir := t.TempDir()
	engines := fakeMotion(t, `echo "$cmd" > "$(dirname "$plan")/../cmd_seen"
echo '{"event":"step","step":"html_render","id":"lt"}' >&2
echo '{"ok":true,"summary":{"frames":60},"dir":"'"$cache"'/html/abc","whiteDir":null,"chromaKey":null}'
`)
	engines["act3_motion_audio"] = &hardware.Engine{Path: fakeTool(t, dir, "act3-motion-audio", "exit 9\n")}
	env, job := layersFakeEnv(t, engines)
	job.Payload.Params = []byte(strings.Replace(string(job.Payload.Params), `"renderTask":{`, `"renderTask":{"mode":"html","step":"lt",`, 1))
	res, err := (LayersRender{}).Run(context.Background(), job, env, &layersRep{})
	if err != nil {
		t.Fatal(err)
	}
	o := res.Outputs[0]
	if o.Name != "html" || o.ContentType != "application/json" || filepath.Base(o.Path) != "html.json" {
		t.Fatalf("output %+v", o)
	}
	b, _ := os.ReadFile(o.Path)
	var got map[string]any
	if json.Unmarshal(b, &got) != nil || got["ok"] != true || !strings.HasSuffix(got["dir"].(string), "/html/abc") {
		t.Fatalf("html.json %s", b)
	}
	seen, _ := os.ReadFile(filepath.Join(env.WorkDir, "cmd_seen"))
	if strings.TrimSpace(string(seen)) != "html" {
		t.Fatalf("html mode ran %q", seen)
	}
	runner := res.Data.(map[string]any)["summary"].(map[string]any)["runner"].(map[string]any)
	if runner["version"] != LayersRunnerVersion || !slices.Contains(runner["modes"].([]string), "html") {
		t.Fatalf("runner %v", runner)
	}
}

// The whole-shot task (mode shot, today's production path) advertises the modes too: production learns from it.
func TestLayersShotSummaryAdvertisesModes(t *testing.T) {
	engines := fakeMotion(t, `printf 'MP4' > "$out"
echo '{"ok":true,"frames":60}'
`)
	env, job := layersFakeEnv(t, engines)
	res, err := (LayersRender{}).Run(context.Background(), job, env, &layersRep{})
	if err != nil {
		t.Fatal(err)
	}
	sum := res.Data.(map[string]any)["summary"].(map[string]any)
	runner, ok := sum["runner"].(map[string]any)
	if !ok || !slices.Contains(runner["modes"].([]string), "verify") || sum["frames"] != float64(60) {
		t.Fatalf("summary %v", sum)
	}
}

func TestNamedInput(t *testing.T) {
	in := map[string]string{"picture_3": "/w/p.mp4", "audio": "/w/a.wav", "video_1": "/w/v1.mp4", "video_2": "/w/v2.mp4", "picturex": "/w/x"}
	if got := NamedInput(in, "picture"); got != "/w/p.mp4" {
		t.Fatalf("picture_3 is the picture: got %q", got)
	}
	if got := NamedInput(in, "audio"); got != "/w/a.wav" {
		t.Fatalf("the exact name wins: got %q", got)
	}
	if got := NamedInput(in, "video"); got != "" {
		t.Fatalf("two video_N inputs are ambiguous: got %q", got)
	}
	if got := NamedInput(in, "reference"); got != "" {
		t.Fatalf("no reference: got %q", got)
	}
	if LayersRunnerVersion < 3 {
		t.Fatalf("runner version %d: named inputs by <name>_<index> are version 3", LayersRunnerVersion)
	}
}
