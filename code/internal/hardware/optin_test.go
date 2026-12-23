//go:build !windows

package hardware

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

// A fake opt-in engine that leaves a marker file when it is executed: a server that does not run the engine's service
// must never start it, not even for its version.
func fakeEngine(t *testing.T) (bin, marker string) {
	t.Helper()
	dir := t.TempDir()
	marker = filepath.Join(dir, "ran")
	bin = filepath.Join(dir, "act3-motion-video")
	script := "#!/bin/sh\ntouch '" + marker + "'\necho 'act3-motion-video 1.2.3'\n"
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return bin, marker
}

func TestOptInEngineNotExecutedWithoutOptIn(t *testing.T) {
	bin, marker := fakeEngine(t)
	f := Facts{Engines: map[string]*Engine{}}
	detectEngines(context.Background(), &f, map[string]string{"act3_motion_video": bin}, nil)
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("the engine was executed although its service is not enabled")
	}
	e := f.Engines["act3_motion_video"]
	if e == nil || e.Path != bin || e.Version != "unknown" {
		t.Fatalf("the engine should be found by path only with version unknown, got %+v", e)
	}
}

func TestOptInEngineExecutedWhenOptedIn(t *testing.T) {
	bin, marker := fakeEngine(t)
	f := Facts{Engines: map[string]*Engine{}}
	detectEngines(context.Background(), &f, map[string]string{"act3_motion_video": bin}, map[string]bool{"act3_motion_video": true})
	if _, err := os.Stat(marker); err != nil {
		t.Fatal("the engine should be executed for its version when its service is enabled")
	}
	if e := f.Engines["act3_motion_video"]; e == nil || e.Version == "unknown" {
		t.Fatalf("expected a parsed version, got %+v", e)
	}
}

// Bryan, 2026-12-22: we do not use Blender. It is never looked for and never started, even when an old this_server.yaml
// still names a path for it and it is opted in.
func TestBlenderIsNeverDetectedOrStarted(t *testing.T) {
	bin, marker := fakeEngine(t)
	f := Facts{Engines: map[string]*Engine{}}
	detectEngines(context.Background(), &f, map[string]string{"blender": bin}, map[string]bool{"blender": true})
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("blender was executed")
	}
	if e := f.Engines["blender"]; e != nil {
		t.Fatalf("blender should not be an engine, got %+v", e)
	}
}
