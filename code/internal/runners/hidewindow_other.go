//go:build !windows

package runners

import "os/exec"

// hideWindow: only Windows opens console windows for helper commands.
func hideWindow(*exec.Cmd) {}
