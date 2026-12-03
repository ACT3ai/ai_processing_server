//go:build windows

package runners

import (
	"os/exec"
	"syscall"
)

// hideWindow keeps a helper command (wsl.exe) from flashing a console window on the render server's desktop.
func hideWindow(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: 0x08000000 /* CREATE_NO_WINDOW */, HideWindow: true}
}
