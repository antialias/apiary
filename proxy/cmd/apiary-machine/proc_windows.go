//go:build windows

package main

import (
	"os/exec"
	"syscall"
)

const createNoWindow = 0x08000000

// hideWindow keeps a console program the connector runs from opening a
// window when the connector runs as a service.
func hideWindow(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true, CreationFlags: createNoWindow}
}

var procFreeConsole = kernel32.NewProc("FreeConsole")

// detachConsole lets go of the console a scheduled task opened for it.
func detachConsole() { procFreeConsole.Call() }
