//go:build unix

package repl

import (
	"os"
	"syscall"
)

// launchTerminal replaces the CLI prelude so only the terminal and app host remain running.
func launchTerminal(command string, args []string) error {
	return syscall.Exec(command, append([]string{command}, args...), os.Environ())
}
