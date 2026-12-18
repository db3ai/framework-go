//go:build !unix

package repl

import (
	"os"
	"os/exec"
)

// launchTerminal attaches the evaluator to the caller's terminal and waits for it to exit.
func launchTerminal(command string, args []string) error {
	child := exec.Command(command, args...)
	child.Stdin, child.Stdout, child.Stderr = os.Stdin, os.Stdout, os.Stderr
	return child.Run()
}
