// Package repl serves native app operations to a developer's JavaScript console.
package repl

import (
	_ "embed"
	"fmt"
	"os"
	"os/exec"
)

//go:embed terminal.mjs
var terminalSource string

// Launch starts the scripting console in the current terminal. The console
// opens an owned instance of this executable with the repl:bridge command.
func Launch() error {
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	node, err := exec.LookPath("node")
	if err != nil {
		return fmt.Errorf("db3 repl requires Node.js on PATH: %w", err)
	}
	return launchTerminal(node, []string{"--input-type=module", "--eval", terminalSource, "--", executable})
}
