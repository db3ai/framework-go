package notes

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/db3ai/framework-go/ai"
)

const commandStreamBytes = 1_000_000

// codingRunner returns the executable chosen by the operator.
func codingRunner() string {
	return strings.TrimSpace(os.Getenv("DB3_NOTES_SHELL_RUNNER"))
}

// workspaceCommandRunner binds the Notes editor to its configured workspace gateway.
func workspaceCommandRunner(workspace, executable string) (ai.StreamingCommandRunner, error) {
	if !filepath.IsAbs(executable) {
		return nil, errors.New("DB3_NOTES_SHELL_RUNNER must name an absolute executable path")
	}
	return func(ctx context.Context, command string, emit func(string)) (ai.CodingCommandResult, error) {
		process := exec.CommandContext(ctx, executable, command)
		process.Dir = workspace
		process.Env = []string{"PATH=" + os.Getenv("PATH")}
		process.WaitDelay = time.Second
		stdout, stderr := commandStream{emit: emit}, commandStream{emit: emit}
		process.Stdout, process.Stderr = &stdout, &stderr
		failure := process.Run()
		result := ai.CodingCommandResult{
			Stdout: stdout.data.String(), Stderr: stderr.data.String(),
			TimedOut: errors.Is(ctx.Err(), context.DeadlineExceeded),
		}
		if result.TimedOut {
			return result, nil
		}
		var exitError *exec.ExitError
		if failure != nil && !errors.As(failure, &exitError) {
			return result, failure
		}
		if code := process.ProcessState.ExitCode(); code >= 0 {
			result.ExitCode = &code
		}
		return result, nil
	}, nil
}

type commandStream struct {
	data bytes.Buffer
	emit func(string)
}

// Write drains the subprocess even when the captured portion reaches its memory budget.
func (stream *commandStream) Write(chunk []byte) (int, error) {
	remaining := max(0, commandStreamBytes-stream.data.Len())
	part := chunk[:min(len(chunk), remaining)]
	stream.data.Write(part)
	if stream.emit != nil && len(part) != 0 {
		stream.emit(string(part))
	}
	return len(chunk), nil
}
