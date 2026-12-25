package ai

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// TestRunningCommands checks that handoffs stay with the originating run and cleanup waits for the runner.
func TestRunningCommands(t *testing.T) {
	ready := make(chan struct{})
	finish := make(chan struct{})
	stopped := make(chan struct{}, 3)
	tools, err := NewCodingCommands(func(ctx context.Context, cmd string, emit func(string)) (CodingCommandResult, error) {
		defer func() { stopped <- struct{}{} }()
		if cmd == "build" {
			emit("one")
			close(ready)
			select {
			case <-finish:
				emit("two")
				return CodingCommandResult{}, nil
			case <-ctx.Done():
			}
		} else {
			<-ctx.Done()
		}
		return CodingCommandResult{}, ctx.Err()
	}, CodingShellOptions{}, 50*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	ctx, closeRun := newCommandScope(t.Context())
	defer closeRun()
	other, closeOther := newCommandScope(t.Context())
	defer closeOther()
	start := func(cmd string) shellOutput {
		t.Helper()
		v, err := tools[0].Call(ctx, json.RawMessage(`{"commands":["`+cmd+`"],"maxOutputLength":50}`))
		if err != nil {
			t.Fatal(err)
		}
		return v.(shellResult).Output[0]
	}
	wait := json.RawMessage(`{"action":"wait","id":1}`)
	out := start("build")
	<-ready
	if out.Stdout != "one" || !strings.Contains(out.Stderr, "running_command") {
		t.Fatal(out)
	}
	if v, err := tools[1].Call(other, wait); err != nil || v != "No such command in this run." {
		t.Fatal(v, err)
	}
	close(finish)
	if v, err := tools[1].Call(ctx, wait); err != nil || !strings.HasSuffix(v.(string), "\ntwo") {
		t.Fatal(v, err)
	}
	if v, _ := tools[1].Call(ctx, wait); v != "No such command in this run." {
		t.Fatal(v)
	}
	start("stop")
	if v, err := tools[1].Call(ctx, json.RawMessage(`{"action":"stop","id":2}`)); err != nil || !strings.Contains(v.(string), "stopped") {
		t.Fatal(v, err)
	}
	start("cleanup")
	closeRun()
	if len(stopped) != 3 {
		t.Fatal("runner still active")
	}
}
