package ai

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path"
	"strings"
	"unicode/utf8"

	"github.com/db3ai/framework-go/storage"
)

const patchToolName = "apply_patch"

type patchOperation struct {
	Type, Path, MoveTo string
	Diff               *string
}

type patchResult struct {
	Status string `json:"status"`
	Output string `json:"output"`
}

// NewCodingFileEditor registers native Responses file edits on a host-owned workspace disk.
// The application chooses the disk and authorizes access before exposing the tool.
func NewCodingFileEditor(disk storage.Disk) (Tool, error) {
	if disk == nil {
		return Tool{}, errors.New("a coding file editor requires a workspace disk")
	}
	return Tool{
		Title: "Edit files", MaxArgumentBytes: maxToolArgumentBudget, applyPatch: true,
		ToolDefinition: ToolDefinition{
			Name: patchToolName, Description: "Create, change, move or delete files in the workspace.",
			Parameters: json.RawMessage("{\"type\":\"object\"}"),
		},
		// Applies the authorized edit and returns a model-visible refusal when the workspace declines it.
		Call: func(ctx context.Context, arguments json.RawMessage) (any, error) {
			var operation patchOperation
			if json.Unmarshal(arguments, &operation) != nil {
				return patchResult{Status: "failed", Output: "Invalid file edit."}, nil
			}
			output, err := editWorkspaceFile(ctx, disk, operation)
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if err != nil {
				return patchResult{Status: "failed", Output: err.Error()}, nil
			}
			return patchResult{Status: "completed", Output: output}, nil
		},
		// A delivered edit may already have committed. Resume without applying it twice.
		Recover: func(context.Context, ToolCall) (any, error) {
			return patchResult{Status: "failed", Output: "The earlier edit has no saved result. Inspect the file before retrying."}, nil
		},
	}, nil
}

// needsCodingResponses retains the native protocol for prior workspace calls even if the tool list has changed.
func (request Request) needsCodingResponses() bool {
	if request.applyPatch || request.shell || request.viewImage {
		return true
	}
	for _, message := range request.Messages {
		for _, call := range message.Calls {
			if call.ApplyPatch || call.Shell {
				return true
			}
		}
	}
	return false
}

// patchOutputWire rebuilds the native result from the ordinary durable tool receipt.
func patchOutputWire(id, text string) map[string]string {
	result := savedPatchResult(text)
	return map[string]string{"type": "apply_patch_call_output", "call_id": id, "status": result.Status, "output": result.Output}
}

// savedPatchResult reads a native receipt and closes interrupted or invalid history as failed.
func savedPatchResult(text string) patchResult {
	var result patchResult
	if json.Unmarshal([]byte(text), &result) != nil || (result.Status != "completed" && result.Status != "failed") {
		result = patchResult{Status: "failed", Output: "The earlier edit has no saved result. Inspect the file before retrying."}
	}
	return result
}

// codingPath validates model-selected paths before they reach a workspace disk.
func codingPath(value string) (string, error) {
	name := strings.TrimPrefix(strings.ReplaceAll(strings.TrimSpace(value), "\\", "/"), "./")
	if name == "" || strings.ContainsRune(name, 0) || (len(name) > 1 && name[1] == ':') {
		return "", fmt.Errorf("use a relative path inside the workspace: %q", value)
	}
	for segment := range strings.SplitSeq(name, "/") {
		if segment == "" || segment == ".." {
			return "", fmt.Errorf("use a relative path inside the workspace: %q", value)
		}
	}
	if name = path.Clean(name); name == "." {
		return "", fmt.Errorf("use a relative path inside the workspace: %q", value)
	}
	return name, nil
}

// editWorkspaceFile validates and applies one operation through the authorized disk.
func editWorkspaceFile(ctx context.Context, disk storage.Disk, operation patchOperation) (string, error) {
	name, err := codingPath(operation.Path)
	if err != nil {
		return "", err
	}
	destination := name
	if operation.Type == "update_file" && operation.MoveTo != "" {
		destination, err = codingPath(operation.MoveTo)
		if err != nil {
			return "", err
		}
	}
	current, exists, err := readCodingFile(ctx, disk, name)
	if err != nil {
		return "", err
	}
	switch operation.Type {
	case "create_file":
		if exists {
			return "", fmt.Errorf("%s already exists", name)
		}
	case "delete_file", "update_file":
		if !exists {
			return "", fmt.Errorf("%s does not exist", name)
		}
	default:
		return "", errors.New("unsupported file edit")
	}
	if operation.Type == "delete_file" {
		if err := disk.Remove(ctx, name); err != nil {
			return "", fmt.Errorf("could not delete %s", name)
		}
		return "Deleted " + name, nil
	}
	if operation.Diff == nil {
		return "", errors.New("a file edit requires a diff")
	}
	next, err := applyCodingDiff(current, *operation.Diff, operation.Type == "create_file")
	if err != nil {
		return "", err
	}
	if len(next) > AgentFileUTF8Bytes {
		return "", errors.New("the edited file exceeds the text workspace limit")
	}
	if _, err := disk.Write(ctx, destination, strings.NewReader(next)); err != nil {
		return "", fmt.Errorf("could not write %s", destination)
	}
	if operation.Type == "create_file" {
		return "Created " + name, nil
	}
	if destination != name {
		if err := disk.Remove(ctx, name); err != nil {
			return "", fmt.Errorf("wrote %s but could not remove %s", destination, name)
		}
		return "Moved " + name + " to " + destination, nil
	}
	return "Updated " + name, nil
}

// readCodingFile distinguishes missing files from unreadable or oversized workspace text.
func readCodingFile(ctx context.Context, disk storage.Disk, name string) (string, bool, error) {
	reader, err := disk.Read(ctx, name)
	if errors.Is(err, fs.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("could not read %s", name)
	}
	defer reader.Close()
	bytes, err := io.ReadAll(io.LimitReader(reader, AgentFileUTF8Bytes+1))
	if err != nil || !utf8.Valid(bytes) || len(bytes) > AgentFileUTF8Bytes {
		return "", false, fmt.Errorf("%s could not be read as bounded UTF-8 text", name)
	}
	return string(bytes), true, nil
}
