package ai

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"
	"unicode/utf16"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/media"
	"github.com/db3ai/framework-go/views"
)

const (
	fileViewReadCharacters = 200_000
	fileViewReadBytes      = 6*fileViewReadCharacters + 4_096
	fileViewWriteBytes     = 6*AgentFileCharacters + 10_000
	fileViewExtensions     = ".md, .html, .svg, .mmd, .csv, .json, .txt"
)

// FileViewChange is the app-facing notice for a committed write or retirement.
type FileViewChange struct {
	ID      string
	Path    string
	Deleted bool
}

// StoreHostedImage publishes an image in the current authorized library and keeps one version per provider call.
func (kind *FileViewKind) StoreHostedImage(ctx context.Context, image HostedImageCall) (any, error) {
	library, err := kind.options.Library(ctx)
	if err != nil {
		return nil, err
	}
	execution := CurrentToolExecution(ctx)
	origin := &media.VersionOrigin{Conversation: execution.ConversationID, Run: execution.RunID, CallID: execution.CallID}
	digest := sha256.Sum256([]byte(execution.RunID + "\x00" + execution.CallID))
	target := fmt.Sprintf("/generated/%x.%s", digest[:12], image.OutputFormat)
	item, created, err := kind.media.StoreItemVersionWithOrigin(ctx, library, target, "image/"+image.OutputFormat, bytes.NewReader(image.Bytes), origin)
	if err != nil {
		return nil, err
	}
	if !item.Recovered {
		if err := kind.changed(ctx, item, false); err != nil {
			return nil, err
		}
	}
	return fileWriteResult(item, created), nil
}

// LoadHostedImage resolves the exact published version under the current workspace scope.
func (kind *FileViewKind) LoadHostedImage(ctx context.Context, image HostedImageCall) ([]byte, error) {
	var stored struct{ Path, Version string }
	if json.Unmarshal(image.Stored, &stored) != nil || stored.Path == "" || !db.ValidID(stored.Version) {
		return nil, ErrHostedImageRetention
	}
	library, err := kind.options.Library(ctx)
	if err != nil {
		return nil, err
	}
	item, err := kind.media.FindItemVersion(ctx, library, stored.Path, stored.Version)
	if err != nil {
		return nil, err
	}
	_, stream, err := kind.media.Open(ctx, library, item.File.ID)
	if err != nil {
		return nil, err
	}
	defer stream.Close()
	return io.ReadAll(io.LimitReader(stream, maxHostedImageBytes+1))
}

// FileViewKindOptions resolves a library from the application's trusted request or run.
type FileViewKindOptions struct {
	Library func(context.Context) (media.Library, error)
	Changed func(context.Context, FileViewChange) error
}

// FileViewKind makes versioned private media available as the agent's file views.
type FileViewKind struct {
	media   *media.Manager
	options FileViewKindOptions
}

// NewFileViewKind binds file views to an explicit media manager and scope resolver.
func NewFileViewKind(manager *media.Manager, options FileViewKindOptions) (*FileViewKind, error) {
	if manager == nil || options.Library == nil {
		return nil, errors.New("agent file views require an authorized media library")
	}
	return &FileViewKind{media: manager, options: options}, nil
}

// Instructions describes view targets and the first 40 files in the authorized workspace.
func (kind *FileViewKind) Instructions(ctx context.Context) (string, error) {
	library, err := kind.options.Library(ctx)
	if err != nil {
		return "", err
	}
	items, err := kind.media.ListVersionedItems(ctx, library, 41)
	if err != nil {
		return "", err
	}
	var instructions strings.Builder
	instructions.WriteString("Files for this work live in the workspace. Write plans, diagrams, tables or prototypes with file_write. Writing an existing path adds a version. Show a file as [label](view:file/id), and pin an earlier version with @version. Use file_delete only when the person asks.\n")
	if len(items) == 0 {
		instructions.WriteString("- No files yet.")
	}
	for _, item := range items[:min(40, len(items))] {
		fmt.Fprintf(&instructions, "- %s (%s): %s\n", item.Path, item.File.MIMEType, fileViewLink(item.ID))
	}
	if len(items) > 40 {
		instructions.WriteString("- Older files: file_list.")
	}
	return instructions.String(), nil
}

// Tools returns the four file view tools. Recovery repeats reads and never reruns a mutation.
func (kind *FileViewKind) Tools() []Tool {
	return []Tool{
		{
			Title: "Write file", MaxArgumentBytes: fileViewWriteBytes,
			ToolDefinition: ToolDefinition{Name: "file_write", Description: "Create a text file or save a new version at its path. Paths end in " + fileViewExtensions + ".",
				Parameters: json.RawMessage(`{"type":"object","properties":{"path":{"type":"string","maxLength":300},"content":{"type":"string","maxLength":1000000}},"required":["path","content"],"additionalProperties":false}`)},
			Call: kind.write, Recover: kind.recoverWrite,
		},
		{
			Title: "Read file", MaxResultBytes: fileViewReadBytes,
			ToolDefinition: ToolDefinition{Name: "file_read", Description: "Read a text file by path or ID, optionally at an older version.",
				Parameters: json.RawMessage(`{"type":"object","properties":{"file":{"type":"string","maxLength":300},"version":{"type":["string","null"],"maxLength":26}},"required":["file","version"],"additionalProperties":false}`)},
			Call: kind.read, Recover: recoverFileViewRead(kind.read),
		},
		{
			Title: "List files", MaxResultBytes: fileViewReadBytes,
			ToolDefinition: ToolDefinition{Name: "file_list", Description: "List files, most recently changed first, with their links.",
				Parameters: json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`)},
			Call: kind.list, Recover: recoverFileViewRead(kind.list),
		},
		{
			Title: "Delete file",
			ToolDefinition: ToolDefinition{Name: "file_delete", Description: "Delete a file and all its versions. Only when the person asked.",
				Parameters: json.RawMessage(`{"type":"object","properties":{"file":{"type":"string","maxLength":300}},"required":["file"],"additionalProperties":false}`)},
			Call: kind.delete,
		},
	}
}

// recoverFileViewRead reopens the currently authorized scope without repeating mutations.
func recoverFileViewRead(read func(context.Context, json.RawMessage) (any, error)) func(context.Context, ToolCall) (any, error) {
	return func(ctx context.Context, call ToolCall) (any, error) {
		return read(ctx, call.Argument)
	}
}

// write validates text before storing it and binds provenance to the runtime's actual root run.
func (kind *FileViewKind) write(ctx context.Context, arguments json.RawMessage) (any, error) {
	var input struct {
		Path    string  `json:"path"`
		Content *string `json:"content"`
	}
	if !decodeFileViewInput(arguments, &input) || input.Content == nil || !FileTextFits(*input.Content, AgentFileCharacters) {
		return fileViewError("Supply a path and bounded text content."), nil
	}
	target, mimeType, valid := AgentFileTarget(input.Path)
	if !valid {
		return fileViewError("Use a path inside the files, ending in " + fileViewExtensions + "."), nil
	}
	library, err := kind.options.Library(ctx)
	if err != nil {
		return nil, err
	}
	var origin *media.VersionOrigin
	if execution := CurrentToolExecution(ctx); execution.RunID != "" {
		origin = &media.VersionOrigin{Conversation: execution.ConversationID, Run: execution.RunID, CallID: execution.CallID}
	}
	item, created, err := kind.media.StoreItemVersionWithOrigin(ctx, library, target, mimeType, strings.NewReader(*input.Content), origin)
	if err != nil {
		return nil, err
	}
	if !item.Recovered {
		if err := kind.changed(ctx, item, false); err != nil {
			return nil, err
		}
	}
	return fileWriteResult(item, created), nil
}

// recoverWrite repairs a missing result from a committed revision without replaying the write.
func (kind *FileViewKind) recoverWrite(ctx context.Context, call ToolCall) (any, error) {
	var arguments struct {
		Path string `json:"path"`
	}
	execution := CurrentToolExecution(ctx)
	if execution.RunID == "" || json.Unmarshal(call.Argument, &arguments) != nil {
		return nil, ErrInterruptedTool
	}
	path, _, valid := AgentFileTarget(arguments.Path)
	if !valid {
		return nil, ErrInterruptedTool
	}
	library, err := kind.options.Library(ctx)
	if err != nil {
		return nil, err
	}
	item, created, err := kind.media.RecoverItemVersion(ctx, library,
		media.VersionOrigin{Conversation: execution.ConversationID, Run: execution.RunID, CallID: call.ID}, path)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrInterruptedTool
	}
	if err != nil {
		return nil, err
	}
	return fileWriteResult(item, created), nil
}

// fileWriteResult uses the stable item, exact revision and the original creation flag.
func fileWriteResult(item media.VersionedItem, created bool) map[string]any {
	return map[string]any{"path": item.Path, "link": fileViewLink(item.ID), "version": item.File.ID, "created": created}
}

// read resolves the selected file and revision through the authorized library before opening bytes.
func (kind *FileViewKind) read(ctx context.Context, arguments json.RawMessage) (any, error) {
	var input struct {
		File    string  `json:"file"`
		Version *string `json:"version"`
	}
	if !decodeFileViewInput(arguments, &input) || !FileTextFits(input.File, 300) ||
		(input.Version != nil && !FileTextFits(*input.Version, 26)) {
		return fileViewError("Supply a file and an optional revision ID."), nil
	}
	library, err := kind.options.Library(ctx)
	if err != nil {
		return nil, err
	}
	item, err := kind.media.FindItemVersion(ctx, library, fileViewSelector(input.File), "")
	if errors.Is(err, sql.ErrNoRows) {
		return fileViewError("No file has that path or id. Use file_list."), nil
	}
	if err != nil {
		return nil, err
	}
	if input.Version != nil && *input.Version != "" && *input.Version != item.File.ID {
		item, err = kind.media.FindItemVersion(ctx, library, item.ID, *input.Version)
		if errors.Is(err, sql.ErrNoRows) {
			return fileViewError("That file has no such version."), nil
		}
		if err != nil {
			return nil, err
		}
	}
	mimeType := item.File.MIMEType
	if !strings.HasPrefix(mimeType, "text/") && !strings.HasSuffix(mimeType, "+xml") && !strings.HasSuffix(mimeType, "/json") {
		return map[string]string{"path": item.Path, "type": mimeType, "error": "This file is not text. Attached spreadsheets can be read with read_attached_rows."}, nil
	}
	_, stream, err := kind.media.Open(ctx, library, item.File.ID)
	if err != nil {
		return nil, err
	}
	defer stream.Close()
	text, truncated, err := readFileViewText(stream)
	if err != nil {
		return nil, err
	}
	return map[string]any{"path": item.Path, "type": mimeType, "version": item.File.ID, "text": text, "truncated": truncated}, nil
}

// list exposes the same recent files and stable view links as the instructions.
func (kind *FileViewKind) list(ctx context.Context, arguments json.RawMessage) (any, error) {
	if !decodeFileViewInput(arguments, &struct{}{}) {
		return fileViewError("file_list takes no arguments."), nil
	}
	library, err := kind.options.Library(ctx)
	if err != nil {
		return nil, err
	}
	items, err := kind.media.ListVersionedItems(ctx, library, 200)
	if err != nil {
		return nil, err
	}
	files := make([]map[string]string, 0, len(items))
	for _, item := range items {
		files = append(files, map[string]string{
			"path": item.Path, "link": fileViewLink(item.ID), "type": item.File.MIMEType,
			"updatedAt": item.ChangedAt.Format("2006-01-02T15:04:05.000Z"),
		})
	}
	return map[string]any{"files": files}, nil
}

// delete resolves the library and stable ID before retiring every revision of that item.
func (kind *FileViewKind) delete(ctx context.Context, arguments json.RawMessage) (any, error) {
	var input struct {
		File string `json:"file"`
	}
	if !decodeFileViewInput(arguments, &input) || !FileTextFits(input.File, 300) {
		return fileViewError("Supply a file to delete."), nil
	}
	library, err := kind.options.Library(ctx)
	if err != nil {
		return nil, err
	}
	item, err := kind.media.FindItemVersion(ctx, library, fileViewSelector(input.File), "")
	if errors.Is(err, sql.ErrNoRows) {
		return fileViewError("No file has that path or id."), nil
	}
	if err != nil {
		return nil, err
	}
	if err := kind.media.DeleteVersionedItem(ctx, library, item.ID); err != nil {
		return nil, err
	}
	if err := kind.changed(ctx, item, true); err != nil {
		return nil, err
	}
	return map[string]string{"deleted": item.Path}, nil
}

// changed informs the application after the media service commits the effect.
func (kind *FileViewKind) changed(ctx context.Context, item media.VersionedItem, deleted bool) error {
	if kind.options.Changed == nil {
		return nil
	}
	return kind.options.Changed(ctx, FileViewChange{ID: item.ID, Path: item.Path, Deleted: deleted})
}

// decodeFileViewInput checks a strict object and rejects model-supplied identity fields.
func decodeFileViewInput(arguments json.RawMessage, destination any) bool {
	decoder := json.NewDecoder(bytes.NewReader(arguments))
	decoder.DisallowUnknownFields()
	return decoder.Decode(destination) == nil && errors.Is(decoder.Decode(new(any)), io.EOF)
}

// fileViewSelector follows the view contract for a stable ID or slash-prefixed path.
func fileViewSelector(value string) string {
	if db.ValidID(value) {
		return value
	}
	return path.Clean("/" + strings.TrimSpace(value))
}

// fileViewLink turns the persistence-issued item identity into its portable target.
func fileViewLink(id string) string {
	link, _ := views.Link(views.Ref{Kind: "file", ID: id})
	return link
}

// fileViewError returns a model-visible, storage-neutral rejection.
func fileViewError(message string) map[string]string {
	return map[string]string{"error": message}
}

// readFileViewText decodes whole Unicode characters across stream boundaries and caps UTF-16 length.
func readFileViewText(source io.Reader) (string, bool, error) {
	reader := bufio.NewReader(source)
	var content strings.Builder
	remaining := fileViewReadCharacters
	first := true
	for {
		char, _, err := reader.ReadRune()
		if errors.Is(err, io.EOF) {
			return content.String(), false, nil
		}
		if err != nil {
			return "", false, err
		}
		if first {
			first = false
			if char == '\uFEFF' {
				continue
			}
		}
		remaining -= utf16.RuneLen(char)
		if remaining < 0 {
			return content.String(), true, nil
		}
		content.WriteRune(char)
	}
}
