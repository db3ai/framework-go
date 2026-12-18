package notes

import (
	"database/sql"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/media"
	"github.com/db3ai/framework-go/server"
	"github.com/db3ai/framework-go/views"
)

const (
	workspaceFileScope = "notes.workspace"
	workspaceFileKey   = "agent-files"
	workspaceFileLimit = 6_010_000
)

// mountWorkspaceFiles exposes managed private versions through the normal Notes session.
func (app *HTTP) mountWorkspaceFiles(mux *http.ServeMux) {
	const collection = "/api/note-workspaces/{organization}/files"
	const member = collection + "/{item}"
	mux.HandleFunc("GET "+collection, app.requireUser(app.workspaceFiles))
	mux.Handle("POST "+collection, server.WithBufferedJSONBodyLimit(app.requireUser(app.workspaceFiles), workspaceFileLimit))
	mux.HandleFunc("GET "+member, app.requireUser(app.workspaceFiles))
	mux.Handle("POST "+member+"/versions", server.WithBufferedJSONBodyLimit(app.requireUser(app.workspaceFiles), workspaceFileLimit))
	mux.HandleFunc("DELETE "+member, app.requireUser(app.workspaceFiles))
}

// workspaceFiles verifies access before opening the independent media scope or consuming input.
func (app *HTTP) workspaceFiles(w http.ResponseWriter, r *http.Request, actor auth.User) {
	scope, allowed := app.ownedWorkspace(w, r, actor)
	if !allowed {
		return
	}
	if app.media == nil {
		writeError(w, http.StatusServiceUnavailable, "File storage is unavailable.")
		return
	}
	id := r.PathValue("item")
	if r.Method == http.MethodPost && id == "" {
		app.saveWorkspaceFile(w, r, scope.ID)
		return
	}

	if id != "" && !db.ValidID(id) {
		writeError(w, http.StatusBadRequest, "Invalid file reference.")
		return
	}
	ctx := r.Context()
	library, err := app.media.FindLibrary(ctx, workspaceFileScope, scope.ID, workspaceFileKey)
	if id == "" && errors.Is(err, sql.ErrNoRows) {
		reply(w, http.StatusOK, map[string]any{"files": []workspaceFile{}})
		return
	}
	if err != nil {
		workspaceFileError(w, err)
		return
	}
	switch {
	case id == "":
		items, err := app.media.ListVersionedItems(ctx, library, 200)
		if err != nil {
			workspaceFileError(w, err)
			return
		}
		files := make([]workspaceFile, 0, len(items))
		for _, item := range items {
			files = append(files, projectWorkspaceFile(item))
		}
		reply(w, http.StatusOK, map[string]any{"files": files})
	case r.Method == http.MethodPost:
		app.reviseWorkspaceFile(w, r, library, id)
	case r.Method == http.MethodDelete:
		if err := app.media.DeleteVersionedItem(ctx, library, id); err != nil {
			workspaceFileError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		app.downloadWorkspaceFile(w, r, library, id)
	}
}

// reviseWorkspaceFile commits a new text revision to the authorized item without reopening its path.
func (app *HTTP) reviseWorkspaceFile(w http.ResponseWriter, r *http.Request, library media.Library, id string) {
	var body struct {
		Content *string `json:"content"`
	}
	if !readJSON(w, r, &body, workspaceFileLimit) || body.Content == nil || !ai.FileTextFits(*body.Content, ai.AgentFileCharacters) {
		writeError(w, http.StatusBadRequest, "Supply bounded text content.")
		return
	}
	ctx := r.Context()
	current, err := app.media.FindItemVersion(ctx, library, id, "")
	if err != nil {
		workspaceFileError(w, err)
		return
	}
	_, mimeType, editable := ai.AgentFileTarget(current.Path)
	if !editable || current.File.MIMEType != mimeType {
		writeError(w, http.StatusUnsupportedMediaType, "This file cannot be edited as text.")
		return
	}
	item, err := app.media.StoreVersion(ctx, library, id, strings.NewReader(*body.Content), media.RevisionOptions{})
	if err != nil {
		workspaceFileError(w, err)
		return
	}
	reply(w, http.StatusCreated, map[string]any{"file": projectWorkspaceFile(item)})
}

// saveWorkspaceFile bounds the text write and returns the stable link and exact committed revision.
func (app *HTTP) saveWorkspaceFile(w http.ResponseWriter, r *http.Request, scope string) {
	var body struct {
		Path    string  `json:"path"`
		Content *string `json:"content"`
	}
	if !readJSON(w, r, &body, workspaceFileLimit) || body.Content == nil || !ai.FileTextFits(*body.Content, ai.AgentFileCharacters) {
		writeError(w, http.StatusBadRequest, "Supply a supported path and bounded text content.")
		return
	}
	path, mimeType, valid := ai.AgentFileTarget(body.Path)
	if !valid {
		writeError(w, http.StatusBadRequest, "Supply a supported path and bounded text content.")
		return
	}
	ctx := r.Context()
	library, err := app.media.LibraryFor(ctx, workspaceFileScope, scope, workspaceFileKey)
	if err != nil {
		workspaceFileError(w, err)
		return
	}
	item, created, err := app.media.StoreItemVersion(ctx, library, path, mimeType, strings.NewReader(*body.Content))
	if err != nil {
		workspaceFileError(w, err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	reply(w, status, map[string]any{"file": projectWorkspaceFile(item), "created": created})
}

// downloadWorkspaceFile rejects foreign revisions and serves active text types as private downloads.
func (app *HTTP) downloadWorkspaceFile(w http.ResponseWriter, r *http.Request, library media.Library, id string) {
	query, err := url.ParseQuery(r.URL.RawQuery)
	versions := query["version"]
	if err != nil || len(versions) > 1 || (len(versions) == 1 && !db.ValidID(versions[0])) {
		writeError(w, http.StatusBadRequest, "Invalid file reference.")
		return
	}
	ctx := r.Context()
	item, err := app.media.FindItemVersion(ctx, library, id, query.Get("version"))
	if err != nil {
		workspaceFileError(w, err)
		return
	}
	file, stream, err := app.media.Open(ctx, library, item.File.ID)
	if err != nil {
		workspaceFileError(w, err)
		return
	}
	defer stream.Close()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(file.Size, 10))
	w.Header().Set("Content-Disposition", "attachment")
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	_, _ = io.Copy(w, stream)
}

// workspaceFile is the portable public projection, with all disk identity held on the server.
type workspaceFile struct {
	ID        string               `json:"id"`
	Path      string               `json:"path"`
	Link      string               `json:"link"`
	Version   string               `json:"version"`
	MIMEType  string               `json:"type"`
	Size      int64                `json:"size"`
	UpdatedAt string               `json:"updatedAt"`
	WrittenBy *media.VersionOrigin `json:"writtenBy,omitempty"`
}

// projectWorkspaceFile formats media metadata and the stable link used in Markdown.
func projectWorkspaceFile(item media.VersionedItem) workspaceFile {
	link, _ := views.Link(views.Ref{Kind: "file", ID: item.ID})
	return workspaceFile{ID: item.ID, Path: item.Path, Link: link, Version: item.File.ID,
		MIMEType: item.File.MIMEType, Size: item.File.Size, UpdatedAt: item.ChangedAt.Format("2006-01-02T15:04:05.000Z"),
		WrittenBy: item.WrittenBy}
}

// workspaceFileError keeps missing and unauthorized workspace items indistinguishable.
func workspaceFileError(w http.ResponseWriter, err error) {
	if errors.Is(err, media.ErrFolderConflict) || errors.Is(err, media.ErrLegacyPathConflict) {
		writeError(w, http.StatusConflict, "The media path conflicts with the workspace tree.")
		return
	}
	if errors.Is(err, sql.ErrNoRows) || errors.Is(err, fs.ErrNotExist) {
		writeError(w, http.StatusNotFound, "File not found.")
		return
	}
	report(w, err)
}
