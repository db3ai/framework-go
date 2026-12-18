package notes

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/config"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/media"
	"github.com/db3ai/framework-go/media/raster"
	"github.com/db3ai/framework-go/storage"
	"github.com/go-sql-driver/mysql"
)

const attachmentScope = "notes.note"
const attachmentKey = "attachments"
const attachmentMIME = "application/octet-stream"

// MaxAttachmentBytes is the default Notes request limit, independent of the selected disk.
const MaxAttachmentBytes = 1 << 20
const largestAttachmentLimit = 64 << 20

var attachmentName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._ -]{0,119}$`)
var noteAttachmentModel = defineNoteAttachmentModel()

// AttachmentByteLimit validates the Notes upload setting captured by the host at boot.
func AttachmentByteLimit(settings config.Config) (int64, error) {
	value, err := settings.Get("notes.attachmentMaxBytes", "")
	if err != nil {
		return 0, err
	}
	raw, ok := value.(string)
	if !ok {
		return 0, errors.New("configuration notes.attachmentMaxBytes must be a string")
	}
	return ParseAttachmentByteLimit(raw)
}

// ParseAttachmentByteLimit resolves the shared Notes environment option before any disk is opened.
func ParseAttachmentByteLimit(value string) (int64, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return MaxAttachmentBytes, nil
	}
	parsed, err := strconv.ParseUint(value, 10, 32)
	if err != nil || parsed < 1 || parsed > largestAttachmentLimit {
		return 0, errors.New("DB3_NOTES_ATTACHMENT_MAX_BYTES must be an integer from 1 to 67108864")
	}
	return int64(parsed), nil
}

// WithAttachmentByteLimit bounds the private upload route while preserving all existing disk bindings.
func (app *HTTP) WithAttachmentByteLimit(limit int64) (*HTTP, error) {
	if limit < 1 || limit > largestAttachmentLimit {
		return nil, errors.New("Notes attachment limit must be between 1 and 67108864 bytes")
	}
	configured := *app
	configured.attachmentMaxBytes = limit
	return &configured, nil
}

// defineNoteAttachmentModel declares the existing association and its note relation.
func defineNoteAttachmentModel() *db.Model {
	model, err := db.DefineModel(db.ModelOptions{
		Table: "db3_go_note_attachments", Primary: "fileId",
		Indexes: []migrations.SchemaIndex{
			{Name: "note_id", Columns: []string{"note", "fileId"}},
		},
		ForeignKeys: []migrations.ForeignKey{
			{Column: "fileId", TargetTable: "db3_go_media_files", TargetColumn: "id", OnDelete: "CASCADE", LegacyUnnamed: true},
		},
		Fields: []db.Field{
			db.ULID("fileId", "file_id", false),
			db.Link("note", func() *db.Model { return noteModel }, db.LinkOptions{
				Required: true, OnDelete: "RESTRICT", LegacyUnnamed: true,
			}),
		},
	})
	if err != nil {
		panic(err)
	}
	return model
}

// WithAttachments configures private file storage while keeping disk lifecycle with the host.
func (app *HTTP) WithAttachments(disk media.Disk) (*HTTP, error) {
	manager, err := media.New(app.pool, disk)
	return app.withMedia(manager, err)
}

// WithAttachmentDisks selects a default for new uploads and preserves every file's recorded disk.
func (app *HTTP) WithAttachmentDisks(disks *storage.Disks) (*HTTP, error) {
	manager, err := media.NewWithDisks(app.pool, disks)
	configured, err := app.withMedia(manager, err)
	if err != nil {
		return nil, err
	}
	configured.attachmentDisks = disks
	return configured, nil
}

// WithAttachmentImageCache enables the native encoder with the existing Notes media bindings.
func (app *HTTP) WithAttachmentImageCache(options media.ImageVariantOptions) (*HTTP, error) {
	if app.media == nil {
		return nil, errors.New("configure Notes attachment storage before its image cache")
	}
	manager, err := app.media.WithImageVariants(options, raster.Variant)
	if err != nil {
		return nil, err
	}
	return app.withMedia(manager.WithImageReconstructor(raster.Reconstruct), nil)
}

// withMedia applies the attachment service without taking ownership of the disk providers.
func (app *HTTP) withMedia(manager *media.Manager, err error) (*HTTP, error) {
	if err != nil {
		return nil, err
	}
	configured := *app
	configured.media = manager
	configured.imageSlots = make(chan struct{}, 2)
	configured.queuedAI, err = configured.noteQueue()
	if err != nil {
		return nil, err
	}
	return &configured, nil
}

// attachments authorizes the note before resolving its library or consuming upload bytes.
func (app *HTTP) attachments(w http.ResponseWriter, request *http.Request, user auth.User) {
	ctx := request.Context()
	note, err := app.notes.Find(ctx, user.ID, request.PathValue("id"))
	if err != nil {
		report(w, err)
		return
	}
	if app.media == nil {
		writeError(w, http.StatusServiceUnavailable, "Attachment storage is unavailable.")
		return
	}
	fileID := request.PathValue("fileId")
	if fileID != "" && !db.ValidID(fileID) {
		writeError(w, http.StatusBadRequest, "Check the supplied fields and their length limits.")
		return
	}
	if request.Method == http.MethodPost {
		app.uploadAttachment(w, request, note.ID)
		return
	}
	if fileID == "" {
		app.listAttachments(w, ctx, note.ID)
		return
	}
	app.serveAttachment(w, request, note.ID, fileID)
}

// uploadAttachment streams a bounded request and publishes metadata only after association succeeds.
func (app *HTTP) uploadAttachment(w http.ResponseWriter, request *http.Request, noteID string) {
	contentType := request.Header.Get("Content-Type")
	if len(request.Header.Values("Content-Type")) != 1 || contentType != attachmentMIME &&
		!ai.IsModelImageType(contentType) && !ai.IsModelDocumentType(contentType) {
		writeError(w, http.StatusUnsupportedMediaType, "Use application/octet-stream or a supported image or document type.")
		return
	}
	name := request.Header.Get("X-Filename")
	if len(request.Header.Values("X-Filename")) != 1 || !attachmentName.MatchString(name) || strings.HasSuffix(name, " ") {
		writeError(w, http.StatusBadRequest, "Supply a valid attachment filename.")
		return
	}
	if request.ContentLength > app.attachmentMaxBytes {
		writeError(w, http.StatusRequestEntityTooLarge, "Attachment exceeds the upload limit.")
		return
	}
	body := bufio.NewReaderSize(http.MaxBytesReader(w, request.Body, app.attachmentMaxBytes), 16)
	if _, err := body.Peek(1); err != nil {
		writeError(w, http.StatusBadRequest, "Supply a nonempty attachment.")
		return
	}
	if contentType != attachmentMIME {
		first, err := body.Peek(16)
		var oversized *http.MaxBytesError
		if errors.As(err, &oversized) {
			writeError(w, http.StatusRequestEntityTooLarge, "Attachment exceeds the upload limit.")
			return
		}
		matches := ai.IsModelImageType(contentType) && http.DetectContentType(first) == contentType ||
			ai.MatchesDocumentSignature(contentType, first)
		if err != nil && !errors.Is(err, io.EOF) || !matches {
			writeError(w, http.StatusBadRequest, "Attachment bytes do not match the declared file type.")
			return
		}
	}
	ctx := request.Context()
	file, err := app.storeNoteAttachment(ctx, noteID, name, contentType, body, "")
	if err != nil {
		var oversized *http.MaxBytesError
		if errors.As(err, &oversized) || errors.Is(err, storage.ErrFileTooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "Attachment exceeds the upload limit.")
		} else if mysqlCode(err, 1452) {
			writeError(w, http.StatusNotFound, "Note not found.")
		} else {
			report(w, err)
		}
		return
	}
	reply(w, http.StatusCreated, map[string]media.File{"attachment": file})
}

// storeNoteAttachment adopts a verified private file through the normal Notes disk binding.
func (app *HTTP) storeNoteAttachment(ctx context.Context, noteID, name, contentType string, body io.Reader, requiredOwner string) (media.File, error) {
	library, err := app.media.LibraryFor(ctx, attachmentScope, noteID, attachmentKey)
	if err != nil {
		return media.File{}, err
	}
	file, err := app.media.Store(ctx, library, name, contentType, body)
	if err != nil {
		return media.File{}, err
	}
	return app.finishAttachment(ctx, noteID, library, file, requiredOwner)
}

// finishAttachment handles the final association and compensates for a concurrently removed note.
func (app *HTTP) finishAttachment(ctx context.Context, noteID string, library media.Library, file media.File, requiredOwner string) (media.File, error) {
	if err := app.adoptAttachment(ctx, noteID, file.ID, requiredOwner); err != nil {
		if mysqlCode(err, 1452) || errors.Is(err, sql.ErrNoRows) {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if cleanupErr := app.media.Delete(cleanup, library, file.ID); cleanupErr != nil {
				return media.File{}, cleanupErr
			}
		}
		return media.File{}, err
	}
	return file, nil
}

// uploadReconstructedAttachment binds a route's access policy before accepting authorized raster bytes.
func (app *HTTP) uploadReconstructedAttachment(visibility storage.Visibility) func(http.ResponseWriter, *http.Request, auth.User) {
	return func(w http.ResponseWriter, request *http.Request, user auth.User) {
		app.reconstructAttachment(w, request, user, visibility)
	}
}

// reconstructAttachment stores a canonical raster and only links a public image while its owner still matches.
func (app *HTTP) reconstructAttachment(w http.ResponseWriter, request *http.Request, user auth.User, visibility storage.Visibility) {
	ctx := request.Context()
	note, err := app.notes.Find(ctx, user.ID, request.PathValue("id"))
	if err != nil {
		report(w, err)
		return
	}
	if app.media == nil {
		writeError(w, http.StatusServiceUnavailable, "Attachment storage is unavailable.")
		return
	}
	mimeType := request.Header.Get("Content-Type")
	if len(request.Header.Values("Content-Type")) != 1 || !media.ReconstructibleImageType(mimeType) {
		writeError(w, http.StatusUnsupportedMediaType, "Use a supported raster image type.")
		return
	}
	name := request.Header.Get("X-Filename")
	if len(request.Header.Values("X-Filename")) != 1 || !attachmentName.MatchString(name) || strings.HasSuffix(name, " ") {
		writeError(w, http.StatusBadRequest, "Supply a valid attachment filename.")
		return
	}
	limit := min(app.attachmentMaxBytes, media.MaxImageVariantBytes)
	if request.ContentLength > limit {
		writeError(w, http.StatusRequestEntityTooLarge, "Attachment exceeds the upload limit.")
		return
	}
	body := bufio.NewReader(http.MaxBytesReader(w, request.Body, limit))
	if _, err := body.Peek(1); err != nil {
		writeError(w, http.StatusBadRequest, "Supply a nonempty attachment.")
		return
	}
	library, err := app.media.LibraryFor(ctx, attachmentScope, note.ID, attachmentKey)
	if err != nil {
		report(w, err)
		return
	}
	file, _, err := app.media.StoreReconstructedVisibleImage(ctx, library, name, mimeType, body, limit, media.ReconstructedImageOptions{Visibility: visibility})
	if err != nil {
		var oversized *http.MaxBytesError
		switch {
		case errors.As(err, &oversized), errors.Is(err, storage.ErrFileTooLarge):
			writeError(w, http.StatusRequestEntityTooLarge, "Attachment exceeds the upload limit.")
		case errors.Is(err, media.ErrImageFormat):
			writeError(w, http.StatusUnprocessableEntity, "Attachment image could not be reconstructed.")
		case errors.Is(err, media.ErrImageBusy), errors.Is(err, context.DeadlineExceeded):
			writeError(w, http.StatusServiceUnavailable, "Image processing is temporarily unavailable.")
		default:
			report(w, err)
		}
		return
	}
	var requiredOwner string
	if visibility == storage.VisibilityPublic {
		requiredOwner = user.ID
	}
	file, err = app.finishAttachment(ctx, note.ID, library, file, requiredOwner)
	if err != nil {
		if mysqlCode(err, 1452) || errors.Is(err, sql.ErrNoRows) {
			writeError(w, http.StatusNotFound, "Note not found.")
		} else {
			report(w, err)
		}
		return
	}
	if visibility == storage.VisibilityPublic {
		w.Header().Set("Location", "/api/notes/"+note.ID+"/public-images/"+file.ID)
	}
	reply(w, http.StatusCreated, map[string]media.File{"attachment": file})
}

// publicImage streams an adopted raster whose immutable storage access explicitly allows publication.
func (app *HTTP) publicImage(w http.ResponseWriter, request *http.Request) {
	noteID, fileID := request.PathValue("id"), request.PathValue("fileId")
	if !db.ValidID(noteID) || !db.ValidID(fileID) {
		writeError(w, http.StatusBadRequest, "Check the supplied fields and their length limits.")
		return
	}
	if app.media == nil {
		writeError(w, http.StatusServiceUnavailable, "Attachment storage is unavailable.")
		return
	}
	ctx := request.Context()
	library, err := app.adoptedLibrary(ctx, noteID, fileID)
	if err != nil {
		reportAttachment(w, err)
		return
	}
	file, err := app.media.File(ctx, library, fileID)
	if err != nil {
		reportAttachment(w, err)
		return
	}
	if file.Visibility != storage.VisibilityPublic || !media.ReconstructibleImageType(file.MIMEType) {
		reportAttachment(w, sql.ErrNoRows)
		return
	}
	_, reader, err := app.media.Open(ctx, library, fileID)
	if err != nil {
		reportAttachment(w, err)
		return
	}
	defer reader.Close()
	w.Header().Set("Content-Type", file.MIMEType)
	w.Header().Set("Content-Length", strconv.FormatInt(file.Size, 10))
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	_, _ = io.Copy(w, reader)
}

// adoptAttachment binds the stored object to its owning note after successful upload.
func (app *HTTP) adoptAttachment(ctx context.Context, noteID, fileID, requiredOwner string) error {
	if requiredOwner != "" {
		result, err := app.pool.ExecContext(ctx, `INSERT INTO db3_go_note_attachments (file_id,note_id)
			SELECT ?,id FROM db3_go_notes WHERE id=? AND owner_id=?`, fileID, noteID, requiredOwner)
		if err != nil {
			return err
		}
		count, err := result.RowsAffected()
		if err == nil && count == 0 {
			return sql.ErrNoRows
		}
		return err
	}
	record, err := noteAttachmentModel.New(app.pool)
	if err != nil {
		return err
	}
	if err := record.Set("fileId", fileID); err != nil {
		return err
	}
	if err := record.Set("note", noteID); err != nil {
		return err
	}
	return record.Save(ctx)
}

// listAttachments reads only adopted, ready metadata and returns one bounded page.
func (app *HTTP) listAttachments(w http.ResponseWriter, ctx context.Context, noteID string) {
	rows, err := app.pool.QueryContext(ctx, `SELECT f.id,f.name,f.mime_type,f.size,f.visibility
		FROM db3_go_note_attachments a JOIN db3_go_media_files f ON f.id=a.file_id
		JOIN db3_go_media_libraries l ON l.id=f.library_id
		WHERE a.note_id=? AND l.scope_type=? AND l.scope_id=? AND l.library_key=?
		AND f.status='ready' ORDER BY f.id DESC LIMIT 100`, noteID, attachmentScope, noteID, attachmentKey)
	if err != nil {
		report(w, err)
		return
	}
	defer rows.Close()
	files := []media.File{}
	for rows.Next() {
		var file media.File
		if err := rows.Scan(&file.ID, &file.Name, &file.MIMEType, &file.Size, &file.Visibility); err != nil {
			report(w, err)
			return
		}
		files = append(files, file)
	}
	if err := rows.Err(); err != nil {
		report(w, err)
		return
	}
	reply(w, http.StatusOK, map[string][]media.File{"attachments": files})
}

// serveAttachment checks adoption and media scope before opening or removing a private object.
func (app *HTTP) serveAttachment(w http.ResponseWriter, request *http.Request, noteID, fileID string) {
	ctx := request.Context()
	library, err := app.adoptedLibrary(ctx, noteID, fileID)
	if err != nil {
		reportAttachment(w, err)
		return
	}
	if request.Method == http.MethodDelete {
		if err := app.media.Delete(ctx, library, fileID); err != nil {
			reportAttachment(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}
	file, reader, err := app.media.Open(ctx, library, fileID)
	if err != nil {
		reportAttachment(w, err)
		return
	}
	defer reader.Close()
	w.Header().Set("Content-Type", attachmentMIME)
	w.Header().Set("Content-Length", strconv.FormatInt(file.Size, 10))
	w.Header().Set("Content-Disposition", `attachment; filename="`+file.Name+`"`)
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	_, _ = io.Copy(w, reader)
}

// attachmentPreview delivers a private raster only after both the note and attachment checks.
func (app *HTTP) attachmentPreview(w http.ResponseWriter, request *http.Request, user auth.User) {
	ctx := request.Context()
	note, err := app.notes.Find(ctx, user.ID, request.PathValue("id"))
	if err != nil {
		report(w, err)
		return
	}
	if app.media == nil {
		writeError(w, http.StatusServiceUnavailable, "Attachment storage is unavailable.")
		return
	}
	id := request.PathValue("fileId")
	if !db.ValidID(id) {
		writeError(w, http.StatusBadRequest, "Check the supplied fields and their length limits.")
		return
	}
	library, err := app.adoptedLibrary(ctx, note.ID, id)
	if err != nil {
		reportAttachment(w, err)
		return
	}
	width, err := media.ImageVariantWidth(request.URL.RawQuery)
	if err != nil {
		writeError(w, http.StatusBadRequest, "Image width must be an integer between 1 and 4096.")
		return
	}
	file, err := app.media.File(ctx, library, id)
	if err != nil {
		reportAttachment(w, err)
		return
	}
	if !media.ReconstructibleImageType(file.MIMEType) {
		writeError(w, http.StatusUnprocessableEntity, "Attachment cannot be previewed as an image.")
		return
	}
	variant, err := app.media.RenderImage(ctx, library, id, width)
	switch {
	case errors.Is(err, media.ErrImageBusy):
		writeError(w, http.StatusServiceUnavailable, "Image preview is temporarily unavailable.")
		return
	case errors.Is(err, sql.ErrNoRows), errors.Is(err, fs.ErrNotExist):
		reportAttachment(w, err)
		return
	case err != nil:
		writeError(w, http.StatusBadGateway, "Attachment image preview could not be generated.")
		return
	}
	defer variant.Reader.Close()
	w.Header().Set("Content-Type", variant.MIMEType)
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	_, _ = io.Copy(w, variant.Reader)
}

// adoptedLibrary requires both the note association and the application's library scope.
func (app *HTTP) adoptedLibrary(ctx context.Context, noteID, fileID string) (media.Library, error) {
	if _, err := noteAttachmentModel.Query(app.pool).Where("note", noteID).Where("fileId", fileID).Select("fileId").First(ctx); err != nil {
		return media.Library{}, err
	}
	return app.media.FindLibrary(ctx, attachmentScope, noteID, attachmentKey)
}

// reportAttachment omits object identifiers and distinguishes missing files from an internal error.
func reportAttachment(w http.ResponseWriter, err error) {
	if errors.Is(err, sql.ErrNoRows) || errors.Is(err, fs.ErrNotExist) {
		writeError(w, http.StatusNotFound, "Attachment not found.")
		return
	}
	report(w, err)
}

// mysqlCode identifies a definite database constraint failure without matching error text.
func mysqlCode(err error, code uint16) bool {
	var failure *mysql.MySQLError
	return errors.As(err, &failure) && failure.Number == code
}
