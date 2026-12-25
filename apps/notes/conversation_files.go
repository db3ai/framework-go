package notes

import (
	"context"
	"io"
	"net/http"

	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/media"
	"github.com/db3ai/framework-go/media/raster"
)

// authorizeNoteFiles verifies current note adoption and type before admitting file IDs.
func (app *HTTP) authorizeNoteFiles(w http.ResponseWriter, ctx context.Context, note Note, files []string) bool {
	if len(files) == 0 {
		return true
	}
	if app.media == nil {
		writeError(w, http.StatusServiceUnavailable, "Attachment storage is unavailable.")
		return false
	}
	for _, id := range files {
		library, err := app.adoptedLibrary(ctx, note.ID, id)
		if err != nil {
			reportAttachment(w, err)
			return false
		}
		file, err := app.media.File(ctx, library, id)
		if err != nil {
			reportAttachment(w, err)
			return false
		}
		if !ai.IsModelImageType(file.MIMEType) && !ai.IsModelDocumentType(file.MIMEType) {
			writeError(w, http.StatusBadRequest, "Attach a supported image or document.")
			return false
		}
	}
	return true
}

// noteFileResolver binds an immutable attachment source to the current note owner.
func (app *HTTP) noteFileResolver(note Note) ai.ResolveUserFile {
	if app.media == nil {
		return nil
	}
	return func(ctx context.Context, id string) (ai.UserAttachment, error) {
		library, err := app.ownedNoteFileLibrary(ctx, note, id)
		if err != nil {
			return ai.UserAttachment{}, err
		}
		file, err := app.media.File(ctx, library, id)
		if err != nil {
			return ai.UserAttachment{}, err
		}
		if ai.IsModelDocumentType(file.MIMEType) {
			document := &ai.ModelDocument{
				FileID: id, Name: file.Name, MediaType: file.MIMEType, Size: file.Size,
				// Recheck the owner before reading private bytes or returning a cached receipt.
				Resolve: func(ctx context.Context, account string, upload func(io.Reader) (string, error)) (string, error) {
					current, err := app.ownedNoteFileLibrary(ctx, note, id)
					if err != nil {
						return "", err
					}
					return app.media.ProviderFile(ctx, current, id, account, upload)
				},
			}
			if file.MIMEType == media.WordDocument {
				// Recheck attachment ownership before reading any embedded media for this call.
				document.Pictures = func(ctx context.Context, accept func(ai.DocumentPicture) bool) error {
					current, err := app.ownedNoteFileLibrary(ctx, note, id)
					if err != nil {
						return err
					}
					pictures, err := app.media.DocumentImages(ctx, current, id)
					if err != nil {
						return err
					}
					for _, picture := range pictures.Images {
						image, err := app.renderNoteImage(ctx, current, picture.File.ID)
						if err != nil {
							return err
						}
						if !accept(ai.DocumentPicture{Image: image, Alt: picture.Alt, Before: picture.Before, After: picture.After}) {
							break
						}
					}
					return nil
				}
			}
			return ai.UserAttachment{Document: document}, nil
		}
		image, err := app.renderNoteImage(ctx, library, id)
		return ai.UserAttachment{Image: &image}, err
	}
}

// noteRowsReader rechecks the note owner and its adopted library before reading a spreadsheet page.
func (app *HTTP) noteRowsReader(note Note) ai.AttachedRowsReader {
	if app.media == nil {
		return nil
	}
	return func(ctx context.Context, id string, input media.RowsInput) (media.File, media.Rows, error) {
		library, err := app.ownedNoteFileLibrary(ctx, note, id)
		if err != nil {
			return media.File{}, media.Rows{}, err
		}
		return app.media.ReadNamedRows(ctx, library, id, input)
	}
}

// ownedNoteFileLibrary rechecks the owner and exact note adoption before model access.
func (app *HTTP) ownedNoteFileLibrary(ctx context.Context, note Note, id string) (media.Library, error) {
	if _, err := app.notes.Find(ctx, note.Owner, note.ID); err != nil {
		return media.Library{}, err
	}
	return app.adoptedLibrary(ctx, note.ID, id)
}

// renderNoteImage bounds concurrent raster decoding and releases the private reader.
func (app *HTTP) renderNoteImage(ctx context.Context, library media.Library, id string) (ai.ModelImage, error) {
	select {
	case app.imageSlots <- struct{}{}:
		defer func() { <-app.imageSlots }()
	case <-ctx.Done():
		return ai.ModelImage{}, ctx.Err()
	}
	file, reader, err := app.media.Open(ctx, library, id)
	if err != nil {
		return ai.ModelImage{}, err
	}
	defer reader.Close()
	data, mediaType, err := raster.ForModel(reader, file.MIMEType, MaxAttachmentBytes)
	return ai.ModelImage{MediaType: mediaType, Bytes: data}, err
}
