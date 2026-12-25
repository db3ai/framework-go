package ai

import (
	"bytes"
	"context"
	"io"
	"strings"
	"unicode"

	"github.com/db3ai/framework-go/db"
)

const maxDocumentBytes = 32 << 20
const maxDocumentInputBytes = 48 << 20

// ModelDocument names an authorized immutable object. Resolve opens it only
// when the selected provider account does not already have a saved upload.
type ModelDocument struct {
	FileID, Name, MediaType string
	Size                    int64
	Resolve                 func(context.Context, string, func(io.Reader) (string, error)) (string, error)
	// Pictures can emit authorized rasters in body order. Stop decoding when the receiver returns false.
	Pictures        func(context.Context, func(DocumentPicture) bool) error `json:"-"`
	pictures        []DocumentPicture
	precedingImages *int
}

// DocumentPicture is ephemeral input. Its surrounding text is untrusted user content.
type DocumentPicture struct {
	Image              ModelImage
	Before, Alt, After string
}

// UserAttachment contains one transient model input from a managed file.
type UserAttachment struct {
	Image    *ModelImage
	Document *ModelDocument
}

// ResolveUserFile authorizes and resolves a managed file within the current user and scope.
type ResolveUserFile func(context.Context, string) (UserAttachment, error)

// IsModelDocumentType checks the file formats accepted by the Responses adapter.
func IsModelDocumentType(mediaType string) bool {
	return documentSignature(mediaType) != ""
}

// documentSignature selects the short admission check for a declared document type.
func documentSignature(mediaType string) string {
	switch mediaType {
	case "application/pdf":
		return "%PDF-"
	case "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
		"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet":
		return "PK\x03\x04"
	case "application/msword", "application/vnd.ms-excel":
		return "\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"
	case "text/plain", "text/markdown", "text/csv", "text/tab-separated-values":
		return "text"
	default:
		return ""
	}
}

// MatchesDocumentSignature checks the leading upload bytes before storing the declared MIME type.
func MatchesDocumentSignature(mediaType string, prefix []byte) bool {
	signature := documentSignature(mediaType)
	if signature == "text" {
		return len(prefix) != 0 && bytes.IndexByte(prefix, 0) < 0
	}
	return signature != "" && bytes.HasPrefix(prefix, []byte(signature))
}

// valid verifies the transient manifest before any private bytes can reach a provider.
func (document ModelDocument) valid() bool {
	return db.ValidID(document.FileID) && document.Size > 0 && document.Size <= maxDocumentBytes &&
		IsModelDocumentType(document.MediaType) && document.Resolve != nil &&
		strings.TrimSpace(document.Name) != "" && len(document.Name) <= 255 &&
		strings.IndexFunc(document.Name, unicode.IsControl) < 0
}

// validProviderFileID bounds opaque provider identifiers without interpreting them as paths or URLs.
func validProviderFileID(id string) bool {
	return len(id) > 0 && len(id) <= 255 && strings.IndexFunc(id, func(value rune) bool {
		return !(value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z' ||
			value >= '0' && value <= '9' || value == '-' || value == '_')
	}) < 0
}
