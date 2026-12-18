package media

import (
	"bytes"
	"fmt"
	"strings"
)

// UploadKind identifies a file kind a route accepts for canonical storage.
type UploadKind string

const (
	UploadPNG      UploadKind = "png"
	UploadJPEG     UploadKind = "jpeg"
	UploadWebP     UploadKind = "webp"
	UploadGIF      UploadKind = "gif"
	UploadPDF      UploadKind = "pdf"
	UploadDOCX     UploadKind = "docx"
	UploadDOC      UploadKind = "doc"
	UploadXLSX     UploadKind = "xlsx"
	UploadXLS      UploadKind = "xls"
	UploadCSV      UploadKind = "csv"
	UploadTSV      UploadKind = "tsv"
	UploadMarkdown UploadKind = "markdown"
	UploadText     UploadKind = "text"
	UploadMP4      UploadKind = "mp4"
	UploadMOV      UploadKind = "mov"
	UploadWebM     UploadKind = "webm"
)

type uploadType struct {
	extensions []string
	mimeType   string
	label      string
	signature  string
	image      bool
	text       bool
}

var uploadTypes = map[UploadKind]uploadType{
	UploadPNG:      {[]string{".png"}, "image/png", "PNG", "\x89PNG\r\n\x1a\n", true, false},
	UploadJPEG:     {[]string{".jpg", ".jpeg"}, "image/jpeg", "JPEG", "\xff\xd8\xff", true, false},
	UploadWebP:     {[]string{".webp"}, "image/webp", "WebP", "RIFF", true, false},
	UploadGIF:      {[]string{".gif"}, "image/gif", "GIF", "GIF89a", true, false},
	UploadPDF:      {[]string{".pdf"}, "application/pdf", "PDF", "%PDF-", false, false},
	UploadDOCX:     {[]string{".docx"}, "application/vnd.openxmlformats-officedocument.wordprocessingml.document", "Word", "PK\x03\x04", false, false},
	UploadDOC:      {[]string{".doc"}, "application/msword", "Word 97", "\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1", false, false},
	UploadXLSX:     {[]string{".xlsx"}, "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", "Excel", "PK\x03\x04", false, false},
	UploadXLS:      {[]string{".xls"}, "application/vnd.ms-excel", "Excel 97", "\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1", false, false},
	UploadCSV:      {[]string{".csv"}, "text/csv", "CSV", "", false, true},
	UploadTSV:      {[]string{".tsv"}, "text/tab-separated-values", "TSV", "", false, true},
	UploadMarkdown: {[]string{".md", ".markdown"}, "text/markdown", "Markdown", "", false, true},
	UploadText:     {[]string{".txt"}, "text/plain", "text", "", false, true},
	UploadMP4:      {[]string{".mp4", ".m4v"}, "video/mp4", "MP4", "", false, false},
	UploadMOV:      {[]string{".mov", ".qt"}, "video/quicktime", "QuickTime", "", false, false},
	UploadWebM:     {[]string{".webm"}, "video/webm", "WebM", "\x1a\x45\xdf\xa3", false, false},
}

// ImageUploadKinds returns the canonical managed image kinds in file chooser order.
func ImageUploadKinds() []UploadKind {
	return []UploadKind{UploadPNG, UploadJPEG, UploadWebP, UploadGIF}
}

// DocumentUploadKinds returns the canonical managed document and spreadsheet kinds in file chooser order.
func DocumentUploadKinds() []UploadKind {
	return []UploadKind{UploadPDF, UploadDOCX, UploadDOC, UploadXLSX, UploadXLS, UploadCSV, UploadTSV, UploadMarkdown, UploadText}
}

// VideoUploadKinds returns the opt-in managed video kinds in file chooser order.
func VideoUploadKinds() []UploadKind { return []UploadKind{UploadMP4, UploadMOV, UploadWebM} }

// UploadAccept derives the documented extension list from the executable upload policy.
func UploadAccept(kinds []UploadKind) (string, error) {
	var extensions []string
	for _, kind := range kinds {
		mediaType, exists := uploadTypes[kind]
		if !exists {
			return "", fmt.Errorf("unknown upload kind %q", kind)
		}
		extensions = append(extensions, mediaType.extensions...)
	}
	if len(extensions) == 0 {
		return "", fmt.Errorf("select at least one upload kind")
	}
	return strings.Join(extensions, ","), nil
}

// selectUploadType uses the allowed extension as the only source of the stored MIME type.
func selectUploadType(name string, kinds []UploadKind) (uploadType, error) {
	kind, err := UploadKindForName(name, kinds)
	return uploadTypes[kind], err
}

// UploadKindForName resolves a filename against the allowed extension catalogue.
func UploadKindForName(name string, kinds []UploadKind) (UploadKind, error) {
	extension := ""
	if offset := strings.LastIndexByte(name, '.'); offset >= 0 {
		extension = strings.ToLower(name[offset:])
	}
	labels := make([]string, 0, len(kinds))
	seen := make(map[string]bool, len(kinds))
	for _, kind := range kinds {
		mediaType, exists := uploadTypes[kind]
		if !exists {
			return "", fmt.Errorf("unknown upload kind %q", kind)
		}
		for _, allowed := range mediaType.extensions {
			if extension == allowed {
				return kind, nil
			}
		}
		if !seen[mediaType.label] {
			labels = append(labels, mediaType.label)
			seen[mediaType.label] = true
		}
	}
	return "", &UploadRefusal{Message: "Attach a " + strings.Join(labels, ", ") + " file."}
}

// matches verifies the first bytes before any file metadata or storage is committed.
func (mediaType uploadType) matches(prefix []byte) bool {
	switch {
	case mediaType.text:
		return len(prefix) > 0 && bytes.IndexByte(prefix, 0) == -1
	case mediaType.mimeType == "image/webp":
		return len(prefix) >= 12 && string(prefix[:4]) == "RIFF" && string(prefix[8:12]) == "WEBP"
	case mediaType.mimeType == "image/gif":
		return bytes.HasPrefix(prefix, []byte("GIF87a")) || bytes.HasPrefix(prefix, []byte(mediaType.signature))
	case mediaType.mimeType == "video/mp4" || mediaType.mimeType == "video/quicktime":
		if len(prefix) < 8 {
			return false
		}
		switch string(prefix[4:8]) {
		case "ftyp", "moov", "mdat", "wide", "free", "skip", "pnot":
			return true
		default:
			return false
		}
	default:
		return bytes.HasPrefix(prefix, []byte(mediaType.signature))
	}
}
