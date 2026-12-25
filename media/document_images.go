package media

import (
	"archive/zip"
	"context"
	"database/sql"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/db3ai/framework-go/storage"
)

// WordDocument identifies the OOXML document format accepted by DocumentImages.
const WordDocument = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"

// DocumentImage records private media and text around its first body placement.
type DocumentImage struct {
	File   File   `json:"file"`
	Alt    string `json:"alt"`
	Before string `json:"before"`
	After  string `json:"after"`
}

// DocumentPictures preserves body order and separately identifies unsupported pictures.
type DocumentPictures struct {
	Images  []DocumentImage `json:"images"`
	Skipped []string        `json:"skipped"`
}

type wordPicture struct {
	DocumentImage
	entry *zip.File
}

// DocumentImages reads an authorized Word file. Names inside the ZIP are never used as disk paths.
func (manager *Manager) DocumentImages(ctx context.Context, library Library, id string) (DocumentPictures, error) {
	file, src, err := manager.Open(ctx, library, id)
	if err != nil {
		return DocumentPictures{}, err
	}
	defer src.Close()
	if file.MIMEType != WordDocument {
		return DocumentPictures{}, errors.New("expected a Word document")
	}
	record, err := manager.find(ctx, library, id)
	if err != nil {
		return DocumentPictures{}, err
	}
	return wordImages(ctx, src, func(i int, entry *zip.File, mime string) (File, error) {
		var existing string
		err := manager.pool.QueryRowContext(ctx, "SELECT file_id FROM db3_go_document_images WHERE document_id=? AND ordinal_number=?", id, i).Scan(&existing)
		if err == nil {
			return manager.File(ctx, library, existing)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return File{}, err
		}
		input, err := entry.Open()
		if err != nil {
			return File{}, err
		}
		defer input.Close()
		base := []rune(strings.TrimSuffix(file.Name, path.Ext(file.Name)))
		name := fmt.Sprintf("%s %d%s", string(base[:min(240, len(base))]), i, path.Ext(entry.Name))
		pending, err := manager.writePending(ctx, library, name, mime, io.LimitReader(input, (20<<20)+1), StoreOptions{Disk: record.disk, Visibility: storage.VisibilityPrivate})
		if err != nil {
			return File{}, err
		}
		winner, err := manager.publishPicture(ctx, library, id, i, pending)
		if err != nil || winner != pending.ID {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			// A lost commit acknowledgement may already have published this file.
			if discard := manager.DiscardPending(cleanup, library, pending.ID); discard != nil && !errors.Is(discard, sql.ErrNoRows) {
				return File{}, errors.Join(err, discard)
			}
			if err != nil {
				return File{}, err
			}
			return manager.File(ctx, library, winner)
		}
		return pending, nil
	})
}

// publishPicture resolves concurrent extractions without keeping a SQL lock during storage I/O.
func (manager *Manager) publishPicture(ctx context.Context, library Library, id string, ordinal int, file File) (string, error) {
	// Lock the parent through publication so concurrent readers pick one child and deletion cannot strand a ready picture.
	tx, err := manager.pool.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	var found string
	if err = tx.QueryRowContext(ctx, "SELECT id FROM db3_go_media_files WHERE id=? AND library_id=? AND status='ready' FOR UPDATE", id, library.id).Scan(&found); err != nil {
		return "", err
	}
	err = tx.QueryRowContext(ctx, "SELECT file_id FROM db3_go_document_images WHERE document_id=? AND ordinal_number=?", id, ordinal).Scan(&found)
	if err == nil {
		return found, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	result, err := tx.ExecContext(ctx, "UPDATE db3_go_media_files SET status='ready',size=? WHERE id=? AND library_id=? AND status='pending'", file.Size, file.ID, library.id)
	if err != nil {
		return "", err
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		return "", errors.Join(sql.ErrNoRows, err)
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO db3_go_document_images(document_id,ordinal_number,file_id) VALUES(?,?,?)", id, ordinal, file.ID); err != nil {
		return "", err
	}
	return file.ID, tx.Commit()
}

// retirePictures runs only after the parent stops admitting new pictures. Interrupted deletion is retryable.
func (manager *Manager) retirePictures(ctx context.Context, library Library, id string) error {
	rows, err := manager.pool.QueryContext(ctx, "SELECT file_id FROM db3_go_document_images WHERE document_id=?", id)
	if err != nil {
		return err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var child string
		if err := rows.Scan(&child); err != nil {
			return err
		}
		ids = append(ids, child)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, child := range ids {
		if err := manager.Delete(ctx, library, child); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}
	return nil
}

// wordImages spools a bounded archive privately and reads only local referenced body pictures.
func wordImages(ctx context.Context, src io.Reader, store func(int, *zip.File, string) (File, error)) (DocumentPictures, error) {
	result := DocumentPictures{Images: []DocumentImage{}, Skipped: []string{}}
	file, err := os.CreateTemp("", "db3-word-*")
	if err != nil {
		return result, err
	}
	defer os.Remove(file.Name())
	defer file.Close()
	n, err := io.Copy(file, io.LimitReader(cancelRowsReader{context: ctx, source: src}, maxWorkbookArchive+1))
	if err != nil {
		return result, err
	}
	if n > maxWorkbookArchive {
		return result, errors.New("Word archive exceeds 64 MiB")
	}
	archive, err := zip.NewReader(file, n)
	if err != nil {
		return result, err
	}
	if len(archive.File) > 4096 {
		return result, errors.New("too many Word parts")
	}
	entries := map[string]*zip.File{}
	for _, entry := range archive.File {
		if entries[entry.Name] != nil {
			return result, errors.New("duplicate Word part")
		}
		entries[entry.Name] = entry
	}
	pictures, err := wordPlacements(workbookReader{context: ctx, archive: archive}, entries)
	if err != nil {
		return result, err
	}
	kinds := map[string]string{".jpeg": "image/jpeg", ".jpg": "image/jpeg", ".webp": "image/webp", ".png": "image/png", ".gif": "image/gif"}
	for _, p := range pictures {
		name := path.Base(p.entry.Name)
		mime := kinds[strings.ToLower(path.Ext(name))]
		switch {
		case mime == "":
			result.Skipped = append(result.Skipped, name+" (a type the AI cannot read)")
		case p.entry.UncompressedSize64 > 20<<20:
			result.Skipped = append(result.Skipped, name+" (over 20 MB)")
		case len(result.Images) >= 20:
			result.Skipped = append(result.Skipped, name)
		default:
			f, err := store(len(result.Images)+1, p.entry, mime)
			if err != nil {
				return result, err
			}
			p.File = f
			result.Images = append(result.Images, p.DocumentImage)
		}
	}
	return result, nil
}

// wordPlacements indexes internal relationships, ignores external targets and retains bounded adjacent text.
func wordPlacements(book workbookReader, entries map[string]*zip.File) ([]wordPicture, error) {
	var rels struct {
		Items []workbookRelationship `xml:"Relationship"`
	}
	if err := book.metadata("word/_rels/document.xml.rels", &rels); err != nil {
		return nil, err
	}
	refs := map[string]*zip.File{}
	for _, rel := range rels.Items {
		if rel.TargetMode != "" && rel.TargetMode != "Internal" {
			continue
		}
		target := strings.TrimPrefix(rel.Target, "/word/")
		name, ok := strings.CutPrefix(target, "media/")
		if ok && name != "" && len(name) <= 240 && name != "." && name != ".." && !strings.ContainsAny(name, "/:\\") && strings.IndexFunc(name, unicode.IsControl) < 0 {
			refs[rel.ID] = entries["word/"+target]
		}
	}
	decoder, closer, err := book.openPart("word/document.xml", 32<<20)
	if err != nil {
		return nil, err
	}
	defer closer.Close()
	var pics []wordPicture
	var recent, alt string
	used := map[string]bool{}
	for {
		token, err := decoder.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		text := ""
		switch tag := token.(type) {
		case xml.Directive:
			return nil, errors.New("unsupported Word XML directive")
		case xml.EndElement:
			if tag.Name.Local == "p" {
				text = "\n"
			}
		case xml.StartElement:
			switch tag.Name.Local {
			case "t":
				if err := decoder.DecodeElement(&text, &tag); err != nil {
					return nil, err
				}
			case "tab", "br":
				text = " "
			case "docPr":
				alt = wordAttribute(tag, "descr")
				if alt == "" {
					alt = wordAttribute(tag, "title")
				}
				alt = wordPrefix(alt, 512)
			case "blip", "imagedata":
				key := "embed"
				if tag.Name.Local == "imagedata" {
					key = "id"
				}
				entry := refs[wordAttribute(tag, key)]
				description := alt
				alt = ""
				if entry == nil || used[entry.Name] {
					continue
				}
				if len(pics) >= 256 {
					return nil, errors.New("too many Word pictures")
				}
				used[entry.Name] = true
				pics = append(pics, wordPicture{DocumentImage: DocumentImage{Alt: description, Before: strings.Join(strings.Fields(recent), " ")}, entry: entry})
			}
		}
		if text == "" {
			continue
		}
		buffer := []rune(recent + text)
		recent = string(buffer[max(0, len(buffer)-320):])
		for i := len(pics) - 1; i >= 0; i-- {
			n := 320 - utf8.RuneCountInString(pics[i].After)
			if n == 0 {
				break
			}
			pics[i].After += wordPrefix(text, n)
		}
	}
	for i := range pics {
		pics[i].After = strings.Join(strings.Fields(pics[i].After), " ")
	}
	return pics, nil
}

// wordAttribute reads OOXML attributes by local name across namespace aliases.
func wordAttribute(tag xml.StartElement, name string) string {
	for _, attr := range tag.Attr {
		if attr.Name.Local == name {
			return attr.Value
		}
	}
	return ""
}

// wordPrefix clips surrounding text without splitting a UTF-8 code point.
func wordPrefix(text string, count int) string {
	for i := range text {
		if count == 0 {
			return text[:i]
		}
		count--
	}
	return text
}
