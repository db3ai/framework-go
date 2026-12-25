// Package media owns scoped file identities and metadata over streaming disks.
package media

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/storage"
)

const fileFields = "id,name,mime_type,size,visibility"

// Disk is the storage contract accepted by single-disk media applications.
type Disk = storage.Disk

// Library identifies an application-authorized owner scope. Resolving a library
// does not authorize an HTTP caller.
type Library struct {
	id string
}

// File is the public metadata of an immutable managed object.
type File struct {
	ID         string             `json:"id"`
	Name       string             `json:"name"`
	MIMEType   string             `json:"mimeType"`
	Size       int64              `json:"size"`
	Visibility storage.Visibility `json:"-"`
}

// StoreOptions binds a new file to a configured disk and immutable write visibility.
// An empty disk or visibility selects the manager's default disk or private access.
type StoreOptions struct {
	Disk       string
	Visibility storage.Visibility
}

// storedFile includes the backend identity and lifecycle state used by the manager.
type storedFile struct {
	File
	disk   string
	status string
}

// Manager binds durable file identities to named storage disks.
type Manager struct {
	pool           *sql.DB
	disks          *storage.Disks
	images         *variantCache
	imageAdmission *imageAdmission
	reconstructor  ImageReconstructor
}

// New wires media to the host's existing SQL pool and private storage disk.
func New(pool *sql.DB, disk Disk) (*Manager, error) {
	disks, err := storage.NewDisks("local", map[string]Disk{"local": disk})
	if err != nil {
		return nil, err
	}
	return NewWithDisks(pool, disks)
}

// NewWithDisks connects the media manager to an application-owned named registry.
func NewWithDisks(pool *sql.DB, disks *storage.Disks) (*Manager, error) {
	if pool == nil || disks == nil {
		return nil, errors.New("media requires a database and private storage")
	}
	if _, err := disks.Disk(disks.DefaultName()); err != nil {
		return nil, err
	}
	return &Manager{pool: pool, disks: disks}, nil
}

// FindLibrary resolves an existing authorized scope and does not create a row.
func (manager *Manager) FindLibrary(ctx context.Context, scope, owner, key string) (Library, error) {
	var library Library
	err := manager.pool.QueryRowContext(ctx, `SELECT id FROM db3_go_media_libraries
		WHERE scope_type=? AND scope_id=? AND library_key=?`, scope, owner, key).Scan(&library.id)
	return library, err
}

// LibraryFor finds or creates a library for the supplied scope, including concurrent writers.
func (manager *Manager) LibraryFor(ctx context.Context, scope, owner, key string) (Library, error) {
	if !validText(scope, 191) || !validText(owner, 191) || !validText(key, 64) {
		return Library{}, errors.New("invalid media library")
	}
	id, err := db.NewID()
	if err != nil {
		return Library{}, err
	}
	if _, err = manager.pool.ExecContext(ctx, `INSERT INTO db3_go_media_libraries (id,scope_type,scope_id,library_key)
		VALUES (?,?,?,?) ON DUPLICATE KEY UPDATE id=id`, id, scope, owner, key); err != nil {
		return Library{}, err
	}
	return manager.FindLibrary(ctx, scope, owner, key)
}

// Store writes a new file to the application's configured default disk.
func (manager *Manager) Store(ctx context.Context, library Library, name, mimeType string, input io.Reader) (File, error) {
	return manager.StoreWithOptions(ctx, library, name, mimeType, input, StoreOptions{})
}

// StoreOnDisk reserves the file's identity and chosen disk before writing bytes.
// Only committed files become readable.
func (manager *Manager) StoreOnDisk(ctx context.Context, library Library, name, mimeType string, input io.Reader, diskName string) (File, error) {
	if diskName == "" {
		return File{}, storage.ErrUnknownDisk
	}
	return manager.StoreWithOptions(ctx, library, name, mimeType, input, StoreOptions{Disk: diskName})
}

// StoreWithOptions writes a file and records the disk and visibility before making it ready.
func (manager *Manager) StoreWithOptions(ctx context.Context, library Library, name, mimeType string, input io.Reader, options StoreOptions) (File, error) {
	file, err := manager.writePending(ctx, library, name, mimeType, input, options)
	if err != nil {
		return File{}, err
	}

	// Keep bytes and their ledger if the readiness acknowledgement is uncertain.
	result, err := manager.pool.ExecContext(ctx, `UPDATE db3_go_media_files SET size=?,status='ready'
		WHERE id=? AND library_id=? AND status='pending'`, file.Size, file.ID, library.id)
	if err != nil {
		return File{}, err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return File{}, err
	}
	if count != 1 {
		return File{}, sql.ErrNoRows
	}
	return file, nil
}

// writePending persists the object identity and writes bytes before a caller publishes metadata.
func (manager *Manager) writePending(ctx context.Context, library Library, name, mimeType string, input io.Reader, options StoreOptions) (File, error) {
	if !validMediaName(name) ||
		!validText(mimeType, 191) || input == nil || !options.Visibility.Valid() {
		return File{}, errors.New("invalid managed file")
	}
	diskName := options.Disk
	if diskName == "" {
		diskName = manager.disks.DefaultName()
	}
	disk, err := manager.disks.Disk(diskName)
	if err != nil {
		return File{}, err
	}
	writer, supportsOptions := disk.(storage.OptionWriter)
	visibility := options.Visibility
	if visibility == "" {
		visibility = storage.VisibilityPrivate
	}
	if !supportsOptions && visibility == storage.VisibilityPublic {
		return File{}, storage.ErrUnavailableCapability
	}
	id, err := db.NewID()
	if err != nil {
		return File{}, err
	}
	if _, err = manager.pool.ExecContext(ctx, `INSERT INTO db3_go_media_files (id,library_id,name,mime_type,disk_name,visibility,status)
		VALUES (?,?,?,?,?,?,'pending')`, id, library.id, name, mimeType, diskName, visibility); err != nil {
		return File{}, err
	}
	key := objectKey(library, id)
	var size int64
	if supportsOptions {
		size, err = writer.WriteWithOptions(ctx, key, input, storage.PutOptions{MIMEType: mimeType, Visibility: options.Visibility})
	} else {
		size, err = disk.Write(ctx, key, input)
	}
	if err != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return File{}, errors.Join(err, manager.DiscardPending(cleanup, library, id))
	}

	return File{ID: id, Name: name, MIMEType: mimeType, Size: size, Visibility: visibility}, nil
}

// Open returns ready metadata and a stream inside the authorized library.
func (manager *Manager) Open(ctx context.Context, library Library, id string) (File, io.ReadCloser, error) {
	file, err := manager.find(ctx, library, id)
	if err != nil {
		return File{}, nil, err
	}
	if file.status != "ready" {
		return File{}, nil, sql.ErrNoRows
	}
	disk, err := manager.disks.Disk(file.disk)
	if err != nil {
		return File{}, nil, err
	}
	reader, err := disk.Read(ctx, objectKey(library, file.ID))
	return file.File, reader, err
}

// File reads ready metadata inside an authorized library without opening storage.
func (manager *Manager) File(ctx context.Context, library Library, id string) (File, error) {
	file, err := manager.find(ctx, library, id)
	if err != nil {
		return File{}, err
	}
	if file.status != "ready" {
		return File{}, sql.ErrNoRows
	}
	return file.File, nil
}

// List returns a bounded page of ready files ordered from newest identity to oldest.
func (manager *Manager) List(ctx context.Context, library Library) ([]File, error) {
	return manager.list(ctx, library, "ready")
}

// Delete retires an owned identity before removing bytes and its metadata.
// Retrying a failed deletion resumes the retired operation.
func (manager *Manager) Delete(ctx context.Context, library Library, id string) error {
	file, err := manager.find(ctx, library, id)
	if err != nil {
		return err
	}
	if file.status != "ready" && file.status != "deleting" {
		return sql.ErrNoRows
	}
	disk, err := manager.disks.Disk(file.disk)
	if err != nil {
		return err
	}
	cache, err := manager.variantRemover(file)
	if err != nil {
		return err
	}
	if _, err := manager.pool.ExecContext(ctx, `UPDATE db3_go_media_files SET status='deleting'
		WHERE id=? AND library_id=? AND status='ready'`, id, library.id); err != nil {
		return err
	}
	if file.MIMEType == WordDocument {
		if err := manager.retirePictures(ctx, library, id); err != nil {
			return err
		}
	}
	if cache != nil {
		if err := cache.RemoveDirectory(ctx, manager.images.folder(id)); err != nil {
			return err
		}
	}
	return manager.remove(ctx, disk, library, file.ID, "deleting")
}

// PendingUploads lists unfinished files for trusted maintenance and inspection.
func (manager *Manager) PendingUploads(ctx context.Context, library Library) ([]File, error) {
	return manager.list(ctx, library, "pending")
}

// DiscardPending removes a verified pending file. Maintenance must quiesce
// uploads for the library before using this method on an inspected identity.
func (manager *Manager) DiscardPending(ctx context.Context, library Library, id string) error {
	file, err := manager.find(ctx, library, id)
	if err != nil {
		return err
	}
	if file.status != "pending" {
		return sql.ErrNoRows
	}
	disk, err := manager.disks.Disk(file.disk)
	if err != nil {
		return err
	}
	return manager.remove(ctx, disk, library, file.ID, "pending")
}

// remove keeps the durable ledger for retry when removing the bytes fails.
func (manager *Manager) remove(ctx context.Context, disk Disk, library Library, id, status string) error {
	if err := disk.Remove(ctx, objectKey(library, id)); err != nil {
		return err
	}
	_, err := manager.pool.ExecContext(ctx, "DELETE FROM db3_go_media_files WHERE id=? AND library_id=? AND status=?", id, library.id, status)
	return err
}

// find loads private metadata through the owning library. Callers check the lifecycle before use.
func (manager *Manager) find(ctx context.Context, library Library, id string) (storedFile, error) {
	var file storedFile
	err := manager.pool.QueryRowContext(ctx, "SELECT "+fileFields+",disk_name,status"+
		" FROM db3_go_media_files WHERE library_id=? AND id=?", library.id, id).
		Scan(&file.ID, &file.Name, &file.MIMEType, &file.Size, &file.Visibility, &file.disk, &file.status)
	return file, err
}

// list returns one bounded lifecycle view without disclosing object keys.
func (manager *Manager) list(ctx context.Context, library Library, status string) ([]File, error) {
	rows, err := manager.pool.QueryContext(ctx, "SELECT "+fileFields+
		" FROM db3_go_media_files WHERE library_id=? AND status=? ORDER BY id DESC LIMIT 100", library.id, status)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	files := []File{}
	for rows.Next() {
		var file File
		if err := rows.Scan(&file.ID, &file.Name, &file.MIMEType, &file.Size, &file.Visibility); err != nil {
			return nil, err
		}
		files = append(files, file)
	}
	return files, rows.Err()
}

// validText checks bounded, printable metadata before persisting it.
func validText(value string, limit int) bool {
	return value != "" && len(value) <= limit && utf8.ValidString(value) &&
		value == strings.TrimSpace(value) && strings.IndexFunc(value, unicode.IsControl) == -1
}

// validMediaName checks a single display-name segment against the database's character limit.
func validMediaName(name string) bool {
	return validText(name, 255*utf8.UTFMax) && utf8.RuneCountInString(name) <= 255 &&
		name != "." && name != ".." && !strings.ContainsAny(name, "/\\")
}

// objectKey derives the provider location solely from persistence-issued identifiers.
func objectKey(library Library, id string) string { return "media/" + library.id + "/" + id }
