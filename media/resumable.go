package media

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"strings"
	"time"
)

const maxOpenUploads = 16

var (
	// ErrUploadMissing covers missing, expired and out-of-scope upload identifiers.
	ErrUploadMissing = errors.New("this upload has expired or was cancelled")
	// ErrUploadConflict means the offset changed or another request owns the upload.
	ErrUploadConflict = errors.New("the upload offset changed or another part is in progress")
)

// ResumableUploads owns the private staging directory shared by an app's web processes.
// Completed uploads retain their response until expiry so a lost reply can be replayed.
type ResumableUploads struct {
	root     *os.Root
	lifetime time.Duration
}

// UploadProgress describes the durable byte offset and any committed response.
type UploadProgress struct {
	ID     string
	Name   string
	Length int64
	Offset int64
	Result json.RawMessage
}

// ResumableUpload represents a single claimed upload. Use it only during WithUpload.
type ResumableUpload struct {
	store  *ResumableUploads
	record uploadRecord
	offset int64
}

// uploadRecord retains the authenticated owner and authorized route alongside staged bytes.
type uploadRecord struct {
	ID        string          `json:"id"`
	Owner     string          `json:"owner"`
	Scope     string          `json:"scope"`
	Name      string          `json:"name"`
	Length    int64           `json:"length"`
	ExpiresAt int64           `json:"expiresAt"`
	Result    json.RawMessage `json:"result,omitempty"`
}

// OpenResumableUploads prepares a host-owned directory. A zero lifetime uses one day.
func OpenResumableUploads(directory string, lifetime time.Duration) (*ResumableUploads, error) {
	if directory == "" || lifetime < 0 {
		return nil, fs.ErrInvalid
	}
	if lifetime == 0 {
		lifetime = 24 * time.Hour
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return nil, err
	}
	return &ResumableUploads{root: root, lifetime: lifetime}, nil
}

// Close releases this process's directory handle without removing resumable work.
func (store *ResumableUploads) Close() error { return store.root.Close() }

// Begin validates the upload before it reserves storage or reads any request bytes.
func (store *ResumableUploads) Begin(owner, scope string, length int64, options UploadOptions) (UploadProgress, error) {
	name := uploadName(options.Name)
	if err := validateResumableStart(owner, scope, name, length, options.MaxBytes); err != nil {
		return UploadProgress{}, err
	}
	if _, err := selectUploadType(name, options.Kinds); err != nil {
		return UploadProgress{}, err
	}
	return store.reserve(owner, scope, name, length)
}

// BeginStream reserves a bounded app-owned upload and preserves the name passed to its writer.
func (store *ResumableUploads) BeginStream(owner, scope, name string, length, maxBytes int64) (UploadProgress, error) {
	if name == "" {
		return UploadProgress{}, fs.ErrInvalid
	}
	if err := validateResumableStart(owner, scope, name, length, maxBytes); err != nil {
		return UploadProgress{}, err
	}
	return store.reserve(owner, scope, name, length)
}

// validateResumableStart checks the owner, route and declared byte bound before allocation.
func validateResumableStart(owner, scope, name string, length, maxBytes int64) error {
	if owner == "" || scope == "" || maxBytes < 1 {
		return fs.ErrInvalid
	}
	if length < 1 || length > 1<<53-1 {
		return &UploadRefusal{Message: "Send a positive Upload-Length."}
	}
	if length > maxBytes {
		return uploadTooLarge(name, maxBytes)
	}
	return nil
}

// reserve serializes session creation with expiry cleanup across web processes.
func (store *ResumableUploads) reserve(owner, scope, name string, length int64) (UploadProgress, error) {
	lock, err := store.lock(".create.lock", true)
	if err != nil {
		return UploadProgress{}, err
	}
	defer lock.Close()
	now := time.Now()
	open, err := store.sweep(owner, now.UnixMilli())
	if err != nil {
		return UploadProgress{}, err
	}
	if open >= maxOpenUploads {
		return UploadProgress{}, &UploadRefusal{Message: "Too many uploads are unfinished. Finish or cancel some first."}
	}
	var entropy [16]byte
	if _, err := rand.Read(entropy[:]); err != nil {
		return UploadProgress{}, err
	}
	id := hex.EncodeToString(entropy[:])
	if err := store.root.Mkdir(id, 0700); err != nil {
		return UploadProgress{}, err
	}
	record := uploadRecord{ID: id, Owner: owner, Scope: scope, Name: name, Length: length, ExpiresAt: now.Add(store.lifetime).UnixMilli()}
	if err := store.initialize(record); err != nil {
		return UploadProgress{}, errors.Join(err, store.root.RemoveAll(id))
	}
	return record.progress(0), nil
}

// initialize makes the session visible only after the part and lock files exist.
func (store *ResumableUploads) initialize(record uploadRecord) error {
	for _, name := range []string{"bytes", "lock"} {
		if err := store.root.WriteFile(path.Join(record.ID, name), nil, 0600); err != nil {
			return err
		}
	}
	return store.save(record)
}

// Progress reads the current offset without taking the streaming request's exclusive lock.
func (store *ResumableUploads) Progress(id, owner, scope string) (UploadProgress, error) {
	state, err := store.read(id, owner, scope)
	if err != nil {
		return UploadProgress{}, err
	}
	return state.Progress(), nil
}

// WithUpload holds the session's exclusive claim through streaming and response publication.
func (store *ResumableUploads) WithUpload(id, owner, scope string, fn func(*ResumableUpload) error) error {
	if _, err := store.authorizedRecord(id, owner, scope); err != nil {
		return err
	}
	lock, err := store.lock(path.Join(id, "lock"), false)
	if err != nil {
		return missingUpload(err)
	}
	defer lock.Close()
	state, err := store.read(id, owner, scope)
	if err != nil {
		return err
	}
	return fn(state)
}

// Progress reports the offset seen by the current claim.
func (upload *ResumableUpload) Progress() UploadProgress {
	return upload.record.progress(upload.offset)
}

// Append retains the received prefix of an interrupted stream and checks the declared byte limit.
func (upload *ResumableUpload) Append(offset int64, input io.Reader, kinds []UploadKind) error {
	if upload.record.Result != nil || offset != upload.offset {
		return ErrUploadConflict
	}
	kind, err := selectUploadType(upload.record.Name, kinds)
	if err != nil {
		return err
	}
	return upload.appendStream(offset, input, &kind)
}

// AppendStream accepts a bounded part for a route whose writer owns content validation.
func (upload *ResumableUpload) AppendStream(offset int64, input io.Reader) error {
	return upload.appendStream(offset, input, nil)
}

// appendStream enforces the offset and size while retaining bytes received before a transport failure.
func (upload *ResumableUpload) appendStream(offset int64, input io.Reader, kind *uploadType) error {
	if upload.record.Result != nil || offset != upload.offset {
		return ErrUploadConflict
	}
	file, err := upload.store.root.OpenFile(path.Join(upload.record.ID, "bytes"), os.O_RDWR|os.O_APPEND, 0)
	if err != nil {
		return err
	}
	remaining := upload.record.Length - upload.offset
	count, err := io.CopyN(file, uploadTransport{input}, remaining+1)
	if err != nil && !errors.Is(err, io.EOF) {
		return errors.Join(err, file.Close())
	}
	before := upload.offset
	upload.offset += count
	if count > remaining {
		return errors.Join(file.Close(), upload.Cancel(), &UploadRefusal{Message: upload.record.Name + " is longer than the declared upload size."})
	}
	if kind != nil && before < uploadSignatureBytes && (upload.offset >= uploadSignatureBytes || upload.offset == upload.record.Length) {
		var prefix [uploadSignatureBytes]byte
		length, err := file.ReadAt(prefix[:], 0)
		if err != nil && !errors.Is(err, io.EOF) {
			return errors.Join(err, file.Close())
		}
		if !kind.matches(prefix[:length]) {
			return errors.Join(file.Close(), upload.Cancel(), &UploadRefusal{Message: fmt.Sprintf("%s is not a %s file.", upload.record.Name, kind.label)})
		}
	}
	return file.Close()
}

// Open reads completed bytes for the normal media upload pipeline.
func (upload *ResumableUpload) Open() (*os.File, error) {
	if upload.offset != upload.record.Length || upload.record.Result != nil {
		return nil, ErrUploadConflict
	}
	return upload.store.root.Open(path.Join(upload.record.ID, "bytes"))
}

// Finish saves the response atomically before removing the temporary bytes.
func (upload *ResumableUpload) Finish(result json.RawMessage) error {
	if !json.Valid(result) || upload.offset != upload.record.Length || upload.record.Result != nil {
		return fs.ErrInvalid
	}
	record := upload.record
	record.Result = result
	if err := upload.store.save(record); err != nil {
		return err
	}
	upload.record = record
	return ignoreMissing(upload.store.root.Remove(path.Join(record.ID, "bytes")))
}

// Cancel hides the session first, then releases its temporary bytes.
func (upload *ResumableUpload) Cancel() error {
	return upload.store.remove(upload.record.ID)
}

// authorizedRecord validates owner, route and expiry before exposing the session's state.
func (store *ResumableUploads) authorizedRecord(id, owner, scope string) (uploadRecord, error) {
	if !validUploadID(id) {
		return uploadRecord{}, ErrUploadMissing
	}
	record, err := store.load(id)
	if err != nil {
		return uploadRecord{}, err
	}
	if record.Owner != owner || record.Scope != scope || record.ExpiresAt <= time.Now().UnixMilli() {
		return uploadRecord{}, ErrUploadMissing
	}
	return record, nil
}

// read validates the scope before measuring its byte file, even during live writes.
func (store *ResumableUploads) read(id, owner, scope string) (*ResumableUpload, error) {
	record, err := store.authorizedRecord(id, owner, scope)
	if err != nil {
		return nil, err
	}
	offset := record.Length
	if record.Result == nil {
		info, err := store.root.Stat(path.Join(id, "bytes"))
		if errors.Is(err, fs.ErrNotExist) {
			// A concurrent finish may have replaced the receipt and then removed its part.
			record, err = store.load(id)
			if err == nil && record.Result == nil {
				err = ErrUploadMissing
			}
			if err != nil {
				return nil, err
			}
		} else if err != nil {
			return nil, err
		} else {
			offset = info.Size()
		}
	}
	return &ResumableUpload{store: store, record: record, offset: offset}, nil
}

// progress projects the durable part without exposing its filesystem path or owner.
func (record uploadRecord) progress(offset int64) UploadProgress {
	return UploadProgress{ID: record.ID, Name: record.Name, Length: record.Length, Offset: offset, Result: record.Result}
}

// load reads a committed session record.
func (store *ResumableUploads) load(id string) (uploadRecord, error) {
	data, err := store.root.ReadFile(path.Join(id, "state.json"))
	if err != nil {
		return uploadRecord{}, missingUpload(err)
	}
	var record uploadRecord
	if err := json.Unmarshal(data, &record); err != nil {
		return uploadRecord{}, err
	}
	return record, nil
}

// save replaces metadata without leaving a partially written receipt visible to readers.
func (store *ResumableUploads) save(record uploadRecord) error {
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	temporary := path.Join(record.ID, "state.tmp")
	if err := store.root.WriteFile(temporary, data, 0600); err != nil {
		return err
	}
	return store.root.Rename(temporary, path.Join(record.ID, "state.json"))
}

// remove discards the private session. Its random identifier is never reused.
func (store *ResumableUploads) remove(id string) error {
	return ignoreMissing(store.root.RemoveAll(id))
}

// sweep removes expired idle sessions and counts the caller's unfinished uploads.
func (store *ResumableUploads) sweep(owner string, now int64) (int, error) {
	entries, err := fs.ReadDir(store.root.FS(), ".")
	if err != nil {
		return 0, err
	}
	count := 0
	for _, entry := range entries {
		if !entry.IsDir() || !validUploadID(entry.Name()) {
			continue
		}
		record, err := store.load(entry.Name())
		if errors.Is(err, ErrUploadMissing) {
			if err := store.remove(entry.Name()); err != nil {
				return 0, err
			}
			continue
		}
		if err != nil {
			return 0, err
		}
		if record.ExpiresAt > now {
			if record.Owner == owner && record.Result == nil {
				count++
			}
			continue
		}
		lock, err := store.lock(path.Join(record.ID, "lock"), false)
		if errors.Is(err, ErrUploadConflict) || errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return 0, err
		}
		err = errors.Join(store.remove(record.ID), lock.Close())
		if err != nil {
			return 0, err
		}
	}
	return count, nil
}

// lock opens a stable lock inode and holds it until the caller closes the descriptor.
func (store *ResumableUploads) lock(name string, wait bool) (*os.File, error) {
	flags := os.O_RDWR
	if name == ".create.lock" {
		flags |= os.O_CREATE
	}
	file, err := store.root.OpenFile(name, flags, 0600)
	if err != nil {
		return nil, err
	}
	if err := claimUploadFile(file, wait); err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return file, nil
}

// validUploadID limits spool paths to the server's random lowercase hexadecimal identifiers.
func validUploadID(id string) bool {
	if len(id) != 32 || id != strings.ToLower(id) {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil
}

// missingUpload translates disappearance into the same response as unauthorized scope.
func missingUpload(err error) error {
	if errors.Is(err, fs.ErrNotExist) {
		return ErrUploadMissing
	}
	return err
}

// ignoreMissing keeps repeated spool cleanup idempotent.
func ignoreMissing(err error) error {
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}

// uploadTransport leaves a transport's received prefix available for the next request.
type uploadTransport struct{ io.Reader }

// Read treats a broken input connection as the end of the current part, leaving disk errors observable.
func (transport uploadTransport) Read(output []byte) (int, error) {
	count, err := transport.Reader.Read(output)
	if err != nil {
		err = io.EOF
	}
	return count, err
}
