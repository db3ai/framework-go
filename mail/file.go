package mail

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/db3ai/framework-go/internal/ulid"
	"github.com/db3ai/framework-go/storage"
)

// FileTransport writes private mail previews through the bounded local disk adapter.
type FileTransport struct {
	disk *storage.Local
	root string
}

// OpenFileTransport opens a private development outbox and owns its directory handle.
func OpenFileTransport(directory string) (*FileTransport, error) {
	if directory == "" {
		return nil, ErrInvalid
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		return nil, err
	}
	info, err := os.Lstat(directory)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, fmt.Errorf("mail previews require a private outbox: %w", ErrInvalid)
	}
	disk, err := storage.OpenLocal(directory, 1<<20)
	if err != nil {
		return nil, err
	}
	return &FileTransport{disk, directory}, nil
}

// Close releases the directory capability after the application finishes delivery.
func (transport *FileTransport) Close() error { return transport.disk.Close() }

// Send commits a complete JSON preview before reporting local acceptance.
func (transport *FileTransport) Send(ctx context.Context, message Message) (Delivery, error) {
	accepted, err := recipientEmails(message.To)
	if err != nil {
		return Delivery{}, err
	}
	id, err := ulid.New()
	if err != nil {
		return Delivery{}, err
	}
	preview := struct {
		ID        string `json:"id"`
		CreatedAt string `json:"createdAt"`
		Message
	}{ID: id, CreatedAt: time.Now().UTC().Format("2006-01-02T15:04:05.000Z"), Message: message}
	preview.IdempotencyKey = ""
	data, err := json.Marshal(preview)
	if err != nil {
		return Delivery{}, err
	}
	file := id + ".json"
	if _, err := transport.disk.Write(ctx, file, bytes.NewReader(data)); err != nil {
		return Delivery{}, err
	}
	return Delivery{
		ID: id, Transport: "file", Accepted: accepted, Rejected: []string{}, Path: filepath.Join(transport.root, file),
	}, nil
}
