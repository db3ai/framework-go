package launcher

import (
	"context"
	"os"
	"path/filepath"
	"strings"

	"github.com/db3ai/framework-go/logging"
	"github.com/db3ai/framework-go/mail"
)

// notesLogging selects the operator journal example when a local log directory is configured.
func notesLogging() logging.Options {
	directory := strings.TrimSpace(os.Getenv("DB3_NOTES_LOG_DIRECTORY"))
	if directory == "" {
		return logging.Options{}
	}
	options := logging.Options{Transports: []logging.TransportOptions{
		{Kind: logging.ConsoleTransport, Level: "warn"},
		{Kind: logging.FileTransport, Level: "info", Destination: filepath.Join(directory, "application.jsonl")},
		{Kind: logging.CustomTransport, Level: "info", Create: func() (logging.Transport, error) {
			file, err := os.OpenFile(filepath.Join(directory, "incidents.jsonl"), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
			if err != nil {
				return nil, err
			}
			return incidentJournal{file}, nil
		}},
	}}
	if outbox := strings.TrimSpace(os.Getenv("DB3_NOTES_NOTIFICATION_OUTBOX")); outbox != "" {
		options.Transports = append(options.Transports, logging.TransportOptions{Kind: logging.EmailTransport, Email: &logging.EmailOptions{
			To: []string{"operator@example.test"}, Subject: "Notes incident",
			ResolveMail: func() (*mail.Service, error) {
				return mail.NewFromEnv(func(name string) string {
					if name == "MAIL_FILE_DIRECTORY" {
						return outbox
					}
					return ""
				}, "")
			},
		}})
	}
	return options
}

// incidentJournal owns the local destination implemented by the Notes app.
type incidentJournal struct{ file *os.File }

// Write appends a redacted record to the private journal.
func (journal incidentJournal) Write(line string) error {
	_, err := journal.file.WriteString(line + "\n")
	return err
}

// Flush commits accepted journal records before the host exits.
func (journal incidentJournal) Flush(context.Context) error { return journal.file.Sync() }

// Close releases the journal descriptor when the logger closes.
func (journal incidentJournal) Close(context.Context) error { return journal.file.Close() }
