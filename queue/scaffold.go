package queue

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/db3ai/framework-go/internal/ulid"
)

// CreateJobOptions identifies the application root and PascalCase job name.
type CreateJobOptions struct {
	AppDirectory string
	Name         string
}

// CreatedJob contains the published path and the same source available to editors.
type CreatedJob struct {
	Path   string
	Source string
}

// JobTemplate previews a versioned job with validated data and an unfinished handler.
func JobTemplate(name string) (string, error) {
	if len(name) <= len("Job") || name[0] < 'A' || name[0] > 'Z' || !strings.HasSuffix(name, "Job") ||
		strings.ContainsFunc(name, func(c rune) bool {
			return !(c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9')
		}) {
		return "", errors.New("use a PascalCase name ending in Job, such as GenerateReportJob")
	}
	return strings.ReplaceAll(jobSource, "__JOB_NAME__", name), nil
}

// CreateJob publishes completed source under jobs and refuses an existing destination.
func CreateJob(options CreateJobOptions) (CreatedJob, error) {
	source, err := JobTemplate(options.Name)
	if err != nil {
		return CreatedJob{}, err
	}
	directory, err := filepath.Abs(options.AppDirectory)
	if err != nil {
		return CreatedJob{}, err
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return CreatedJob{}, err
	}
	defer root.Close()
	if err := root.MkdirAll("jobs", 0755); err != nil {
		return CreatedJob{}, err
	}
	id, err := ulid.New()
	if err != nil {
		return CreatedJob{}, err
	}
	path := filepath.Join("jobs", jobFilename(options.Name)+".go")
	temporary := filepath.Join("jobs", ".job-"+id)
	file, err := root.OpenFile(temporary, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
	if err != nil {
		return CreatedJob{}, err
	}
	defer root.Remove(temporary)
	_, writeErr := io.WriteString(file, source)
	if err := errors.Join(writeErr, file.Close()); err != nil {
		return CreatedJob{}, err
	}
	if err := root.Link(temporary, path); err != nil {
		return CreatedJob{}, err
	}
	return CreatedJob{Path: filepath.Join(directory, path), Source: source}, nil
}

// MakeJobCommand previews help or creates source before any application startup.
func MakeJobCommand(directory string, args []string, stdout io.Writer) error {
	if len(args) == 1 && (args[0] == "--help" || args[0] == "-h") {
		_, err := fmt.Fprintln(stdout, "queue:make-job NAME  Create a job under jobs.")
		return err
	}
	if len(args) == 2 && args[0] == "--" {
		args = args[1:]
	}
	if len(args) != 1 {
		return errors.New("use queue:make-job NAME")
	}
	created, err := CreateJob(CreateJobOptions{AppDirectory: directory, Name: args[0]})
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(stdout, "Created %s\nImplement the handler, then register the job in your application.\n", created.Path)
	return err
}

// jobFilename converts a validated PascalCase name to a lower-case Go filename.
func jobFilename(name string) string {
	var result strings.Builder
	for index := range len(name) {
		c := name[index]
		if c >= 'A' && c <= 'Z' {
			if index > 0 {
				previous := name[index-1]
				nextIsLower := index+1 < len(name) && name[index+1] >= 'a' && name[index+1] <= 'z'
				if previous < 'A' || previous > 'Z' || nextIsLower {
					result.WriteByte('_')
				}
			}
			c += 'a' - 'A'
		}
		result.WriteByte(c)
	}
	return result.String()
}

const jobSource = `package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"unicode"

	"github.com/db3ai/framework-go/queue"
)

// __JOB_NAME__Data is persisted with each delivery.
type __JOB_NAME__Data struct {
	Message string ` + "`json:\"message\"`" + `
}

// Parse__JOB_NAME__Data validates a payload before dispatch or restored execution.
func Parse__JOB_NAME__Data(raw json.RawMessage) (__JOB_NAME__Data, error) {
	var fields map[string]json.RawMessage
	var data __JOB_NAME__Data
	if json.Unmarshal(raw, &fields) != nil || json.Unmarshal(fields["message"], &data.Message) != nil ||
		strings.TrimFunc(data.Message, func(character rune) bool {
			return character == '\ufeff' || unicode.IsSpace(character) && character != '\u0085'
		}) == "" {
		return __JOB_NAME__Data{}, errors.New("__JOB_NAME__ requires a message.")
	}
	return data, nil
}

// __JOB_NAME__ returns the payload version and handler to register in the app.
func __JOB_NAME__() (queue.JobType, queue.Handler) {
	return queue.JobType{Name: "__JOB_NAME__", Version: 1}, handle__JOB_NAME__
}

// handle__JOB_NAME__ processes one delivery; keep external effects safe to retry.
func handle__JOB_NAME__(_ context.Context, job queue.Job) error {
	if _, err := Parse__JOB_NAME__Data(job.Payload); err != nil {
		return err
	}
	return errors.New("Implement __JOB_NAME__ handler before dispatching this job.")
}
`
