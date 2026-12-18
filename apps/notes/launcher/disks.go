package launcher

import (
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"

	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/media"
	"github.com/db3ai/framework-go/storage"
)

// S3Factory opens a named bucket declaration in an executable that links the optional adapter.
type S3Factory func(json.RawMessage) (storage.Disk, error)

// attachmentDisks wires available Notes providers without opening declared disks.
func attachmentDisks(openS3 S3Factory, limit int64) (*storage.Disks, func() error, error) {
	root := os.Getenv("DB3_NOTES_FILES")
	if root == "" {
		root = "var/notes-files"
	}
	host, err := storage.ProvidedDisks(os.Getenv("DB3_STORAGE_DISKS"))
	if err != nil {
		return nil, nil, err
	}
	disks, err := storage.ConfigureDisks(defaultAttachmentDisk(),
		map[string]json.RawMessage{"local": json.RawMessage(`{"driver":"local"}`)}, host)
	if err != nil {
		return nil, nil, err
	}
	var mu sync.Mutex
	var owned []*storage.Local
	_, hostLocal := host["local"]
	// Close only the local directory handles opened by this instance.
	cleanup := func() error {
		mu.Lock()
		defer mu.Unlock()
		var err error
		for _, disk := range owned {
			err = errors.Join(err, disk.Close())
		}
		owned = nil
		return err
	}
	// Select the driver-specific root and track each successful capability for shutdown.
	localDriver := func(rootField string) storage.DiskFactory {
		return func(name string, raw json.RawMessage) (storage.Disk, error) {
			directory := root
			url := ""
			if name != "local" || hostLocal {
				var config map[string]json.RawMessage
				if err := json.Unmarshal(raw, &config); err != nil ||
					json.Unmarshal(config[rootField], &directory) != nil || directory == "" {
					return nil, errors.New("could not prepare private Notes storage")
				}
				if encoded := config["url"]; encoded != nil && json.Unmarshal(encoded, &url) != nil {
					return nil, errors.New("invalid Notes disk URL")
				}
			}
			disk, err := openLocalDisk(directory, max(limit, ai.AgentFileUTF8Bytes, media.MaxImageVariantBytes), url)
			if err != nil {
				return nil, err
			}
			mu.Lock()
			owned = append(owned, disk)
			mu.Unlock()
			return disk, nil
		}
	}
	for name, factory := range map[string]storage.DiskFactory{
		"local": localDriver("root"), "notes-archive": localDriver("archiveRoot"),
	} {
		if err := disks.RegisterDriver(name, factory); err != nil {
			return nil, nil, err
		}
	}
	if openS3 != nil {
		// Bind the opt-in adapter without pulling S3 into the standard executable.
		if err := disks.RegisterDriver("s3", func(_ string, raw json.RawMessage) (storage.Disk, error) {
			return openS3(raw)
		}); err != nil {
			return nil, nil, err
		}
	}
	return disks, cleanup, nil
}

// defaultAttachmentDisk selects the default for new Notes files and console discovery.
func defaultAttachmentDisk() string {
	if selected := strings.TrimSpace(os.Getenv("DB3_NOTES_DISK")); selected != "" {
		return selected
	}
	return "local"
}

// notesDiskInventory reports known names without opening their filesystem roots or buckets.
func notesDiskInventory(disks *storage.Disks) []storage.DiskDescription {
	configured := map[string]string{"local": "local"}
	return storage.DescribeDisks(disks.DefaultName(), configured, disks.DiskNames()...)
}

// openLocalDisk prepares and opens an explicitly configured local attachment directory.
func openLocalDisk(root string, limit int64, url string) (*storage.Local, error) {
	if root == "" || os.MkdirAll(root, 0700) != nil {
		return nil, errors.New("could not prepare private Notes storage")
	}
	disk, err := storage.OpenLocalWithURL(root, limit, url)
	if err != nil {
		return nil, errors.New("could not open private Notes storage")
	}
	return disk, nil
}
