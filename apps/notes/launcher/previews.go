package launcher

import (
	"context"
	"errors"
	"os"
	"strconv"
	"strings"

	"github.com/db3ai/framework-go/apps/notes"
)

// RedisPreviewFactory opens the optional queue for independent Notes jobs.
type RedisPreviewFactory func(context.Context, string, string) (notes.PreviewQueue, error)

// openPreviewQueue resolves the independent preview queue and its worker slot count.
func openPreviewQueue(ctx context.Context, factory RedisPreviewFactory) (notes.PreviewQueue, int, error) {
	endpoint := strings.TrimSpace(os.Getenv("DB3_NOTES_QUEUE_URL"))
	prefix := strings.TrimSpace(os.Getenv("DB3_NOTES_QUEUE_PREFIX"))
	if endpoint == "" && prefix == "" {
		return nil, 0, nil
	}
	if endpoint == "" || !validCacheNamespace(prefix) {
		return nil, 0, errors.New("the Notes queue requires a URL and a prefix of 1 to 200 letters, digits, underscores or hyphens")
	}
	if factory == nil {
		return nil, 0, errors.New("this Notes executable was built without the Redis queue adapter")
	}
	workers := 2
	if configured := strings.TrimSpace(os.Getenv("DB3_NOTES_QUEUE_WORKERS")); configured != "" {
		value, err := strconv.ParseUint(configured, 10, 8)
		if err != nil || value > 64 {
			return nil, 0, errors.New("DB3_NOTES_QUEUE_WORKERS must be an integer from 0 to 64")
		}
		workers = int(value)
	}
	queue, err := factory(ctx, endpoint, prefix)
	return queue, workers, err
}
