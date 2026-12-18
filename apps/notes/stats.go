package notes

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/cache"
)

type noteCount struct {
	Count int64 `json:"count"`
}

// noteCountKey scopes the current count projection to an authenticated owner.
func noteCountKey(owner string) string { return "notes:v1:" + owner + ":count" }

// populatedCount identifies an active workspace from the cached projection.
func populatedCount(value json.RawMessage) bool {
	var count noteCount
	return json.Unmarshal(value, &count) == nil && count.Count > 0
}

// stats reads an inexpensive cached projection and falls back to SQL if the
// cache has no available loader. Database work is bounded independently of
// an individual waiter.
func (app *HTTP) stats(w http.ResponseWriter, request *http.Request, user auth.User) {
	loader := func(ctx context.Context) (json.RawMessage, error) {
		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		count, err := app.notes.Count(ctx, user.ID)
		if err != nil {
			return nil, err
		}
		return json.Marshal(noteCount{Count: count})
	}
	value, err := readCachedCount(request.Context(), app.counts, noteCountKey(user.ID), loader, cache.LoadOptions{
		TTLForValue: func(value json.RawMessage) time.Duration {
			if populatedCount(value) {
				return 30 * time.Second
			}
			return 5 * time.Second
		},
		RefreshThresholdForValue: func(value json.RawMessage) time.Duration {
			if populatedCount(value) {
				return 2 * time.Second
			}
			return 0
		},
	})
	if errors.Is(err, cache.ErrBusy) {
		value, err = loader(request.Context())
	}
	if err != nil {
		report(w, err)
		return
	}
	reply(w, http.StatusOK, value)
}

// readCachedCount uses the configured memory handle API when enabled and
// returns a snapshot for the HTTP response in either cache mode.
func readCachedCount(ctx context.Context, store cache.Store, key string, loader cache.Loader, options cache.LoadOptions) (json.RawMessage, error) {
	if memory, ok := store.(*cache.Memory); ok && memory.SharesValues() {
		value, err := memory.GetOrSetShared(ctx, key, func(ctx context.Context) (*cache.SharedValue, error) {
			data, err := loader(ctx)
			if err != nil {
				return nil, err
			}
			return memory.NewSharedValue(data)
		}, options)
		if err != nil {
			return nil, err
		}
		return value.Snapshot(), nil
	}
	return store.GetOrSet(ctx, key, loader, options)
}
