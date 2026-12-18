package notes

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"regexp"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/websocket"
)

const notesMachinePath = "/ws/notes/machine"
const machineGrantLimit = 4096

var machineIdentifier = regexp.MustCompile(`^[A-Za-z0-9_-]{1,80}$`)

type machinePolicy struct {
	OwnerID string
	Enabled bool
}

// WithMachineSocket exposes an opt-in token endpoint with a current account-scoped grant.
func (app *HTTP) WithMachineSocket(grantFile string) (*HTTP, error) {
	handler, err := app.sockets.Handler(notesMachinePath, websocket.Endpoint{
		Mode: websocket.Token,
		// Resolve the explicit bearer token against the latest operator-owned grant.
		Authenticate: func(_ context.Context, token string, _ *http.Request) (*websocket.Principal, error) {
			return authenticateMachineGrant(grantFile, token)
		},
		// Suspending a grant removes access independently of its bearer credential.
		Authorize: func(_ context.Context, access websocket.Access) bool {
			return access.Principal.Claims.(machinePolicy).Enabled
		},
		// Acknowledge the verified machine without exposing the bearer or its scope.
		Open: func(ctx context.Context, peer websocket.Socket) error {
			peer.Send(ctx, map[string]string{"type": "machine.ready", "principalId": peer.Access.PrincipalID})
			return nil
		},
		Parse:   parseMachineCount,
		Message: app.machineCount,
	})
	if err != nil {
		return nil, err
	}
	configured := *app
	configured.machineSocket = handler
	return &configured, nil
}

// authenticateMachineGrant reads a bounded grant, verifies its digest and returns only safe claims.
func authenticateMachineGrant(path, token string) (*websocket.Principal, error) {
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.New("Notes machine grant unavailable")
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, machineGrantLimit+1))
	if err != nil {
		return nil, errors.New("Notes machine grant unavailable")
	}
	var grant struct {
		ID        string `json:"id"`
		OwnerID   string `json:"ownerId"`
		TokenHash string `json:"tokenHash"`
		Enabled   *bool  `json:"enabled"`
	}
	if len(data) > machineGrantLimit || json.Unmarshal(data, &grant) != nil ||
		!machineIdentifier.MatchString(grant.ID) || !db.ValidID(grant.OwnerID) || grant.Enabled == nil {
		return nil, nil
	}
	supplied := sha256.Sum256([]byte(token))
	if subtle.ConstantTimeCompare([]byte(hex.EncodeToString(supplied[:])), []byte(grant.TokenHash)) != 1 {
		return nil, nil
	}
	return &websocket.Principal{ID: grant.ID, Claims: machinePolicy{OwnerID: grant.OwnerID, Enabled: *grant.Enabled}}, nil
}

// parseMachineCount accepts one count command and passes only its validated owner ID to the action.
func parseMachineCount(data json.RawMessage) (json.RawMessage, error) {
	var fields map[string]json.RawMessage
	var kind, owner string
	if json.Unmarshal(data, &fields) != nil || len(fields) != 2 ||
		json.Unmarshal(fields["type"], &kind) != nil || kind != "notes.count" ||
		json.Unmarshal(fields["ownerId"], &owner) != nil || !db.ValidID(owner) {
		return nil, errors.New("invalid Notes machine command")
	}
	return fields["ownerId"], nil
}

// machineCount reads the approved account and rechecks its grant before delivering data.
func (app *HTTP) machineCount(ctx context.Context, peer websocket.Socket, data json.RawMessage) error {
	var owner string
	if err := json.Unmarshal(data, &owner); err != nil {
		return errors.New("invalid Notes owner")
	}
	if peer.Access.Principal.Claims.(machinePolicy).OwnerID != owner {
		peer.Send(ctx, map[string]string{"type": "notes.denied"})
		return nil
	}
	count, err := app.notes.Count(ctx, owner)
	if err != nil {
		return errors.New("Notes machine count unavailable")
	}
	peer.SendIf(ctx, map[string]any{"type": "notes.count", "ownerId": owner, "count": count}, func(_ context.Context, access websocket.Access) bool {
		return access.Principal.Claims.(machinePolicy).OwnerID == owner
	})
	return nil
}
