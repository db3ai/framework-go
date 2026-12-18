package flows

import (
	"context"
	"encoding/json"
	"errors"
)

// ReplayOptions uses the accepted definition and input when omitted. A host
// that requests its latest source supplies the authorized definition or file record.
type ReplayOptions struct {
	Latest       *Definition
	LatestStored *StoredDefinition
	Input        Values
}

// Replay accepts a new run linked to the original. The application authorizes
// access to the previous run and selects any replacement definition or input.
func (service *Durable) Replay(ctx context.Context, previous string, options ReplayOptions) (string, error) {
	var source, saved []byte
	var flowID, revision string
	if err := service.pool.QueryRowContext(ctx, "SELECT flow_id,revision,source,input FROM db3_go_flow_runs WHERE id=?", previous).
		Scan(&flowID, &revision, &source, &saved); err != nil {
		return "", err
	}
	input := options.Input
	if input == nil {
		if err := json.Unmarshal(saved, &input); err != nil {
			return "", errors.New("stored workflow input is invalid")
		}
	}
	mode := "original"
	var prepared *preparedGraph
	var err error
	switch {
	case options.LatestStored != nil:
		mode = "latest"
		prepared, err = service.prepareSource(options.LatestStored.Definition, options.LatestStored.Revision, input)
	case options.Latest != nil:
		mode = "latest"
		prepared, err = service.prepare(*options.Latest, input)
	default:
		prepared, err = service.prepareSource(source, revision, input)
	}
	if err != nil {
		return "", err
	}
	if prepared.graph.Definition.ID != flowID {
		return "", errors.New("workflow replay source has a different identity")
	}
	return service.startPrepared(ctx, prepared, runLineage{replayOf: previous, replayDefinition: mode})
}
