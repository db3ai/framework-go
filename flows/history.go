package flows

import (
	"context"
	"database/sql"
	"encoding/json"
	"math"
	"strings"
)

// RunQuery selects one page of a workflow's durable run history.
type RunQuery struct {
	Status  string
	Search  string
	Page    int
	PerPage int
}

// RunPage carries newest-first runs and the total before pagination.
type RunPage struct {
	Runs  []RunRecord `json:"runs"`
	Total int64       `json:"total"`
}

// RunErrorSnapshot exposes only an application-approved workflow error.
type RunErrorSnapshot struct {
	Name    string `json:"name"`
	Message string `json:"message"`
}

// RunRecord is the immutable source, current state and lineage for one accepted run.
type RunRecord struct {
	ID                 string            `json:"id"`
	FlowID             string            `json:"flowId"`
	FlowName           string            `json:"flowName"`
	Status             string            `json:"status"`
	DefinitionRevision string            `json:"definitionRevision"`
	DefinitionSnapshot json.RawMessage   `json:"definitionSnapshot"`
	Input              Values            `json:"input"`
	Output             Values            `json:"output"`
	Error              *RunErrorSnapshot `json:"error"`
	ReplayOf           *string           `json:"replayOf"`
	ReplayDefinition   *string           `json:"replayDefinition"`
	ParentRun          *string           `json:"parentRun"`
	ParentBlockID      *string           `json:"parentBlockId"`
	StartedAt          *string           `json:"startedAt"`
	CompletedAt        *string           `json:"completedAt"`
	CreatedAt          string            `json:"createdAt"`
	UpdatedAt          string            `json:"updatedAt"`
}

// StepRunRecord describes one persisted step, including its most recent attempt.
type StepRunRecord struct {
	ID          string            `json:"id"`
	Run         string            `json:"run"`
	BlockID     string            `json:"blockId"`
	BlockName   string            `json:"blockName"`
	BlockType   string            `json:"blockType"`
	Sequence    int               `json:"sequence"`
	Status      string            `json:"status"`
	Exit        *string           `json:"exit"`
	Attempt     int               `json:"attempt"`
	QueueJobID  *string           `json:"queueJobId"`
	NestedRun   *string           `json:"nestedRun"`
	Input       Values            `json:"input"`
	Output      Values            `json:"output"`
	Error       *RunErrorSnapshot `json:"error"`
	StartedAt   *string           `json:"startedAt"`
	CompletedAt *string           `json:"completedAt"`
	CreatedAt   string            `json:"createdAt"`
	UpdatedAt   string            `json:"updatedAt"`
}

// RunEventRecord is one ordered lifecycle or application log event.
type RunEventRecord struct {
	ID        string          `json:"id"`
	Run       string          `json:"run"`
	StepRun   *string         `json:"stepRun"`
	Sequence  int             `json:"sequence"`
	Type      string          `json:"type"`
	Level     *string         `json:"level"`
	Message   string          `json:"message"`
	Data      json.RawMessage `json:"data"`
	CreatedAt string          `json:"createdAt"`
}

// RunDetails combines rows from one committed view of the run.
type RunDetails struct {
	Run    RunRecord        `json:"run"`
	Steps  []StepRunRecord  `json:"steps"`
	Events []RunEventRecord `json:"events"`
}

const runProjection = `SELECT id,flow_id,status,revision,source,input,output,failure,
	replay_of,replay_definition,parent_run_id,parent_step,
	DATE_FORMAT(started_at,'%Y-%m-%dT%H:%i:%s.%fZ'),
	DATE_FORMAT(completed_at,'%Y-%m-%dT%H:%i:%s.%fZ'),
	DATE_FORMAT(created_at,'%Y-%m-%dT%H:%i:%s.%fZ'),
	DATE_FORMAT(COALESCE(updated_at,completed_at,created_at),'%Y-%m-%dT%H:%i:%s.%fZ')
	FROM db3_go_flow_runs`

// FindRuns returns only the requested flow's history. The host authorizes access before calling it.
func (service *Durable) FindRuns(ctx context.Context, flowID string, query RunQuery) (RunPage, error) {
	page := RunPage{Runs: []RunRecord{}}
	perPage := query.PerPage
	if perPage == 0 {
		perPage = 20
	}
	perPage = min(max(1, perPage), 100)
	index := max(1, query.Page) - 1
	where, args := runFilter(flowID, query)
	// The count and current page must describe the same set, even as workers join or finish runs.
	tx, err := service.pool.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return page, err
	}
	defer tx.Rollback()
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM db3_go_flow_runs"+where, args...).Scan(&page.Total); err != nil {
		return page, err
	}
	if int64(index) <= math.MaxInt64/int64(perPage) && int64(index)*int64(perPage) < page.Total {
		rows, err := tx.QueryContext(ctx, runProjection+where+" ORDER BY created_at DESC,id DESC LIMIT ? OFFSET ?",
			append(args, perPage, int64(index)*int64(perPage))...)
		if err != nil {
			return page, err
		}
		defer rows.Close()
		for rows.Next() {
			record, err := scanRunRecord(rows)
			if err != nil {
				return page, err
			}
			page.Runs = append(page.Runs, record)
		}
		if err := rows.Err(); err != nil {
			return page, err
		}
	}
	return page, tx.Commit()
}

// runFilter treats the search as literal text in an ID or saved public input.
func runFilter(flowID string, query RunQuery) (string, []any) {
	where := " WHERE flow_id=?"
	args := []any{flowID}
	if query.Status != "" {
		where += " AND status=?"
		args = append(args, query.Status)
	}
	if search := strings.TrimSpace(query.Search); search != "" {
		where += " AND (LOCATE(LOWER(?),LOWER(id))>0 OR LOCATE(LOWER(?),LOWER(CAST(input AS CHAR CHARACTER SET utf8mb4)))>0)"
		args = append(args, search, search)
	}
	return where, args
}

// RunDetails reads one historical run without consulting the current file or taking its worker's lease.
func (service *Durable) RunDetails(ctx context.Context, id string) (RunDetails, error) {
	var detail RunDetails
	// A worker may advance the run between queries, so read all three projections from one snapshot.
	tx, err := service.pool.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return detail, err
	}
	defer tx.Rollback()
	detail.Run, err = scanRunRecord(tx.QueryRowContext(ctx, runProjection+" WHERE id=?", id))
	if err != nil {
		return detail, err
	}
	detail.Steps, err = readStepRecords(ctx, tx, detail.Run)
	if err != nil {
		return detail, err
	}
	detail.Events, err = readRunEvents(ctx, tx, id)
	if err != nil {
		return detail, err
	}
	return detail, tx.Commit()
}

// runRow is shared by the single record query and the paged history query.
type runRow interface{ Scan(...any) error }

// scanRunRecord decodes one saved snapshot independently of the installed block registry.
func scanRunRecord(row runRow) (RunRecord, error) {
	var record RunRecord
	var source, input, output, failure []byte
	var replayOf, replayDefinition, parentRun, parentBlock, started, completed sql.NullString
	err := row.Scan(&record.ID, &record.FlowID, &record.Status, &record.DefinitionRevision, &source, &input, &output, &failure,
		&replayOf, &replayDefinition, &parentRun, &parentBlock, &started, &completed, &record.CreatedAt, &record.UpdatedAt)
	if err != nil {
		return record, err
	}
	record.DefinitionSnapshot = source
	record.ReplayOf, record.ReplayDefinition = optionalString(replayOf), optionalString(replayDefinition)
	record.ParentRun, record.ParentBlockID = optionalString(parentRun), optionalString(parentBlock)
	record.StartedAt, record.CompletedAt = optionalString(started), optionalString(completed)
	var label struct {
		Name  string
		Title *string
	}
	if err := decodeHistoryJSON(source, &label); err != nil {
		return record, err
	}
	record.FlowName = label.Name
	if label.Title != nil {
		record.FlowName = *label.Title
	}
	if err := decodeHistoryJSON(input, &record.Input); err != nil {
		return record, err
	}
	if err := decodeHistoryJSON(output, &record.Output); err != nil {
		return record, err
	}
	return record, decodeHistoryJSON(failure, &record.Error)
}

// readStepRecords preserves step order and falls back to source metadata for pre-history rows.
func readStepRecords(ctx context.Context, tx *sql.Tx, run RunRecord) ([]StepRunRecord, error) {
	var definition struct{ Steps Steps }
	if err := decodeHistoryJSON(run.DefinitionSnapshot, &definition); err != nil {
		return nil, err
	}
	blocks := make(map[string]Step, len(definition.Steps))
	for _, step := range definition.Steps {
		blocks[step.Name] = step
	}
	rows, err := tx.QueryContext(ctx, `SELECT COALESCE(record_id,CONCAT(run_id,'/',name)),name,block_name,position,state,exit_name,
		attempt,job_id,nested_run_id,captured_input,output,failure,DATE_FORMAT(started_at,'%Y-%m-%dT%H:%i:%s.%fZ'),
		DATE_FORMAT(completed_at,'%Y-%m-%dT%H:%i:%s.%fZ'),DATE_FORMAT(updated_at,'%Y-%m-%dT%H:%i:%s.%fZ')
		FROM db3_go_flow_steps WHERE run_id=? ORDER BY position,name`, run.ID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	steps := []StepRunRecord{}
	for rows.Next() {
		record := StepRunRecord{Run: run.ID, CreatedAt: run.CreatedAt, UpdatedAt: run.CreatedAt}
		var label, exit, job, child, started, completed, updated sql.NullString
		var input, output, failure []byte
		if err := rows.Scan(&record.ID, &record.BlockID, &label, &record.Sequence, &record.Status,
			&exit, &record.Attempt, &job, &child, &input, &output, &failure, &started, &completed, &updated); err != nil {
			return nil, err
		}
		step := blocks[record.BlockID]
		record.BlockType = step.Type
		record.BlockName = label.String
		if record.BlockName == "" {
			record.BlockName = step.Title
			if record.BlockName == "" {
				record.BlockName = step.Type
			}
		}
		record.Exit, record.QueueJobID, record.NestedRun = optionalString(exit), optionalString(job), optionalString(child)
		record.StartedAt, record.CompletedAt = optionalString(started), optionalString(completed)
		if updated.Valid {
			record.UpdatedAt = updated.String
		}
		if err := decodeHistoryJSON(input, &record.Input); err != nil {
			return nil, err
		}
		if err := decodeHistoryJSON(output, &record.Output); err != nil {
			return nil, err
		}
		if err := decodeHistoryJSON(failure, &record.Error); err != nil {
			return nil, err
		}
		steps = append(steps, record)
	}
	return steps, rows.Err()
}

// readRunEvents keeps an event linked to its step identity even on an upgraded run.
func readRunEvents(ctx context.Context, tx *sql.Tx, id string) ([]RunEventRecord, error) {
	rows, err := tx.QueryContext(ctx, `SELECT e.id,COALESCE(s.record_id,CONCAT(e.run_id,'/',e.step_name)),e.sequence_no,
		e.event_type,e.level,e.message,e.data,DATE_FORMAT(e.created_at,'%Y-%m-%dT%H:%i:%s.%fZ') FROM db3_go_flow_events e
		LEFT JOIN db3_go_flow_steps s ON s.run_id=e.run_id AND s.name=e.step_name
		WHERE e.run_id=? ORDER BY e.sequence_no`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	events := []RunEventRecord{}
	for rows.Next() {
		event := RunEventRecord{Run: id}
		var step, level sql.NullString
		var data []byte
		if err := rows.Scan(&event.ID, &step, &event.Sequence, &event.Type, &level, &event.Message, &data, &event.CreatedAt); err != nil {
			return nil, err
		}
		event.StepRun, event.Level, event.Data = optionalString(step), optionalString(level), data
		events = append(events, event)
	}
	return events, rows.Err()
}

// optionalString preserves null rows as explicit null in the public record.
func optionalString(value sql.NullString) *string {
	if !value.Valid {
		return nil
	}
	return &value.String
}

// decodeHistoryJSON preserves null legacy captures.
func decodeHistoryJSON(source []byte, target any) error {
	if source == nil {
		return nil
	}
	return json.Unmarshal(source, target)
}
