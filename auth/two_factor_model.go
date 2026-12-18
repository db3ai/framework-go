package auth

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"reflect"
	"time"

	"github.com/db3ai/framework-go/db"
)

// TwoFactorModelOptions extends Auth's account-bound enrollment with app fields and hooks.
type TwoFactorModelOptions struct {
	// Table selects the second-factor relation in the application's Auth migrations.
	Table string
	// Fields adds columns owned by the application.
	Fields []db.Field
	// BeforeSave initializes or validates app data while Auth holds the account lock.
	BeforeSave func(context.Context, *db.Record) error
	// BeforeDelete runs after proof is accepted and before disabling the factor.
	BeforeDelete func(context.Context, *db.Record) error
}

// TwoFactorModel composes application-owned fields with the native factor record.
type TwoFactorModel struct {
	table        string
	records      *db.Model
	beforeSave   func(context.Context, *db.Record) error
	beforeDelete func(context.Context, *db.Record) error
}

// DefineTwoFactorModel validates app field ownership against the enrollment schema.
func DefineTwoFactorModel(options TwoFactorModelOptions) (*TwoFactorModel, error) {
	table := options.Table
	if table == "" {
		table = defaultPersistenceTables.SecondFactors
	}
	optional := false
	fields := []db.Field{
		db.ULIDWithOptions("id", db.ULIDOptions{Column: "factor_id", Generation: db.ManualULID, Required: &optional}),
		db.ULID("userId", "user_id", false),
		db.Text("secret", db.TextOptions{Required: true}).Hidden().WithoutSettings(),
		db.JSON("recoveryCodes", db.JSONOptions{Column: "recovery_codes", Required: true}).Hidden().WithoutSettings(),
		db.Integer("lastStep", db.IntegerOptions{Column: "last_step", Big: true}).Hidden().WithoutSettings(),
		db.Boolean("confirmed", db.BooleanOptions{Required: true}),
		db.TimestampWithOptions("confirmedAt", db.TimestampOptions{Column: "confirmed_at", Precision: 3, Datetime: true}),
		db.TimestampWithOptions("createdAt", db.TimestampOptions{Column: "created_at", Precision: 3, Datetime: true}),
	}
	records, err := db.DefineModel(db.ModelOptions{Table: table, Primary: "userId", Fields: append(fields, options.Fields...)})
	if err != nil {
		return nil, err
	}
	return &TwoFactorModel{table: table, records: records, beforeSave: options.BeforeSave, beforeDelete: options.BeforeDelete}, nil
}

// WithTwoFactorModel binds the application model to the already configured Auth relation.
func (service *Service) WithTwoFactorModel(model *TwoFactorModel) (*Service, error) {
	if model == nil || model.records == nil || model.table != service.persistence.tables.SecondFactors {
		return nil, errors.New("two-factor model must use the configured Auth table")
	}
	configured := *service
	configured.factorRecords = model
	return &configured, nil
}

// TwoFactorRecord loads application fields for an account already authorized by the host.
func (service *Service) TwoFactorRecord(ctx context.Context, user User) (*db.Record, error) {
	if service.factorRecords == nil {
		return nil, errors.New("no application two-factor model is configured")
	}
	if !db.ValidID(user.ID) {
		return nil, sql.ErrNoRows
	}
	return service.factorRecords.records.Query(service.pool).Where("userId", user.ID).First(ctx)
}

// save writes app fields and the sealed state on the transaction that owns the account lock.
func (model *TwoFactorModel) save(ctx context.Context, tx *sql.Tx, userID, sealed string, hashes []byte, factor *factorRecord) error {
	record, err := model.records.Query(tx).Where("userId", userID).First(ctx)
	if errors.Is(err, sql.ErrNoRows) {
		record, err = model.records.New(tx)
	}
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	id, _ := record.Value("id")
	if id == nil {
		id, err = db.NewID()
		if err != nil {
			return err
		}
	}
	created, _ := record.Value("createdAt")
	if !record.Persisted() {
		created = now
	}
	confirmed, _ := record.Value("confirmed")
	confirmedAt, _ := record.Value("confirmedAt")
	if confirmed != true && factor.confirmed {
		confirmedAt = now
	}
	bindings := factorFields(sealed, hashes, factor)
	bindings["id"], bindings["userId"] = id, userID
	bindings["confirmedAt"], bindings["createdAt"] = confirmedAt, created
	for name, value := range bindings {
		if name == "userId" && record.Persisted() {
			continue
		}
		if err := record.Set(name, value); err != nil {
			return err
		}
		bindings[name], _ = record.Value(name)
	}
	if model.beforeSave != nil {
		if err := model.beforeSave(ctx, record); err != nil {
			return err
		}
	}
	for name, expected := range bindings {
		if actual, _ := record.Value(name); !reflect.DeepEqual(actual, expected) {
			return errors.New("two-factor behavior changed Auth-owned state")
		}
	}
	return record.Save(ctx)
}

// factorFields projects verified state onto the model's credential fields without passing a plaintext seed.
func factorFields(sealed string, hashes []byte, factor *factorRecord) map[string]any {
	var lastStep any
	if factor.last.Valid {
		lastStep = factor.last.Int64
	}
	return map[string]any{
		"secret": sealed, "recoveryCodes": json.RawMessage(hashes), "lastStep": lastStep, "confirmed": factor.confirmed,
	}
}

// remove runs the removal hook and deletes the original enrollment within the proof transaction.
func (model *TwoFactorModel) remove(ctx context.Context, tx *sql.Tx, userID, sealed string, hashes []byte, factor *factorRecord) error {
	record, err := model.records.Query(tx).Where("userId", userID).First(ctx)
	if err != nil {
		return err
	}
	if model.beforeDelete != nil {
		for name, value := range factorFields(sealed, hashes, factor) {
			if err := record.Set(name, value); err != nil {
				return err
			}
		}
		if err := model.beforeDelete(ctx, record); err != nil {
			return err
		}
	}
	return record.Delete(ctx)
}
