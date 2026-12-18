package db

import "slices"

// PrimaryKey names the model's logical identity field.
func (model *Model) PrimaryKey() string { return model.fields[model.key].Name }

// UsesSoftDeletes reports whether the model has a deletion marker.
func (model *Model) UsesSoftDeletes() bool { return model.softDelete >= 0 }

// Model returns the canonical definition that owns this record.
func (record *Record) Model() *Model { return record.model }

// Persisted reports whether the record has a saved identity and has not been removed.
func (record *Record) Persisted() bool {
	return record.persisted && record.key != nil && !record.removed
}

// Key returns the saved identity, copying driver-owned byte slices.
func (record *Record) Key() any {
	if key, ok := record.key.([]byte); ok {
		return slices.Clone(key)
	}
	return record.key
}

// Dirty reports pending field assignments, including assignments after a failed save.
func (record *Record) Dirty() bool {
	for _, field := range record.fields {
		if field.dirty {
			return true
		}
	}
	return false
}
