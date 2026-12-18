package db

import (
	"fmt"
	"math"
	"slices"
	"strings"
)

// VectorOrder controls how a distance projection affects result order.
type VectorOrder string

const (
	// VectorNearest orders results by ascending cosine distance.
	VectorNearest VectorOrder = ""
	// VectorFarthest orders results by descending cosine distance.
	VectorFarthest VectorOrder = "desc"
	// VectorUnordered leaves ordering to the query's other clauses.
	VectorUnordered VectorOrder = "none"
)

// VectorSimilarityOptions controls the distance alias, optional inclusive limit, and ordering.
type VectorSimilarityOptions struct {
	As          string
	MaxDistance *float64
	Order       VectorOrder
}

type vectorProjection struct {
	alias      string
	expression string
	vector     string
}

// WhereVectorSimilarTo projects native MariaDB cosine distance for a logical vector
// field. An optional inclusive cutoff filters before ordering and pagination.
func (query Query) WhereVectorSimilarTo(name string, vector []float32, options VectorSimilarityOptions) Query {
	if query.err != nil {
		return query
	}
	projection, err := query.vectorProjection(name, vector, options)
	if err != nil {
		query.err = err
		return query
	}
	query.vectors = append(slices.Clone(query.vectors), projection)
	if options.MaxDistance != nil {
		query = query.where(condition{sql: projection.expression + " <= ?", args: []any{projection.vector, *options.MaxDistance}})
	}
	switch options.Order {
	case VectorNearest:
		query.order = append(slices.Clone(query.order), identifier(projection.alias)+" ASC")
	case VectorFarthest:
		query.order = append(slices.Clone(query.order), identifier(projection.alias)+" DESC")
	}
	return query
}

// vectorProjection validates configured columns and aliases before constructing a bound expression.
func (query Query) vectorProjection(name string, input []float32, options VectorSimilarityOptions) (vectorProjection, error) {
	index, exists := query.model.index[name]
	if !exists || query.model.fields[index].vector == nil {
		return vectorProjection{}, fmt.Errorf("field %q is not a vector", name)
	}
	field := query.model.fields[index]
	if !field.vector.Dialect.SupportsVectorSimilaritySearch() {
		return vectorProjection{}, fmt.Errorf("vector similarity search is unavailable for the %s dialect", field.vector.Dialect)
	}
	if len(input) == 0 || len(input) > field.vector.Dialect.MaxVectorDimensions() ||
		(field.vector.Dimensions != 0 && len(input) != field.vector.Dimensions) {
		return vectorProjection{}, fmt.Errorf("query vector for %q has the wrong dimensions", name)
	}
	if options.MaxDistance != nil && (*options.MaxDistance < 0 || math.IsNaN(*options.MaxDistance) || math.IsInf(*options.MaxDistance, 0)) {
		return vectorProjection{}, fmt.Errorf("maximum vector distance must be finite and nonnegative")
	}
	if options.Order != VectorNearest && options.Order != VectorFarthest && options.Order != VectorUnordered {
		return vectorProjection{}, fmt.Errorf("invalid vector order")
	}
	alias := options.As
	if alias == "" {
		alias = "distance"
	}
	if !columnIdentifier.MatchString(alias) {
		return vectorProjection{}, fmt.Errorf("invalid vector distance alias")
	}
	for _, modelField := range query.model.fields {
		if strings.EqualFold(alias, modelField.Name) || strings.EqualFold(alias, modelField.Column) {
			return vectorProjection{}, fmt.Errorf("vector distance alias %q conflicts with a field", alias)
		}
	}
	for _, projection := range query.vectors {
		if strings.EqualFold(alias, projection.alias) {
			return vectorProjection{}, fmt.Errorf("vector distance alias %q is already used", alias)
		}
	}
	payload, err := vectorText(input)
	if err != nil {
		return vectorProjection{}, fmt.Errorf("query vector must contain only finite numbers")
	}
	expression := "VEC_DISTANCE_COSINE(" + identifier(query.model.table) + "." + identifier(field.Column) + ",VEC_FromText(?))"
	return vectorProjection{alias: alias, expression: expression, vector: payload}, nil
}

// VectorDistance returns one computed cosine distance if the query returned a measured value.
func (record *Record) VectorDistance(alias string) (float64, bool) {
	distance, exists := record.distances[alias]
	return distance, exists
}
