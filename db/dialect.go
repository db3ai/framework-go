package db

import (
	"database/sql/driver"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/db3ai/framework-go/internal/ecmascript"
)

// Dialect identifies the database SQL and field-storage conventions.
type Dialect string

const (
	DialectMariaDB  Dialect = "mariadb"
	DialectMySQL    Dialect = "mysql"
	DialectPostgres Dialect = "postgres"
)

// ResolveDialect resolves the database aliases used by the framework.
func ResolveDialect(name string) (Dialect, error) {
	switch strings.ToLower(ecmascript.TrimSpace(name)) {
	case "mariadb":
		return DialectMariaDB, nil
	case "mysql", "mysql2":
		return DialectMySQL, nil
	case "postgres", "pgsql", "pg":
		return DialectPostgres, nil
	default:
		return "", errors.New("unsupported database dialect")
	}
}

// MaxVectorDimensions returns the dimension limit declared by the dialect.
func (dialect Dialect) MaxVectorDimensions() int {
	switch dialect {
	case DialectMariaDB, DialectMySQL:
		return 16383
	case DialectPostgres:
		return 16000
	default:
		return 0
	}
}

// SupportsVectorIndexes reports whether field declarations contribute a native vector index.
func (dialect Dialect) SupportsVectorIndexes() bool {
	return dialect == DialectMariaDB
}

// SupportsVectorSimilaritySearch reports whether the dialect defines a cosine query expression.
func (dialect Dialect) SupportsVectorSimilaritySearch() bool {
	return dialect == DialectMariaDB || dialect == DialectPostgres
}

// VectorColumnType renders a native vector declaration. Zero leaves the dimensions unspecified.
func (dialect Dialect) VectorColumnType(dimensions int) (string, error) {
	limit := dialect.MaxVectorDimensions()
	if limit == 0 {
		return "", errors.New("unsupported database dialect")
	}
	if dimensions < 0 || dimensions > limit {
		return "", fmt.Errorf("vector dimensions must be between 1 and %d when specified", limit)
	}
	if dimensions == 0 {
		return "vector", nil
	}
	return "vector(" + strconv.Itoa(dimensions) + ")", nil
}

// VectorValue encodes float32 entries as MySQL bytes or MariaDB and pgvector JSON input.
func (dialect Dialect) VectorValue(vector []float32) (driver.Value, error) {
	if len(vector) > dialect.MaxVectorDimensions() {
		return nil, errors.New("vector exceeds the dialect dimension limit")
	}
	switch dialect {
	case DialectMySQL:
		wire := make([]byte, len(vector)*4)
		for index, number := range vector {
			if !finiteVectorNumber(number) {
				return nil, fmt.Errorf("vector component %d must be finite", index)
			}
			binary.LittleEndian.PutUint32(wire[index*4:], math.Float32bits(number))
		}
		return wire, nil
	case DialectMariaDB, DialectPostgres:
		return vectorText(vector)
	default:
		return nil, errors.New("unsupported database dialect")
	}
}

// vectorText builds the JSON representation shared by vector writes and queries.
func vectorText(vector []float32) (string, error) {
	values := make([]float64, len(vector))
	for index, number := range vector {
		if !finiteVectorNumber(number) {
			return "", fmt.Errorf("vector component %d must be finite", index)
		}
		if number != 0 {
			values[index] = float64(number)
		}
	}
	wire, err := json.Marshal(values)
	return string(wire), err
}

// finiteVectorNumber checks that a vector entry can be persisted as IEEE float32.
func finiteVectorNumber(number float32) bool {
	return !math.IsNaN(float64(number)) && !math.IsInf(float64(number), 0)
}
