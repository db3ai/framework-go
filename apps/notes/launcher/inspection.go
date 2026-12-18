package launcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/db3ai/framework-go/db/migrations"
)

// inspectSchema prints the read-only catalog report without starting web, workers or optional providers.
func inspectSchema(arguments []string) error {
	const usage = "db:schema-inspect SNAPSHOT"
	if len(arguments) == 1 && arguments[0] == "--help" {
		fmt.Fprintln(os.Stdout, usage)
		return nil
	}
	if len(arguments) != 1 || strings.HasPrefix(arguments[0], "--") {
		return errors.New("use " + usage)
	}
	source, err := os.ReadFile(arguments[0])
	if err != nil {
		return err
	}
	var snapshot migrations.InspectionSnapshot
	if err := json.Unmarshal(source, &snapshot); err != nil {
		return fmt.Errorf("read schema snapshot: %w", err)
	}
	pool, closeDatabase, err := openDatabase()
	if err != nil {
		return err
	}
	defer closeDatabase()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	report, err := migrations.InspectSchema(ctx, pool, snapshot)
	if err != nil {
		return err
	}
	if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
		return err
	}
	if !report.SchemaMatches {
		return errors.New("live catalog differs from the requested schema")
	}
	return nil
}
