package launcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/db3ai/framework-go/apps/notes"
)

// reconcileOutputBudget runs a database-only operation using a provider-confirmed count.
func reconcileOutputBudget(command string, args []string) error {
	usage := command + " HOLD_ID OUTPUT_TOKENS"
	if len(args) == 1 && args[0] == "--help" {
		fmt.Fprintln(os.Stdout, usage)
		return nil
	}
	if len(args) != 2 {
		return errors.New("use " + usage)
	}
	output, err := strconv.ParseUint(args[1], 10, 32)
	if err != nil {
		return errors.New("supply a hold ULID and a confirmed unsigned output token count")
	}
	pool, closeDatabase, err := openDatabase()
	if err != nil {
		return err
	}
	defer closeDatabase()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	recoverHold := notes.ReconcileOutputHold
	if command == "notes:provider-budget:recover-legacy" {
		recoverHold = notes.RecoverLegacyOutputHold
	}
	if err := recoverHold(ctx, pool, args[0], uint32(output)); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{"holdId": args[0], "reportedTokens": output})
}
