package launcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/db3ai/framework-go/billing"
	"github.com/db3ai/framework-go/db/migrations"
)

const notesUsageHelp = `notes:usage:start OWNER RESOURCE PRICE TIME
notes:usage:stop OWNER RESOURCE TIME
notes:usage:record OWNER RECEIPT PRICE QUANTITY TIME
notes:usage:preview OWNER TIME`

// runUsageCommand records trusted metering inputs or previews one owner in the Notes console.
func runUsageCommand(args []string) error {
	lengths := map[string]int{
		"notes:usage:start": 5, "notes:usage:stop": 4, "notes:usage:record": 6, "notes:usage:preview": 3,
	}
	if len(args) == 2 && args[1] == "--help" && lengths[args[0]] != 0 {
		fmt.Fprintln(os.Stdout, notesUsageHelp)
		return nil
	}
	if len(args) != lengths[args[0]] {
		return errors.New(notesUsageHelp)
	}
	at, err := time.Parse(time.RFC3339Nano, args[len(args)-1])
	if err != nil {
		return errors.New("supply a billing time in RFC 3339")
	}
	var quantity uint64
	if args[0] == "notes:usage:record" {
		quantity, err = strconv.ParseUint(args[4], 10, 32)
		if err != nil {
			return errors.New("supply an unsigned 32-bit quantity")
		}
	}
	raw, err := os.ReadFile("db3/billing.json")
	if err != nil {
		return err
	}
	pricing, err := billing.ParsePricing(raw)
	if err != nil {
		return err
	}
	pool, closeDatabase, err := openDatabase()
	if err != nil {
		return err
	}
	defer closeDatabase()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := migrations.Check(ctx, pool, billing.Migrations()); err != nil {
		return err
	}
	usage, err := billing.NewUsage(pool, pricing)
	if err != nil {
		return err
	}
	owner := args[1]
	switch args[0] {
	case "notes:usage:start":
		err = usage.Start(ctx, owner, args[2], args[3], at)
	case "notes:usage:stop":
		err = usage.Stop(ctx, owner, args[2], at)
	case "notes:usage:record":
		err = usage.Record(ctx, owner, billing.Use{Key: args[2], Price: args[3], At: at, Quantity: uint32(quantity)})
	case "notes:usage:preview":
		invoice, err := usage.Preview(ctx, owner, at)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(invoice)
	}
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(os.Stdout, `{"ok":true}`)
	return err
}
