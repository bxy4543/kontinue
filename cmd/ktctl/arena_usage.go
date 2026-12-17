package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"

	"github.com/kontinue-sh/kontinue/internal/node/arena"
)

func runArenaUsage(ctx context.Context, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("arena-usage", flag.ContinueOnError)
	root := flags.String("root", "/var/lib/kontinue-arena", "existing worker arena root")
	sample := flags.Int("sample", 0, "show up to N candidate paths per class, maximum 100")
	bytes := flags.Uint64("max-bytes", 0, "fail if allocated bytes exceed this nonzero limit")
	inodes := flags.Uint64("max-inodes", 0, "fail if unique inode count exceeds this nonzero limit")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *sample < 0 || *sample > 100 {
		return errors.New("arena-usage expects --sample between 0 and 100 and no positional arguments")
	}
	report, err := arena.InspectUsage(ctx, *root, *sample)
	if err != nil {
		return err
	}
	report.OverBudget = (arena.Budget{MaxBytes: *bytes, MaxInodes: *inodes}).Exceeded(report.Total)
	if err := json.NewEncoder(out).Encode(report); err != nil {
		return fmt.Errorf("write arena inventory: %w", err)
	}
	if report.OverBudget {
		return errors.New("arena exceeds the configured budget")
	}
	return nil
}
