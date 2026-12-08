package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/database"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/social"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/user"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) (runErr error) {
	if len(args) != 1 || (args[0] != "export" && args[0] != "import" && args[0] != "check") {
		return errors.New("usage: profile-sync export > snapshot.ndjson | profile-sync {import|check} < snapshot.ndjson")
	}
	db, pool, err := database.Open(config.Load().MySQLConfig())
	if err != nil {
		return err
	}
	defer func() { runErr = errors.Join(runErr, pool.Close()) }()
	var count int
	switch args[0] {
	case "export":
		count, err = user.ExportProfiles(ctx, db, os.Stdout)
	case "import":
		count, err = social.ImportProfiles(ctx, db, os.Stdin)
	case "check":
		count, err = social.CheckProfiles(ctx, db, os.Stdin)
	}
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "%s: %d public profiles\n", args[0], count)
	return nil
}
