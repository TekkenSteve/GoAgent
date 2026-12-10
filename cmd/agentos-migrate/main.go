// Command agentos-migrate applies or rolls back GoAgent's per-module
// PostgreSQL migrations using the embedded migration bundles.
//
// Usage:
//
//	PG_URL=... agentos-migrate [up|down] [--modules=all|control,governance,rls]
package main

import (
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"

	"github.com/TekkenSteve/GoAgent/migrations"
)

var (
	errPostgresURLRequired = errors.New("PG_URL is required")
	errUnknownCommand      = errors.New("unknown command (expected up or down)")
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("agentos-migrate", flag.ContinueOnError)
	modulesFlag := fs.String("modules", os.Getenv("AGENTOS_MIGRATION_MODULES"), "comma-separated modules to migrate (default: all)")

	if err := fs.Parse(args); err != nil {
		return err
	}

	cmd := "up"
	if fs.NArg() > 0 {
		cmd = strings.ToLower(strings.TrimSpace(fs.Arg(0)))
	}

	databaseURL := strings.TrimSpace(os.Getenv("PG_URL"))
	if databaseURL == "" {
		return errPostgresURLRequired
	}

	modules, err := migrations.ParseModules(*modulesFlag)
	if err != nil {
		return fmt.Errorf("parse modules: %w", err)
	}

	switch cmd {
	case "up":
		if err := migrations.Up(databaseURL, modules...); err != nil {
			return fmt.Errorf("apply migrations: %w", err)
		}

		log.Println("AgentOS migrations are current")

		return nil
	case "down":
		if err := migrations.Down(databaseURL, modules...); err != nil {
			return fmt.Errorf("rollback migrations: %w", err)
		}

		log.Println("AgentOS migrations rolled back")

		return nil
	default:
		return fmt.Errorf("%w: %q", errUnknownCommand, cmd)
	}
}
