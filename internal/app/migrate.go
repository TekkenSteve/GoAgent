//go:build migrate

package app

import (
	"log"
	"os"
	"time"

	"github.com/TekkenSteve/GoAgent/migrations"
)

const (
	_defaultAttempts = 20
	_defaultTimeout  = time.Second
)

func init() {
	databaseURL, ok := os.LookupEnv("PG_URL")
	if !ok || len(databaseURL) == 0 {
		log.Fatalf("migrate: environment variable not declared: PG_URL")
	}

	modules, err := migrations.ParseModules(os.Getenv("AGENTOS_MIGRATION_MODULES"))
	if err != nil {
		log.Fatalf("migrate: invalid AGENTOS_MIGRATION_MODULES: %s", err)
	}

	attempts := _defaultAttempts

	for attempts > 0 {
		err = migrations.Up(databaseURL, modules...)
		if err == nil {
			log.Printf("Migrate: up success (modules=%v)", modules)

			return
		}

		log.Printf("Migrate: postgres is trying to connect (%v), attempts left: %d", err, attempts)
		time.Sleep(_defaultTimeout)
		attempts--
	}

	log.Fatalf("Migrate: postgres up error: %s", err)
}
