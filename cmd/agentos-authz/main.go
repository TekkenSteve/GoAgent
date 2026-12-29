// Command agentos-authz bootstraps GoAgent's OpenFGA store and authorization model.
//
// Usage:
//
//	agentos-authz bootstrap [--api-url http://127.0.0.1:8085] [--store goagent] [--model deploy/openfga/model.json] [--wait 30s]
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/TekkenSteve/GoAgent/internal/authz"
)

const (
	_defaultOpenFGAAPIURL = "http://127.0.0.1:8085"
	_defaultStoreName     = "goagent"
	_defaultModelPath     = "deploy/openfga/model.json"
	_defaultWaitTimeout   = 0 * time.Second
)

var errUnknownSubcommand = errors.New("unknown subcommand (expected bootstrap)")

func main() {
	if err := run(context.Background(), os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "agentos-authz: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdout io.Writer) error {
	subcommand := "bootstrap"
	flagArgs := args

	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		subcommand = strings.ToLower(strings.TrimSpace(args[0]))
		flagArgs = args[1:]
	}

	if subcommand != "bootstrap" {
		return fmt.Errorf("%w: %q", errUnknownSubcommand, subcommand)
	}

	return runBootstrap(ctx, flagArgs, stdout)
}

func runBootstrap(ctx context.Context, args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("agentos-authz bootstrap", flag.ContinueOnError)
	apiURL := fs.String("api-url", envOrDefault("OPENFGA_API_URL", _defaultOpenFGAAPIURL), "OpenFGA HTTP API base URL")
	storeName := fs.String("store", envOrDefault("OPENFGA_STORE_NAME", _defaultStoreName), "OpenFGA store name")
	modelPath := fs.String("model", envOrDefault("OPENFGA_MODEL_PATH", _defaultModelPath), "path to OpenFGA model JSON")
	apiToken := fs.String("api-token", strings.TrimSpace(os.Getenv("AUTHZ_OPENFGA_API_TOKEN")), "optional OpenFGA bearer token")
	waitTimeout := fs.Duration("wait", _defaultWaitTimeout, "optional duration to wait for OpenFGA /healthz")

	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("parse flags: %w", err)
	}

	modelJSON, err := os.ReadFile(strings.TrimSpace(*modelPath))
	if err != nil {
		return fmt.Errorf("read model %q: %w", *modelPath, err)
	}

	res, err := authz.BootstrapOpenFGA(ctx, &authz.OpenFGABootstrapOptions{
		APIURL:      *apiURL,
		StoreName:   *storeName,
		APIToken:    *apiToken,
		ModelJSON:   modelJSON,
		WaitTimeout: *waitTimeout,
	})
	if err != nil {
		return fmt.Errorf("bootstrap openfga: %w", err)
	}

	_, err = fmt.Fprintf(
		stdout,
		"AUTHZ_ENGINE=%s\nAUTHZ_OPENFGA_API_URL=%s\nAUTHZ_OPENFGA_STORE_ID=%s\nAUTHZ_OPENFGA_MODEL_ID=%s\n",
		authz.EngineOpenFGA,
		res.APIURL,
		res.StoreID,
		res.ModelID,
	)
	if err != nil {
		return fmt.Errorf("write output: %w", err)
	}

	return nil
}

func envOrDefault(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}

	return fallback
}
