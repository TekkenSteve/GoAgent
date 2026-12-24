// Package main is the agentos-plan command-line tool.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosplan"
)

var (
	errFileRequired                           = errors.New("file is required")
	errCapabilitiesFormatRequiresCapabilities = errors.New("capabilities-format requires capabilities")
	errArtifactSchemasFormatRequiresSchemas   = errors.New("artifact-schemas-format requires artifact-schemas")
	errBaseRequired                           = errors.New("base is required")
	errExpansionCountCannotBeNegative         = errors.New("expansion-count cannot be negative")
	errInvalidFormat                          = errors.New("unsupported format")
	errInvalidDecodeTarget                    = errors.New("unsupported decode target")
	errInvalidFilePath                        = errors.New("invalid file path")
)

const (
	exitCodeSuccess = 0
	exitCodeError   = 1
	exitCodeUsage   = 2

	JSON = "json"
	YAML = "yaml"

	dirPerm  os.FileMode = 0o755
	filePerm os.FileMode = 0o600
)

type compiledPlanOutput struct {
	Spec  agentos.RunPlanSpec `json:"spec"`
	Order []string            `json:"order"`
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		return runUsage(stderr)
	}

	switch args[0] {
	case "schema":
		return runSchema(args[1:], stdout, stderr)
	case "validate":
		return runValidate(args[1:], stdout, stderr)
	case "compile":
		return runCompile(args[1:], stdout, stderr)
	case "validate-delta":
		return runValidateDelta(args[1:], stdout, stderr)
	case "compile-delta":
		return runCompileDelta(args[1:], stdout, stderr)
	case "export-serverless":
		return runExportServerless(args[1:], stdout, stderr)
	case "import-serverless":
		return runImportServerless(args[1:], stdout, stderr)
	default:
		return runUnknownCommand(args[0], stderr)
	}
}

func runUsage(stderr io.Writer) int {
	if err := printUsage(stderr); err != nil {
		return exitCodeError
	}

	return exitCodeUsage
}

func runUnknownCommand(command string, stderr io.Writer) int {
	if _, werr := fmt.Fprintf(stderr, "unknown command %q\n", command); werr != nil {
		return exitCodeError
	}

	if err := printUsage(stderr); err != nil {
		return exitCodeError
	}

	return exitCodeUsage
}

func runSchema(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("schema", flag.ContinueOnError)
	fs.SetOutput(stderr)
	outPath := fs.String("out", "", "write schema to path instead of stdout")

	kind := fs.String("kind", string(agentos.PlanSchemaKindRunPlan), "schema kind: run-plan, plan-delta, capability-catalog, or artifact-schema-catalog")
	if err := fs.Parse(args); err != nil {
		return exitCodeUsage
	}

	schema, err := agentos.PlanJSONSchema(agentos.PlanSchemaKind(*kind))
	if err != nil {
		if _, werr := fmt.Fprintf(stderr, "generate schema: %v\n", err); werr != nil {
			return exitCodeError
		}

		return exitCodeError
	}

	if err := writeOutput(*outPath, schema, stdout); err != nil {
		if _, werr := fmt.Fprintf(stderr, "write schema: %v\n", err); werr != nil {
			return exitCodeError
		}

		return exitCodeError
	}

	return exitCodeSuccess
}

func runValidate(args []string, stdout, stderr io.Writer) int {
	_, err := compilePlanCommand(args, stderr)
	if err != nil {
		if _, werr := fmt.Fprintf(stderr, "validate run plan: %v\n", err); werr != nil {
			return exitCodeError
		}

		return exitCodeError
	}

	if _, werr := fmt.Fprintln(stdout, "valid"); werr != nil {
		return exitCodeError
	}

	return exitCodeSuccess
}

func runValidateDelta(args []string, stdout, stderr io.Writer) int {
	_, err := compilePlanDeltaCommand(args, stderr)
	if err != nil {
		if _, werr := fmt.Fprintf(stderr, "validate plan delta: %v\n", err); werr != nil {
			return exitCodeError
		}

		return exitCodeError
	}

	if _, werr := fmt.Fprintln(stdout, "valid"); werr != nil {
		return exitCodeError
	}

	return exitCodeSuccess
}

func runCompile(args []string, stdout, stderr io.Writer) int {
	fs := newCompileFlagSet("compile", stderr)

	opts, err := parseCompileFlags(fs, args)
	if err != nil {
		if _, werr := fmt.Fprintf(stderr, "compile run plan: %v\n", err); werr != nil {
			return exitCodeError
		}

		return exitCodeUsage
	}

	plan, err := compilePlan(&opts)
	if err != nil {
		if _, werr := fmt.Fprintf(stderr, "compile run plan: %v\n", err); werr != nil {
			return exitCodeError
		}

		return exitCodeError
	}

	return emitCompiledPlan(&plan, opts.outPath, stdout, stderr)
}

func runCompileDelta(args []string, stdout, stderr io.Writer) int {
	fs := newDeltaFlagSet("compile-delta", stderr)

	opts, err := parseDeltaFlags(fs, args)
	if err != nil {
		if _, werr := fmt.Fprintf(stderr, "compile plan delta: %v\n", err); werr != nil {
			return exitCodeError
		}

		return exitCodeUsage
	}

	plan, err := compilePlanDelta(&opts)
	if err != nil {
		if _, werr := fmt.Fprintf(stderr, "compile plan delta: %v\n", err); werr != nil {
			return exitCodeError
		}

		return exitCodeError
	}

	return emitCompiledPlan(&plan, opts.outPath, stdout, stderr)
}

func emitCompiledPlan(plan *agentosplan.ExecutablePlan, outPath string, stdout, stderr io.Writer) int {
	payload, err := json.MarshalIndent(compiledPlanOutput{Spec: plan.Spec, Order: plan.Order}, "", "  ")
	if err != nil {
		if _, werr := fmt.Fprintf(stderr, "encode compiled plan: %v\n", err); werr != nil {
			return exitCodeError
		}

		return exitCodeError
	}

	payload = append(payload, '\n')
	if err := writeOutput(outPath, payload, stdout); err != nil {
		if _, werr := fmt.Fprintf(stderr, "write compiled plan: %v\n", err); werr != nil {
			return exitCodeError
		}

		return exitCodeError
	}

	return exitCodeSuccess
}

func runExportServerless(args []string, stdout, stderr io.Writer) int {
	fs := newServerlessExportFlagSet("export-serverless", stderr)

	opts, err := parseServerlessExportFlags(fs, args)
	if err != nil {
		if _, werr := fmt.Fprintf(stderr, "export serverless workflow: %v\n", err); werr != nil {
			return exitCodeError
		}

		return exitCodeUsage
	}

	workflow, err := exportServerless(&opts)
	if err != nil {
		if _, werr := fmt.Fprintf(stderr, "export serverless workflow: %v\n", err); werr != nil {
			return exitCodeError
		}

		return exitCodeError
	}

	payload, err := encodeServerlessWorkflow(opts.outputFormat, &workflow)
	if err != nil {
		if _, werr := fmt.Fprintf(stderr, "encode serverless workflow: %v\n", err); werr != nil {
			return exitCodeError
		}

		return exitCodeError
	}

	if err := writeOutput(opts.outPath, payload, stdout); err != nil {
		if _, werr := fmt.Fprintf(stderr, "write serverless workflow: %v\n", err); werr != nil {
			return exitCodeError
		}

		return exitCodeError
	}

	return exitCodeSuccess
}

func runImportServerless(args []string, stdout, stderr io.Writer) int {
	fs := newServerlessImportFlagSet("import-serverless", stderr)

	opts, err := parseServerlessImportFlags(fs, args)
	if err != nil {
		if _, werr := fmt.Fprintf(stderr, "import serverless workflow: %v\n", err); werr != nil {
			return exitCodeError
		}

		return exitCodeUsage
	}

	plan, err := importServerless(&opts)
	if err != nil {
		if _, werr := fmt.Fprintf(stderr, "import serverless workflow: %v\n", err); werr != nil {
			return exitCodeError
		}

		return exitCodeError
	}

	payload, err := encodeWire(opts.outputFormat, compiledPlanOutput{Spec: plan.Spec, Order: plan.Order})
	if err != nil {
		if _, werr := fmt.Fprintf(stderr, "encode imported run plan: %v\n", err); werr != nil {
			return exitCodeError
		}

		return exitCodeError
	}

	if err := writeOutput(opts.outPath, payload, stdout); err != nil {
		if _, werr := fmt.Fprintf(stderr, "write imported run plan: %v\n", err); werr != nil {
			return exitCodeError
		}

		return exitCodeError
	}

	return exitCodeSuccess
}

func printUsage(w io.Writer) error {
	if _, werr := fmt.Fprintln(w, "usage: agentos-plan <schema|validate|compile|validate-delta|compile-delta|export-serverless|import-serverless> [flags]"); werr != nil {
		return werr
	}

	return nil
}
