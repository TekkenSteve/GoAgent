package main

import (
	"flag"
	"fmt"
	"io"
	"strconv"

	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosplan"
)

type compileOptions struct {
	filePath              string
	format                string
	capabilitiesPath      string
	capabilitiesFormat    string
	artifactSchemasPath   string
	artifactSchemasFormat string
	outPath               string
}

type deltaOptions struct {
	basePath              string
	baseFormat            string
	filePath              string
	format                string
	capabilitiesPath      string
	capabilitiesFormat    string
	artifactSchemasPath   string
	artifactSchemasFormat string
	expansionCount        int
	outPath               string
}

type serverlessExportOptions struct {
	compileOptions
	outputFormat string
}

type serverlessImportOptions struct {
	filePath              string
	format                string
	capabilitiesPath      string
	capabilitiesFormat    string
	artifactSchemasPath   string
	artifactSchemasFormat string
	outputFormat          string
	outPath               string
}

func compilePlanCommand(args []string, stderr io.Writer) (agentosplan.ExecutablePlan, error) {
	fs := newCompileFlagSet("validate", stderr)

	opts, err := parseCompileFlags(fs, args)
	if err != nil {
		return agentosplan.ExecutablePlan{}, err
	}

	return compilePlan(&opts)
}

func compilePlanDeltaCommand(args []string, stderr io.Writer) (agentosplan.ExecutablePlan, error) {
	fs := newDeltaFlagSet("validate-delta", stderr)

	opts, err := parseDeltaFlags(fs, args)
	if err != nil {
		return agentosplan.ExecutablePlan{}, err
	}

	return compilePlanDelta(&opts)
}

func newCompileFlagSet(name string, stderr io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.String("file", "", "RunPlan JSON/YAML file")
	fs.String("format", "", "RunPlan format: json or yaml")
	fs.String("capabilities", "", "capability catalog JSON/YAML file")
	fs.String("capabilities-format", "", "capability catalog format: json or yaml")
	fs.String("artifact-schemas", "", "artifact schema catalog JSON/YAML file")
	fs.String("artifact-schemas-format", "", "artifact schema catalog format: json or yaml")
	fs.String("out", "", "write compiled JSON to path instead of stdout")

	return fs
}

func newDeltaFlagSet(name string, stderr io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.String("base", "", "base RunPlan JSON/YAML file")
	fs.String("base-format", "", "base RunPlan format: json or yaml")
	fs.String("file", "", "PlanDelta JSON/YAML file")
	fs.String("format", "", "PlanDelta format: json or yaml")
	fs.String("capabilities", "", "capability catalog JSON/YAML file")
	fs.String("capabilities-format", "", "capability catalog format: json or yaml")
	fs.String("artifact-schemas", "", "artifact schema catalog JSON/YAML file")
	fs.String("artifact-schemas-format", "", "artifact schema catalog format: json or yaml")
	fs.Int("expansion-count", 0, "already-applied expansion count")
	fs.String("out", "", "write compiled JSON to path instead of stdout")

	return fs
}

func newServerlessExportFlagSet(name string, stderr io.Writer) *flag.FlagSet {
	fs := newCompileFlagSet(name, stderr)
	fs.String("out-format", "", "Serverless Workflow output format: json or yaml")

	return fs
}

func newServerlessImportFlagSet(name string, stderr io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.String("file", "", "Serverless Workflow JSON/YAML file")
	fs.String("format", "", "Serverless Workflow format: json or yaml")
	fs.String("capabilities", "", "capability catalog JSON/YAML file")
	fs.String("capabilities-format", "", "capability catalog format: json or yaml")
	fs.String("artifact-schemas", "", "artifact schema catalog JSON/YAML file")
	fs.String("artifact-schemas-format", "", "artifact schema catalog format: json or yaml")
	fs.String("out-format", "", "RunPlan output format: json or yaml")
	fs.String("out", "", "write imported RunPlan to path instead of stdout")

	return fs
}

func parseCompileFlags(fs *flag.FlagSet, args []string) (compileOptions, error) {
	if err := fs.Parse(args); err != nil {
		return compileOptions{}, err
	}

	opts := compileOptions{
		filePath:              fs.Lookup("file").Value.String(),
		format:                fs.Lookup("format").Value.String(),
		capabilitiesPath:      fs.Lookup("capabilities").Value.String(),
		capabilitiesFormat:    fs.Lookup("capabilities-format").Value.String(),
		artifactSchemasPath:   fs.Lookup("artifact-schemas").Value.String(),
		artifactSchemasFormat: fs.Lookup("artifact-schemas-format").Value.String(),
		outPath:               fs.Lookup("out").Value.String(),
	}
	if err := validatePlanInputFlags(opts.filePath, opts.format); err != nil {
		return compileOptions{}, err
	}

	if err := validateCatalogFormatFlags(
		opts.capabilitiesPath,
		opts.capabilitiesFormat,
		opts.artifactSchemasPath,
		opts.artifactSchemasFormat,
	); err != nil {
		return compileOptions{}, err
	}

	return opts, nil
}

func parseDeltaFlags(fs *flag.FlagSet, args []string) (deltaOptions, error) {
	if err := fs.Parse(args); err != nil {
		return deltaOptions{}, err
	}

	expansionCount, err := strconv.Atoi(fs.Lookup("expansion-count").Value.String())
	if err != nil {
		return deltaOptions{}, fmt.Errorf("expansion-count: %w", err)
	}

	opts := deltaOptions{
		basePath:              fs.Lookup("base").Value.String(),
		baseFormat:            fs.Lookup("base-format").Value.String(),
		filePath:              fs.Lookup("file").Value.String(),
		format:                fs.Lookup("format").Value.String(),
		capabilitiesPath:      fs.Lookup("capabilities").Value.String(),
		capabilitiesFormat:    fs.Lookup("capabilities-format").Value.String(),
		artifactSchemasPath:   fs.Lookup("artifact-schemas").Value.String(),
		artifactSchemasFormat: fs.Lookup("artifact-schemas-format").Value.String(),
		expansionCount:        expansionCount,
		outPath:               fs.Lookup("out").Value.String(),
	}
	if err := validateDeltaInputFlags(opts.basePath, opts.baseFormat, opts.filePath, opts.format); err != nil {
		return deltaOptions{}, err
	}

	if err := validateCatalogFormatFlags(
		opts.capabilitiesPath,
		opts.capabilitiesFormat,
		opts.artifactSchemasPath,
		opts.artifactSchemasFormat,
	); err != nil {
		return deltaOptions{}, err
	}

	if opts.expansionCount < 0 {
		return deltaOptions{}, errExpansionCountCannotBeNegative
	}

	return opts, nil
}

func parseServerlessExportFlags(fs *flag.FlagSet, args []string) (serverlessExportOptions, error) {
	compileOpts, err := parseCompileFlags(fs, args)
	if err != nil {
		return serverlessExportOptions{}, err
	}

	outputFormat := fs.Lookup("out-format").Value.String()
	if err := validateWireFormat(outputFormat); err != nil {
		return serverlessExportOptions{}, fmt.Errorf("out-format: %w", err)
	}

	return serverlessExportOptions{
		compileOptions: compileOpts,
		outputFormat:   outputFormat,
	}, nil
}

func parseServerlessImportFlags(fs *flag.FlagSet, args []string) (serverlessImportOptions, error) {
	if err := fs.Parse(args); err != nil {
		return serverlessImportOptions{}, err
	}

	opts := serverlessImportOptions{
		filePath:              fs.Lookup("file").Value.String(),
		format:                fs.Lookup("format").Value.String(),
		capabilitiesPath:      fs.Lookup("capabilities").Value.String(),
		capabilitiesFormat:    fs.Lookup("capabilities-format").Value.String(),
		artifactSchemasPath:   fs.Lookup("artifact-schemas").Value.String(),
		artifactSchemasFormat: fs.Lookup("artifact-schemas-format").Value.String(),
		outputFormat:          fs.Lookup("out-format").Value.String(),
		outPath:               fs.Lookup("out").Value.String(),
	}
	if err := validatePlanInputFlags(opts.filePath, opts.format); err != nil {
		return serverlessImportOptions{}, err
	}

	if err := validateWireFormat(opts.outputFormat); err != nil {
		return serverlessImportOptions{}, fmt.Errorf("out-format: %w", err)
	}

	if err := validateCatalogFormatFlags(
		opts.capabilitiesPath,
		opts.capabilitiesFormat,
		opts.artifactSchemasPath,
		opts.artifactSchemasFormat,
	); err != nil {
		return serverlessImportOptions{}, err
	}

	return opts, nil
}

func validatePlanInputFlags(filePath, format string) error {
	if filePath == "" {
		return errFileRequired
	}

	return validateWireFormat(format)
}

func validateDeltaInputFlags(basePath, baseFormat, filePath, format string) error {
	if basePath == "" {
		return errBaseRequired
	}

	if err := validatePlanInputFlags(filePath, format); err != nil {
		return err
	}

	if err := validateWireFormat(baseFormat); err != nil {
		return fmt.Errorf("base format: %w", err)
	}

	return nil
}

func validateCatalogFormatFlags(capabilitiesPath, capabilitiesFormat, artifactSchemasPath, artifactSchemasFormat string) error {
	if err := validateOptionalFormatFlag(
		capabilitiesPath,
		capabilitiesFormat,
		"capabilities format",
		errCapabilitiesFormatRequiresCapabilities,
	); err != nil {
		return err
	}

	return validateOptionalFormatFlag(
		artifactSchemasPath,
		artifactSchemasFormat,
		"artifact-schemas format",
		errArtifactSchemasFormatRequiresSchemas,
	)
}

func validateOptionalFormatFlag(path, format, label string, missingPathErr error) error {
	if path == "" {
		if format != "" {
			return missingPathErr
		}

		return nil
	}

	if err := validateWireFormat(format); err != nil {
		return fmt.Errorf("%s: %w", label, err)
	}

	return nil
}
