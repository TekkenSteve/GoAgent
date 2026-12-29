package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosplan"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosplan/serverlessworkflow"
	"sigs.k8s.io/yaml"
)

func compilePlan(opts *compileOptions) (agentosplan.ExecutablePlan, error) {
	plan, _, err := compilePlanWithValidator(opts)

	return plan, err
}

func compilePlanWithValidator(opts *compileOptions) (agentosplan.ExecutablePlan, agentosplan.Validator, error) {
	data, err := readInputFile(opts.filePath)
	if err != nil {
		return agentosplan.ExecutablePlan{}, agentosplan.Validator{}, err
	}

	validator, err := newRunPlanValidator(opts.capabilitiesPath, opts.capabilitiesFormat, opts.artifactSchemasPath, opts.artifactSchemasFormat)
	if err != nil {
		return agentosplan.ExecutablePlan{}, agentosplan.Validator{}, err
	}

	runPlanCompiler := agentosplan.RunPlanCompiler{
		Validator: validator,
	}

	var plan agentosplan.ExecutablePlan

	switch opts.format {
	case JSON:
		plan, err = runPlanCompiler.CompileJSON(context.Background(), data)
	case YAML:
		plan, err = runPlanCompiler.CompileYAML(context.Background(), data)
	default:
		err = fmt.Errorf("%w: %q", errInvalidFormat, opts.format)
	}

	if err != nil {
		return agentosplan.ExecutablePlan{}, agentosplan.Validator{}, err
	}

	return plan, validator, nil
}

func compilePlanDelta(opts *deltaOptions) (agentosplan.ExecutablePlan, error) {
	basePlan, err := compilePlan(&compileOptions{
		filePath:              opts.basePath,
		format:                opts.baseFormat,
		capabilitiesPath:      opts.capabilitiesPath,
		capabilitiesFormat:    opts.capabilitiesFormat,
		artifactSchemasPath:   opts.artifactSchemasPath,
		artifactSchemasFormat: opts.artifactSchemasFormat,
	})
	if err != nil {
		return agentosplan.ExecutablePlan{}, fmt.Errorf("base plan: %w", err)
	}

	data, err := readInputFile(opts.filePath)
	if err != nil {
		return agentosplan.ExecutablePlan{}, err
	}

	validator, err := newRunPlanValidator(opts.capabilitiesPath, opts.capabilitiesFormat, opts.artifactSchemasPath, opts.artifactSchemasFormat)
	if err != nil {
		return agentosplan.ExecutablePlan{}, err
	}

	runPlanCompiler := agentosplan.RunPlanCompiler{
		Validator: validator,
	}

	var plan agentosplan.ExecutablePlan

	expansionCount32, err := checkedInt32("expansion count", opts.expansionCount)
	if err != nil {
		return agentosplan.ExecutablePlan{}, err
	}

	switch opts.format {
	case JSON:
		_, plan, err = runPlanCompiler.CompileDeltaJSON(context.Background(), &basePlan.Spec, data, expansionCount32)
	case YAML:
		_, plan, err = runPlanCompiler.CompileDeltaYAML(context.Background(), &basePlan.Spec, data, expansionCount32)
	default:
		err = fmt.Errorf("%w: %q", errInvalidFormat, opts.format)
	}

	if err != nil {
		return agentosplan.ExecutablePlan{}, err
	}

	return plan, nil
}

func exportServerless(opts *serverlessExportOptions) (serverlessworkflow.Workflow, error) {
	plan, validator, err := compilePlanWithValidator(&opts.compileOptions)
	if err != nil {
		return serverlessworkflow.Workflow{}, err
	}

	adapter := serverlessworkflow.Adapter{Validator: validator}

	return adapter.Export(context.Background(), &plan.Spec)
}

func importServerless(opts *serverlessImportOptions) (agentosplan.ExecutablePlan, error) {
	data, err := readInputFile(opts.filePath)
	if err != nil {
		return agentosplan.ExecutablePlan{}, err
	}

	workflow, err := decodeServerlessWorkflow(opts.format, data)
	if err != nil {
		return agentosplan.ExecutablePlan{}, err
	}

	validator, err := newRunPlanValidator(opts.capabilitiesPath, opts.capabilitiesFormat, opts.artifactSchemasPath, opts.artifactSchemasFormat)
	if err != nil {
		return agentosplan.ExecutablePlan{}, err
	}

	adapter := serverlessworkflow.Adapter{Validator: validator}

	spec, err := adapter.Import(context.Background(), &workflow)
	if err != nil {
		return agentosplan.ExecutablePlan{}, err
	}

	return validator.Validate(context.Background(), &spec)
}

func newRunPlanValidator(capabilitiesPath, capabilitiesFormat, artifactSchemasPath, artifactSchemasFormat string) (agentosplan.Validator, error) {
	compiler, err := agentosplan.NewCELCompiler()
	if err != nil {
		return agentosplan.Validator{}, err
	}

	catalog, err := loadCapabilityCatalog(capabilitiesPath, capabilitiesFormat)
	if err != nil {
		return agentosplan.Validator{}, err
	}

	artifactSchemas, err := loadArtifactSchemaCatalog(artifactSchemasPath, artifactSchemasFormat)
	if err != nil {
		return agentosplan.Validator{}, err
	}

	return agentosplan.Validator{
		Expressions:     compiler,
		Capabilities:    catalog,
		ArtifactSchemas: artifactSchemas,
	}, nil
}

func loadCapabilityCatalog(path, format string) (agentosplan.CapabilityCatalog, error) {
	if path == "" {
		return nil, nil
	}

	data, err := readInputFile(path)
	if err != nil {
		return nil, err
	}

	var catalogFile agentos.CapabilityCatalogSpec
	if err := decodeWire(format, data, &catalogFile); err != nil {
		return nil, err
	}

	return agentosplan.NewStaticCapabilityCatalog(catalogFile.Capabilities)
}

func loadArtifactSchemaCatalog(path, format string) (agentosplan.ArtifactSchemaCatalog, error) {
	if path == "" {
		return nil, nil
	}

	data, err := readInputFile(path)
	if err != nil {
		return nil, err
	}

	var catalogFile agentos.ArtifactSchemaCatalogSpec
	if err := decodeWire(format, data, &catalogFile); err != nil {
		return nil, err
	}

	return agentosplan.NewStaticArtifactSchemaCatalog(catalogFile.ArtifactSchemas)
}

func encodeServerlessWorkflow(format string, workflow *serverlessworkflow.Workflow) ([]byte, error) {
	switch format {
	case JSON:
		payload, err := serverlessworkflow.MarshalJSON(workflow)
		if err != nil {
			return nil, err
		}

		return append(payload, '\n'), nil
	case YAML:
		return serverlessworkflow.MarshalYAML(workflow)
	default:
		return nil, fmt.Errorf("%w: %q", errInvalidFormat, format)
	}
}

func decodeServerlessWorkflow(format string, data []byte) (serverlessworkflow.Workflow, error) {
	switch format {
	case JSON:
		return serverlessworkflow.UnmarshalJSON(data)
	case YAML:
		return serverlessworkflow.UnmarshalYAML(data)
	default:
		return serverlessworkflow.Workflow{}, fmt.Errorf("%w: %q", errInvalidFormat, format)
	}
}

func encodeWire(format string, value any) ([]byte, error) {
	switch format {
	case JSON:
		payload, err := json.MarshalIndent(value, "", "  ")
		if err != nil {
			return nil, err
		}

		return append(payload, '\n'), nil
	case YAML:
		payload, err := json.MarshalIndent(value, "", "  ")
		if err != nil {
			return nil, err
		}

		return yaml.JSONToYAML(payload)
	default:
		return nil, fmt.Errorf("%w: %q", errInvalidFormat, format)
	}
}

func decodeWire(format string, data []byte, target any) error {
	switch format {
	case JSON:
		return decodeWireJSONTarget(data, target)
	case YAML:
		return decodeWireYAMLTarget(data, target)
	default:
		return fmt.Errorf("%w: %q", errInvalidFormat, format)
	}
}

func decodeWireJSONTarget(data []byte, target any) error {
	switch value := target.(type) {
	case *agentos.CapabilityCatalogSpec:
		decoded, err := agentosplan.DecodeWireJSON[agentos.CapabilityCatalogSpec](data)
		if err != nil {
			return err
		}

		*value = decoded

		return nil
	case *agentos.ArtifactSchemaCatalogSpec:
		decoded, err := agentosplan.DecodeWireJSON[agentos.ArtifactSchemaCatalogSpec](data)
		if err != nil {
			return err
		}

		*value = decoded

		return nil
	default:
		return fmt.Errorf("%w: %T", errInvalidDecodeTarget, target)
	}
}

func decodeWireYAMLTarget(data []byte, target any) error {
	switch value := target.(type) {
	case *agentos.CapabilityCatalogSpec:
		decoded, err := agentosplan.DecodeWireYAML[agentos.CapabilityCatalogSpec](data)
		if err != nil {
			return err
		}

		*value = decoded

		return nil
	case *agentos.ArtifactSchemaCatalogSpec:
		decoded, err := agentosplan.DecodeWireYAML[agentos.ArtifactSchemaCatalogSpec](data)
		if err != nil {
			return err
		}

		*value = decoded

		return nil
	default:
		return fmt.Errorf("%w: %T", errInvalidDecodeTarget, target)
	}
}

func validateWireFormat(format string) error {
	switch format {
	case JSON, YAML:
		return nil
	default:
		return fmt.Errorf("%w: format must be json or yaml, got %q", errInvalidFormat, format)
	}
}

func writeOutput(path string, data []byte, stdout io.Writer) error {
	if path == "" {
		_, err := stdout.Write(data)

		return err
	}

	target, err := parseFileTarget(path)
	if err != nil {
		return err
	}

	return writeRootedFile(target, data)
}

func readInputFile(path string) (data []byte, err error) {
	target, err := parseFileTarget(path)
	if err != nil {
		return nil, err
	}

	root, err := os.OpenRoot(target.dir)
	if err != nil {
		return nil, err
	}

	defer func() {
		if closeErr := root.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()

	file, err := root.Open(target.name)
	if err != nil {
		return nil, err
	}

	defer func() {
		if closeErr := file.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()

	return io.ReadAll(file)
}

type fileTarget struct {
	dir  string
	name string
}

func parseFileTarget(path string) (fileTarget, error) {
	cleanPath := filepath.Clean(path)
	name := filepath.Base(cleanPath)

	if name == "." || name == string(filepath.Separator) {
		return fileTarget{}, fmt.Errorf("%w: %q", errInvalidFilePath, path)
	}

	return fileTarget{
		dir:  filepath.Dir(cleanPath),
		name: name,
	}, nil
}

func writeRootedFile(target fileTarget, data []byte) (err error) {
	if err := os.MkdirAll(target.dir, dirPerm); err != nil {
		return err
	}

	root, err := os.OpenRoot(target.dir)
	if err != nil {
		return err
	}

	defer func() {
		if closeErr := root.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()

	file, err := root.OpenFile(target.name, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, filePerm)
	if err != nil {
		return err
	}

	defer func() {
		if closeErr := file.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()

	_, err = file.Write(data)

	return err
}

func checkedInt32(name string, value int) (int32, error) {
	if value < 0 {
		return 0, fmt.Errorf("%w: %s %d", errExpansionCountCannotBeNegative, name, value)
	}

	if value > math.MaxInt32 {
		return 0, fmt.Errorf("%w: %s %d exceeds max int32", errExpansionCountCannotBeNegative, name, value)
	}

	return int32(value), nil
}
