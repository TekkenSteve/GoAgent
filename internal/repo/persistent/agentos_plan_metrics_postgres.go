package persistent

import (
	"context"
	"encoding/json"
	"fmt"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/TekkenSteve/GoAgent/internal/repo/persistent/sqlcgen"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosplan"
)

// GetPlanMetricCheckpoint loads the metrics checkpoint stored by an exporter for a plan.
func (r *AgentOSPlanRepo) GetPlanMetricCheckpoint(ctx context.Context, exporterID string, ref agentos.PlanRef) (agentosplan.PlanMetricCheckpoint, bool, error) {
	if exporterID == "" {
		return agentosplan.PlanMetricCheckpoint{}, false, fmt.Errorf("%w: metrics exporter id is required", agentoscore.ErrInvalidRunPlan)
	}

	if err := agentosplan.ValidatePlanRef(ref); err != nil {
		return agentosplan.PlanMetricCheckpoint{}, false, err
	}

	row, err := r.queries.GetPlanMetricCheckpoint(ctx, sqlcgen.GetPlanMetricCheckpointParams{
		ExporterID: exporterID,
		PlanID:     ref.PlanID,
		AccountID:  ref.AccountID,
		ProjectID:  ref.ProjectID,
	})
	if missingRow(err) {
		return agentosplan.PlanMetricCheckpoint{}, false, nil
	}

	if err != nil {
		return agentosplan.PlanMetricCheckpoint{}, false, fmt.Errorf("AgentOSPlanRepo - GetPlanMetricCheckpoint - query: %w", err)
	}

	checkpoint := agentosplan.PlanMetricCheckpoint{
		ExporterID: row.ExporterID,
		PlanID:     row.PlanID,
		AccountID:  row.AccountID,
		ProjectID:  row.ProjectID,
		Sequence:   row.Sequence,
		UpdatedAt:  row.UpdatedAt,
	}

	if len(row.ProjectionJson) > 0 {
		if err := json.Unmarshal(row.ProjectionJson, &checkpoint.Projection); err != nil {
			return agentosplan.PlanMetricCheckpoint{}, false, fmt.Errorf("AgentOSPlanRepo - GetPlanMetricCheckpoint - decode projection: %w", err)
		}
	}

	if err := agentosplan.ValidatePlanMetricCheckpointRef(&checkpoint, exporterID, ref); err != nil {
		return agentosplan.PlanMetricCheckpoint{}, false, err
	}

	return checkpoint, true, nil
}

// SavePlanMetricCheckpoint upserts a metrics checkpoint for a plan, rejecting backward sequence moves.
func (r *AgentOSPlanRepo) SavePlanMetricCheckpoint(ctx context.Context, checkpoint *agentosplan.PlanMetricCheckpoint) error {
	ref := agentos.PlanRef{
		PlanID:    checkpoint.PlanID,
		AccountID: checkpoint.AccountID,
		ProjectID: checkpoint.ProjectID,
	}
	if err := agentosplan.ValidatePlanMetricCheckpointRef(checkpoint, checkpoint.ExporterID, ref); err != nil {
		return err
	}

	scope, exists, err := planTenantScopeByPlanID(ctx, r.queries, checkpoint.PlanID)
	if err != nil {
		return err
	}

	if !exists {
		return fmt.Errorf("%w: %s", agentoscore.ErrPlanRouteNotFound, checkpoint.PlanID)
	}

	if scope.AccountID != checkpoint.AccountID || scope.ProjectID != checkpoint.ProjectID {
		return fmt.Errorf("%w: %s", agentoscore.ErrPlanRouteNotFound, checkpoint.PlanID)
	}

	projectionJSON, err := json.Marshal(checkpoint.Projection)
	if err != nil {
		return fmt.Errorf("AgentOSPlanRepo - SavePlanMetricCheckpoint - marshal projection: %w", err)
	}

	updated, err := r.queries.SavePlanMetricCheckpoint(ctx, sqlcgen.SavePlanMetricCheckpointParams{
		ExporterID:     checkpoint.ExporterID,
		PlanID:         checkpoint.PlanID,
		AccountID:      checkpoint.AccountID,
		ProjectID:      checkpoint.ProjectID,
		Sequence:       checkpoint.Sequence,
		ProjectionJson: projectionJSON,
	})
	if err != nil {
		return fmt.Errorf("AgentOSPlanRepo - SavePlanMetricCheckpoint - upsert: %w", err)
	}

	if updated == 0 {
		return fmt.Errorf("%w: metrics checkpoint sequence moved backward for plan %q", agentoscore.ErrInvalidRunPlan, checkpoint.PlanID)
	}

	return nil
}

// RecordPlanMetric persists a plan metric sample idempotently.
func (r *AgentOSPlanRepo) RecordPlanMetric(ctx context.Context, sample *agentosplan.PlanMetricSample) error {
	normalized := agentosplan.NormalizePlanMetricSample(sample)

	sample = &normalized
	if err := agentosplan.ValidatePlanMetricSample(sample); err != nil {
		return err
	}

	scope, exists, err := planTenantScopeByPlanID(ctx, r.queries, sample.PlanID)
	if err != nil {
		return err
	}

	if err := validatePlanMetricScope(sample, scope, exists); err != nil {
		return err
	}

	labelsJSON, err := json.Marshal(planMetricLabelsForStorage(sample.Labels))
	if err != nil {
		return fmt.Errorf("AgentOSPlanRepo - RecordPlanMetric - marshal labels: %w", err)
	}

	inserted, err := r.queries.RecordPlanMetric(ctx, sqlcgen.RecordPlanMetricParams{
		MetricName:      string(sample.Name),
		PlanID:          sample.PlanID,
		AccountID:       sample.AccountID,
		ProjectID:       sample.ProjectID,
		NodeID:          sample.NodeID,
		RunID:           sample.RunID,
		EventID:         sample.EventID,
		Sequence:        sample.Sequence,
		Value:           sample.Value,
		Unit:            sample.Unit,
		LabelsJson:      labelsJSON,
		SampleTimestamp: sample.Timestamp,
	})
	if err != nil {
		return fmt.Errorf("AgentOSPlanRepo - RecordPlanMetric - insert: %w", err)
	}

	if inserted == 1 {
		return nil
	}

	return r.validateMetricSampleConflict(ctx, sample)
}

func validatePlanMetricScope(sample *agentosplan.PlanMetricSample, scope planTenantScope, exists bool) error {
	if !exists {
		return fmt.Errorf("%w: %s", agentoscore.ErrPlanRouteNotFound, sample.PlanID)
	}

	if scope.AccountID != sample.AccountID || scope.ProjectID != sample.ProjectID {
		return fmt.Errorf("%w: %s", agentoscore.ErrPlanRouteNotFound, sample.PlanID)
	}

	return nil
}

func (r *AgentOSPlanRepo) validateMetricSampleConflict(ctx context.Context, sample *agentosplan.PlanMetricSample) error {
	key := sample.Key()

	existing, exists, err := r.planMetricSampleByKey(ctx, &key)
	if err != nil {
		return err
	}

	if !exists {
		return fmt.Errorf("%w: metric sample identity conflict for plan %q event %q", agentoscore.ErrInvalidRunPlan, sample.PlanID, sample.EventID)
	}

	return agentosplan.ValidatePlanMetricSampleIdempotency(&existing, sample)
}

func (r *AgentOSPlanRepo) planMetricSampleByKey(ctx context.Context, key *agentosplan.PlanMetricSampleKey) (agentosplan.PlanMetricSample, bool, error) {
	row, err := r.queries.GetPlanMetricSampleByKey(ctx, sqlcgen.GetPlanMetricSampleByKeyParams{
		MetricName: string(key.Name),
		PlanID:     key.PlanID,
		NodeID:     key.NodeID,
		RunID:      key.RunID,
		EventID:    key.EventID,
		Sequence:   key.Sequence,
	})
	if missingRow(err) {
		return agentosplan.PlanMetricSample{}, false, nil
	}

	if err != nil {
		return agentosplan.PlanMetricSample{}, false, fmt.Errorf("AgentOSPlanRepo - planMetricSampleByKey - query: %w", err)
	}

	sample := agentosplan.PlanMetricSample{
		Name:      agentosplan.PlanMetricName(row.MetricName),
		PlanID:    row.PlanID,
		AccountID: row.AccountID,
		ProjectID: row.ProjectID,
		NodeID:    row.NodeID,
		RunID:     row.RunID,
		EventID:   row.EventID,
		Sequence:  row.Sequence,
		Value:     row.Value,
		Unit:      row.Unit,
		Timestamp: row.SampleTimestamp,
	}

	if len(row.LabelsJson) > 0 {
		if err := json.Unmarshal(row.LabelsJson, &sample.Labels); err != nil {
			return agentosplan.PlanMetricSample{}, false, fmt.Errorf("AgentOSPlanRepo - planMetricSampleByKey - decode labels: %w", err)
		}
	}

	return sample, true, nil
}

func planMetricLabelsForStorage(labels map[string]string) map[string]string {
	if len(labels) == 0 {
		return map[string]string{}
	}

	return labels
}
