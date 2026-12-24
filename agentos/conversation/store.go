package conversation

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	"github.com/TekkenSteve/GoAgent/agentos/conversation/internal/convsql"
	"github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func prepareStartSpec(spec *agentos.StartConversationRunSpec) (agentos.StartConversationRunSpec, error) {
	if spec == nil {
		return agentos.StartConversationRunSpec{}, fmt.Errorf("%w: start spec is required", ErrInvalidConversation)
	}

	prepared := *spec
	normalizeStartSpec(&prepared)

	if err := validateStartSpec(&prepared); err != nil {
		return agentos.StartConversationRunSpec{}, err
	}

	return prepared, nil
}

func normalizeStartSpec(prepared *agentos.StartConversationRunSpec) {
	prepared.RunID = strings.TrimSpace(prepared.RunID)
	prepared.ThreadID = strings.TrimSpace(prepared.ThreadID)
	prepared.ProcessID = strings.TrimSpace(prepared.ProcessID)
	prepared.AccountID = strings.TrimSpace(prepared.AccountID)
	prepared.ProjectID = strings.TrimSpace(prepared.ProjectID)
	prepared.MessageID = strings.TrimSpace(prepared.MessageID)

	prepared.IdempotencyKey = strings.TrimSpace(prepared.IdempotencyKey)
	if prepared.RunID == "" {
		prepared.RunID = uuid.NewString()
	}

	if prepared.MessageID == "" {
		prepared.MessageID = uuid.NewString()
	}

	if prepared.RequestedAt.IsZero() {
		prepared.RequestedAt = time.Now().UTC()
	} else {
		prepared.RequestedAt = prepared.RequestedAt.UTC()
	}

	if prepared.Attachments == nil {
		prepared.Attachments = []agentos.Attachment{}
	}

	if prepared.MessageMetadata == nil {
		prepared.MessageMetadata = map[string]any{}
	}

	if prepared.RunMetadata == nil {
		prepared.RunMetadata = map[string]any{}
	}

	if prepared.Resume != nil {
		resume := *prepared.Resume
		resume.InterruptID = strings.TrimSpace(resume.InterruptID)
		prepared.Resume = &resume
	}
}

func validateStartSpec(prepared *agentos.StartConversationRunSpec) error {
	if prepared.ThreadID == "" || prepared.AccountID == "" || prepared.ProjectID == "" || prepared.IdempotencyKey == "" {
		return fmt.Errorf("%w: thread, tenant, and idempotency key are required", ErrInvalidConversation)
	}

	if strings.TrimSpace(prepared.UserMessage) == "" && len(prepared.Attachments) == 0 {
		return fmt.Errorf("%w: user message or attachment is required", ErrInvalidConversation)
	}

	if prepared.Resume != nil && prepared.Resume.InterruptID == "" {
		return fmt.Errorf("%w: resume interrupt ID is required", ErrInvalidConversation)
	}

	return nil
}

func prepareExternalEvent(event *agentos.ExternalConversationEvent) (agentos.ExternalConversationEvent, error) {
	if event == nil {
		return agentos.ExternalConversationEvent{}, fmt.Errorf("%w: event is required", ErrInvalidConversation)
	}

	prepared := *event
	prepared.ThreadID = strings.TrimSpace(prepared.ThreadID)
	prepared.RunID = strings.TrimSpace(prepared.RunID)
	prepared.ProcessID = strings.TrimSpace(prepared.ProcessID)
	prepared.AccountID = strings.TrimSpace(prepared.AccountID)
	prepared.ProjectID = strings.TrimSpace(prepared.ProjectID)
	prepared.SourceEventID = strings.TrimSpace(prepared.SourceEventID)

	prepared.EventType = core.EventType(strings.TrimSpace(string(prepared.EventType)))

	if prepared.OccurredAt.IsZero() {
		prepared.OccurredAt = time.Now().UTC()
	} else {
		prepared.OccurredAt = prepared.OccurredAt.UTC()
	}

	if prepared.Payload == nil {
		prepared.Payload = map[string]any{}
	}

	if err := validateExternalConversationEvent(&prepared); err != nil {
		return agentos.ExternalConversationEvent{}, err
	}

	return prepared, nil
}

func validateExternalConversationEvent(event *agentos.ExternalConversationEvent) error {
	if event.ThreadID == "" || event.RunID == "" || event.AccountID == "" || event.ProjectID == "" || event.SourceEventID == "" || event.EventType == "" {
		return fmt.Errorf("%w: event identity, tenant, and type are required", ErrInvalidConversation)
	}

	if event.SourceSequence <= 0 {
		return fmt.Errorf("%w: source sequence must be positive", ErrInvalidConversation)
	}

	return nil
}

func validateScope(threadID, accountID, projectID string) error {
	if strings.TrimSpace(threadID) == "" || strings.TrimSpace(accountID) == "" || strings.TrimSpace(projectID) == "" {
		return fmt.Errorf("%w: thread and tenant scope are required", ErrInvalidConversation)
	}

	return nil
}

func ensureThread(ctx context.Context, tx pgx.Tx, threadID, accountID, projectID string, now time.Time) error {
	q := convsql.New(tx)

	row, err := q.LockThreadForUpdate(ctx, threadID)
	if errors.Is(err, pgx.ErrNoRows) {
		if insertErr := q.InsertThread(ctx, convsql.InsertThreadParams{
			ThreadID:  threadID,
			AccountID: accountID,
			ProjectID: projectID,
			CreatedAt: now,
		}); insertErr != nil {
			return fmt.Errorf("agentos conversation: insert thread: %w", insertErr)
		}

		return nil
	}

	if err != nil {
		return fmt.Errorf("agentos conversation: lock thread: %w", err)
	}

	if row.AccountID != accountID || row.ProjectID != projectID {
		return ErrTenantMismatch
	}

	return nil
}

func validateResume(ctx context.Context, tx pgx.Tx, spec *agentos.StartConversationRunSpec) error {
	interruptJSON, err := convsql.New(tx).GetPendingInterrupt(ctx, spec.ThreadID)
	if errors.Is(err, pgx.ErrNoRows) {
		if spec.Resume != nil {
			return ErrInterruptMismatch
		}

		return nil
	}

	if err != nil {
		return fmt.Errorf("agentos conversation: read interrupt: %w", err)
	}

	var interrupt agentos.ConversationInterrupt
	if err := json.Unmarshal(interruptJSON, &interrupt); err != nil {
		return fmt.Errorf("agentos conversation: decode interrupt: %w", err)
	}

	if spec.Resume == nil {
		return ErrInterruptRequired
	}

	if interrupt.InterruptID != spec.Resume.InterruptID {
		return ErrInterruptMismatch
	}

	return nil
}

func getRunByIdempotency(ctx context.Context, tx pgx.Tx, threadID, key string) (agentos.ConversationRun, bool, error) {
	row, err := convsql.New(tx).GetRunByIdempotency(ctx, convsql.GetRunByIdempotencyParams{
		ThreadID:       threadID,
		IdempotencyKey: key,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return agentos.ConversationRun{}, false, nil
	}

	if err != nil {
		return agentos.ConversationRun{}, false, fmt.Errorf("agentos conversation: read idempotent run: %w", err)
	}

	return toConversationRun(
		row.RunID, row.ThreadID, row.ProcessID, row.AccountID, row.ProjectID,
		row.Status, row.Outcome, row.Interrupt, row.ErrorCode, row.ErrorMessage,
		row.CreatedAt, row.StartedAt, row.CompletedAt,
	), true, nil
}

func lockRun(ctx context.Context, tx pgx.Tx, runID string) (agentos.ConversationRun, int64, error) {
	row, err := convsql.New(tx).LockRunForUpdate(ctx, runID)
	if errors.Is(err, pgx.ErrNoRows) {
		return agentos.ConversationRun{}, 0, ErrRunNotFound
	}

	if err != nil {
		return agentos.ConversationRun{}, 0, fmt.Errorf("agentos conversation: lock run: %w", err)
	}

	run := toConversationRun(
		row.RunID, row.ThreadID, row.ProcessID, row.AccountID, row.ProjectID,
		row.Status, row.Outcome, row.Interrupt, row.ErrorCode, row.ErrorMessage,
		row.CreatedAt, row.StartedAt, row.CompletedAt,
	)

	return run, row.LastSourceSequence, nil
}

func toConversationRun(
	runID, threadID, processID, accountID, projectID string,
	status, outcome string,
	interruptJSON []byte,
	errorCode, errorMessage string,
	createdAt time.Time,
	startedAt, completedAt *time.Time,
) agentos.ConversationRun {
	run := agentos.ConversationRun{
		RunID:     runID,
		ThreadID:  threadID,
		ProcessID: processID,
		AccountID: accountID,
		ProjectID: projectID,
		Status:    status,
		Outcome:   outcome,
		ErrorCode: errorCode,
		Error:     errorMessage,
		CreatedAt: createdAt,
	}

	finishRunScan(&run, interruptJSON, startedAt, completedAt)

	return run
}

func finishRunScan(run *agentos.ConversationRun, interruptJSON []byte, startedAt, completedAt *time.Time) {
	if len(interruptJSON) > 0 && string(interruptJSON) != "null" {
		var interrupt agentos.ConversationInterrupt
		if json.Unmarshal(interruptJSON, &interrupt) == nil {
			run.Interrupt = &interrupt
		}
	}

	if startedAt != nil {
		run.StartedAt = *startedAt
	}

	if completedAt != nil {
		run.CompletedAt = *completedAt
	}
}
