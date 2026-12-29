package conversation

import (
	"context"
	"errors"
	"fmt"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	"github.com/TekkenSteve/GoAgent/agentos/conversation/internal/convsql"
	"github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/jackc/pgx/v5"
)

func applyEventProjection(ctx context.Context, tx pgx.Tx, run *agentos.ConversationRun, event *agentos.ExternalConversationEvent) error {
	q := convsql.New(tx)

	if event.EventType == agentos.ConversationEventRunStarted {
		if err := requireRunStatus(run, event, agentos.ConversationRunPending); err != nil {
			return err
		}

		startedAt := event.OccurredAt

		err := q.MarkRunRunning(ctx, convsql.MarkRunRunningParams{
			RunID:     run.RunID,
			StartedAt: &startedAt,
		})
		if isUniqueViolation(err) {
			// idx_agentos_conversation_runs_running: another run on this thread
			// is already streaming. Admission let both rows in; the stream is
			// the scarce resource, so the collision surfaces here.
			return ErrRunAlreadyActive
		}

		return wrapProjectionError(err)
	}

	if event.EventType == agentos.ConversationEventRunError {
		if run.Status != agentos.ConversationRunPending && run.Status != agentos.ConversationRunRunning {
			return transitionError(run.Status, string(event.EventType))
		}

		completedAt := event.OccurredAt
		err := q.MarkRunError(ctx, convsql.MarkRunErrorParams{
			RunID:        run.RunID,
			ErrorCode:    stringPayload(event.Payload, "code"),
			ErrorMessage: stringPayload(event.Payload, "message"),
			CompletedAt:  &completedAt,
		})

		return wrapProjectionError(err)
	}

	handlers := map[core.EventType]func(context.Context, pgx.Tx, *agentos.ConversationRun, *agentos.ExternalConversationEvent) error{
		agentos.ConversationEventTextMessageStart:   startMessage,
		agentos.ConversationEventTextMessageContent: appendMessageContent,
		agentos.ConversationEventTextMessageEnd:     endMessage,
		agentos.ConversationEventRunFinished:        finishRun,
	}

	handler, projected := handlers[event.EventType]
	if !projected {
		return nil
	}

	if err := requireRunStatus(run, event, agentos.ConversationRunRunning); err != nil {
		return err
	}

	return handler(ctx, tx, run, event)
}

func requireRunStatus(run *agentos.ConversationRun, event *agentos.ExternalConversationEvent, status string) error {
	if run.Status != status {
		return transitionError(run.Status, string(event.EventType))
	}

	return nil
}

// lookupMessage reads a message row by id: the run that owns it, its thread,
// and its lifecycle status. Message ids are unique across the store, so the
// thread tells a replay apart from a cross-thread collision.
func lookupMessage(ctx context.Context, tx pgx.Tx, messageID string) (ownerRunID, threadID, status string, found bool, err error) {
	row, err := convsql.New(tx).LookupMessageOwner(ctx, messageID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", "", false, nil
	}

	if err != nil {
		return "", "", "", false, fmt.Errorf("agentos conversation: read message: %w", err)
	}

	return row.RunID, row.ThreadID, row.Status, true, nil
}

// replayedMessage reports whether the event addresses a message another run of
// the same thread owns. LangGraph re-emits a resumed thread's messages with
// their original ids, so a replay is a normal delivery the record applies
// idempotently — the message is already durable history.
func replayedMessage(
	ctx context.Context,
	tx pgx.Tx,
	run *agentos.ConversationRun,
	messageID string,
) (ownerStatus string, isReplay bool, err error) {
	ownerRunID, threadID, status, found, err := lookupMessage(ctx, tx, messageID)
	if err != nil || !found {
		return "", false, err
	}

	if threadID != run.ThreadID || ownerRunID == run.RunID {
		return "", false, nil
	}

	return status, true, nil
}

func startMessage(ctx context.Context, tx pgx.Tx, run *agentos.ConversationRun, event *agentos.ExternalConversationEvent) error {
	messageID := stringPayload(event.Payload, "message_id")

	role := stringPayload(event.Payload, "role")
	if messageID == "" || (role != "assistant" && role != "system" && role != "tool") {
		return fmt.Errorf("%w: message start requires ID and valid role", ErrInvalidConversation)
	}

	metadata, err := marshalJSON(mapPayload(event.Payload, "metadata"))
	if err != nil {
		return fmt.Errorf("%w: message metadata", ErrInvalidConversation)
	}

	rowsAffected, err := convsql.New(tx).InsertStreamingMessage(ctx, convsql.InsertStreamingMessageParams{
		MessageID: messageID,
		ThreadID:  run.ThreadID,
		AccountID: run.AccountID,
		RunID:     run.RunID,
		ProcessID: run.ProcessID,
		Role:      role,
		Metadata:  metadata,
		CreatedAt: event.OccurredAt,
	})
	if err != nil {
		return wrapProjectionError(err)
	}

	if rowsAffected == 1 {
		return nil
	}

	// The id is taken: a replay of an earlier run's message is idempotent, a
	// second start inside one run is the anomaly this guard exists for.
	if _, replayed, err := replayedMessage(ctx, tx, run, messageID); err != nil {
		return err
	} else if replayed {
		return nil
	}

	return fmt.Errorf("%w: duplicate message start", ErrInvalidTransition)
}

func appendMessageContent(ctx context.Context, tx pgx.Tx, run *agentos.ConversationRun, event *agentos.ExternalConversationEvent) error {
	messageID := stringPayload(event.Payload, "message_id")

	delta := stringPayload(event.Payload, "delta")
	if messageID == "" || delta == "" {
		return fmt.Errorf("%w: message content requires ID and delta", ErrInvalidConversation)
	}

	rowsAffected, err := convsql.New(tx).AppendMessageContent(ctx, convsql.AppendMessageContentParams{
		MessageID: messageID,
		Content:   delta,
		RunID:     run.RunID,
	})
	if err != nil {
		return wrapProjectionError(err)
	}

	if rowsAffected != 1 {
		// A message owned by an earlier run of this thread is being replayed;
		// its final content arrives with the replay's end event.
		if _, replayed, err := replayedMessage(ctx, tx, run, messageID); err != nil {
			return err
		} else if replayed {
			return nil
		}

		return fmt.Errorf("%w: message content without active message", ErrInvalidTransition)
	}

	return nil
}

func endMessage(ctx context.Context, tx pgx.Tx, run *agentos.ConversationRun, event *agentos.ExternalConversationEvent) error {
	messageID := stringPayload(event.Payload, "message_id")
	if messageID == "" {
		return fmt.Errorf("%w: message end requires ID", ErrInvalidConversation)
	}

	q := convsql.New(tx)
	completedAt := event.OccurredAt
	content, hasContent := event.Payload["content"].(string)

	var (
		rowsAffected int64
		err          error
	)

	if hasContent {
		rowsAffected, err = q.CompleteMessageWithContent(ctx, convsql.CompleteMessageWithContentParams{
			MessageID:   messageID,
			Content:     content,
			CompletedAt: &completedAt,
			RunID:       run.RunID,
		})
	} else {
		rowsAffected, err = q.CompleteMessage(ctx, convsql.CompleteMessageParams{
			MessageID:   messageID,
			CompletedAt: &completedAt,
			RunID:       run.RunID,
		})
	}

	if err != nil {
		return wrapProjectionError(err)
	}

	if rowsAffected != 1 {
		status, replayed, err := replayedMessage(ctx, tx, run, messageID)
		if err != nil {
			return err
		}

		if replayed {
			// The replay closes a message a superseded run left streaming, so a
			// canceled turn leaves no half-open row; an already completed
			// message needs nothing.
			return completeReplayedMessage(ctx, tx, event, messageID, status)
		}

		return fmt.Errorf("%w: message end without active message", ErrInvalidTransition)
	}

	return nil
}

// completeReplayedMessage closes a message a superseded run left streaming. The
// replay carries the message's final text, so the record ends complete instead
// of keeping a half-open row.
func completeReplayedMessage(ctx context.Context, tx pgx.Tx, event *agentos.ExternalConversationEvent, messageID, status string) error {
	if status != "streaming" {
		return nil
	}

	q := convsql.New(tx)
	completedAt := event.OccurredAt
	content, hasContent := event.Payload["content"].(string)

	var err error
	if hasContent {
		err = q.CompleteReplayedMessageWithContent(ctx, convsql.CompleteReplayedMessageWithContentParams{
			MessageID:   messageID,
			Content:     content,
			CompletedAt: &completedAt,
		})
	} else {
		err = q.CompleteReplayedMessage(ctx, convsql.CompleteReplayedMessageParams{
			MessageID:   messageID,
			CompletedAt: &completedAt,
		})
	}

	return wrapProjectionError(err)
}

func finishRun(ctx context.Context, tx pgx.Tx, run *agentos.ConversationRun, event *agentos.ExternalConversationEvent) error {
	outcome := stringPayload(event.Payload, "outcome")
	status := ""

	var (
		interruptJSON []byte
		errorCode     string
		errorMessage  string
	)

	switch outcome {
	case agentos.ConversationOutcomeNormal:
		status = agentos.ConversationRunCompleted
	case agentos.ConversationOutcomeCanceled:
		status = agentos.ConversationRunCanceled
	case agentos.ConversationOutcomeInterrupt:
		status = agentos.ConversationRunInterrupted

		encoded, err := prepareInterrupt(ctx, tx, run.RunID, event.Payload)
		if err != nil {
			return err
		}

		interruptJSON = encoded
	case agentos.ConversationOutcomeAbandoned:
		// The run stopped producing facts and was terminated by the platform.
		// It is an error state because nothing completed and nobody asked it
		// to stop, and the reason is carried explicitly so an operator reading
		// the run can tell why.
		status = agentos.ConversationRunError
		errorCode = "lease_expired"
		errorMessage = stringPayload(event.Payload, "termination_reason")

		if errorMessage == "" {
			errorMessage = "run abandoned: no activity within its lease"
		}
	default:
		return fmt.Errorf("%w: unsupported run outcome %q", ErrInvalidConversation, outcome)
	}

	completedAt := event.OccurredAt
	err := convsql.New(tx).FinishRun(ctx, convsql.FinishRunParams{
		RunID:        run.RunID,
		Status:       status,
		Outcome:      outcome,
		Interrupt:    interruptJSON,
		CompletedAt:  &completedAt,
		ErrorCode:    errorCode,
		ErrorMessage: errorMessage,
	})

	return wrapProjectionError(err)
}

func prepareInterrupt(ctx context.Context, tx pgx.Tx, runID string, payload map[string]any) ([]byte, error) {
	interruptMap := mapPayload(payload, "interrupt")

	interrupt := agentos.ConversationInterrupt{
		InterruptID: stringValue(interruptMap["interrupt_id"]),
		Type:        stringValue(interruptMap["type"]),
		Prompt:      stringValue(interruptMap["prompt"]),
		InputSchema: mapValue(interruptMap["input_schema"]),
		Metadata:    mapValue(interruptMap["metadata"]),
	}
	if interrupt.InterruptID == "" || interrupt.Type == "" || interrupt.Prompt == "" {
		return nil, fmt.Errorf("%w: interrupt identity, type, and prompt are required", ErrInvalidConversation)
	}

	completedAssistant, err := convsql.New(tx).HasCompletedAssistantMessage(ctx, runID)
	if err != nil {
		return nil, wrapProjectionError(err)
	}

	if !completedAssistant {
		return nil, fmt.Errorf("%w: interrupt requires a completed assistant message", ErrInvalidTransition)
	}

	encoded, err := marshalJSON(interrupt)
	if err != nil {
		return nil, fmt.Errorf("%w: interrupt payload", ErrInvalidConversation)
	}

	return encoded, nil
}
