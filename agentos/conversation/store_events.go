package conversation

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	"github.com/TekkenSteve/GoAgent/agentos/conversation/internal/convsql"
	"github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func (r *Runtime) appendEvent(ctx context.Context, tx pgx.Tx, threadID, accountID, runID, processID, sourceEventID string, sourceSequence int64, eventType core.EventType, occurredAt time.Time, payload map[string]any) (agentos.ConversationEvent, error) {
	q := convsql.New(tx)

	sequence, err := q.AllocateThreadSequence(ctx, convsql.AllocateThreadSequenceParams{
		ThreadID:  threadID,
		UpdatedAt: occurredAt,
	})
	if err != nil {
		return agentos.ConversationEvent{}, fmt.Errorf("agentos conversation: allocate sequence: %w", err)
	}

	eventID := uuid.NewString()

	encoded, err := marshalJSON(payload)
	if err != nil {
		return agentos.ConversationEvent{}, fmt.Errorf("%w: event payload: %w", ErrInvalidConversation, err)
	}

	if err := q.InsertConversationEvent(ctx, convsql.InsertConversationEventParams{
		ThreadID:       threadID,
		Sequence:       sequence,
		AccountID:      accountID,
		EventID:        eventID,
		RunID:          runID,
		ProcessID:      processID,
		SourceEventID:  sourceEventID,
		SourceSequence: sourceSequence,
		EventType:      string(eventType),
		OccurredAt:     occurredAt,
		Payload:        encoded,
	}); err != nil {
		return agentos.ConversationEvent{}, fmt.Errorf("agentos conversation: insert event: %w", err)
	}

	if err := r.enqueueEventOutbox(ctx, tx, threadID, accountID, sequence); err != nil {
		return agentos.ConversationEvent{}, err
	}

	return agentos.ConversationEvent{
		SchemaVersion: agentos.ConversationSchemaVersion,
		EventID:       eventID, ThreadID: threadID, RunID: runID, ProcessID: processID,
		Sequence: sequence, SourceEventID: sourceEventID, SourceSequence: sourceSequence,
		EventType: eventType, OccurredAt: occurredAt, Payload: cloneMap(payload),
	}, nil
}

// enqueueEventOutbox records an event's publication intent in the same
// transaction that made the event durable, which is what turns "write to
// Postgres and publish to the log" from a dual write into a derived one.
//
// The row is a claim check: it carries the event's identity and nothing else,
// so the payload is never stored twice and the drainer reads it from
// agentos_conversation_events when it publishes.
func (r *Runtime) enqueueEventOutbox(ctx context.Context, tx pgx.Tx, threadID, accountID string, sequence int64) error {
	if !r.eventOutbox {
		return nil
	}

	if err := convsql.New(tx).EnqueueConversationEventOutbox(ctx, convsql.EnqueueConversationEventOutboxParams{
		ThreadID:  threadID,
		Sequence:  sequence,
		AccountID: accountID,
	}); err != nil {
		return fmt.Errorf("agentos conversation: enqueue event outbox: %w", err)
	}

	return nil
}

func eventBySource(ctx context.Context, db convsql.DBTX, threadID, sourceEventID string) (agentos.ConversationEvent, bool, error) {
	row, err := convsql.New(db).GetEventBySource(ctx, convsql.GetEventBySourceParams{
		ThreadID:      threadID,
		SourceEventID: sourceEventID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return agentos.ConversationEvent{}, false, nil
	}

	if err != nil {
		return agentos.ConversationEvent{}, false, fmt.Errorf("agentos conversation: read source event: %w", err)
	}

	event, err := toConversationEvent(
		row.EventID, row.ThreadID, row.RunID, row.ProcessID,
		row.Sequence, row.SourceEventID, row.SourceSequence,
		row.EventType, row.OccurredAt, row.Payload,
	)
	if err != nil {
		return agentos.ConversationEvent{}, false, fmt.Errorf("agentos conversation: read source event: %w", err)
	}

	return event, true, nil
}

func listMessages(ctx context.Context, db convsql.DBTX, threadID string) ([]agentos.ConversationMessage, error) {
	rows, err := convsql.New(db).ListMessagesByThread(ctx, threadID)
	if err != nil {
		return nil, fmt.Errorf("agentos conversation: list messages: %w", err)
	}

	messages := make([]agentos.ConversationMessage, 0, len(rows))

	for i := range rows {
		row := &rows[i]
		message := agentos.ConversationMessage{
			MessageID: row.MessageID,
			ThreadID:  row.ThreadID,
			RunID:     row.RunID,
			ProcessID: row.ProcessID,
			Role:      row.Role,
			Content:   row.Content,
			Status:    row.Status,
			CreatedAt: row.CreatedAt,
		}

		if err := json.Unmarshal(row.Attachments, &message.Attachments); err != nil {
			return nil, fmt.Errorf("agentos conversation: decode message attachments: %w", err)
		}

		if err := json.Unmarshal(row.Metadata, &message.Metadata); err != nil {
			return nil, fmt.Errorf("agentos conversation: decode message metadata: %w", err)
		}

		if row.CompletedAt != nil {
			message.CompletedAt = *row.CompletedAt
		}

		messages = append(messages, message)
	}

	return messages, nil
}

func listRuns(ctx context.Context, db convsql.DBTX, threadID string) ([]agentos.ConversationRun, error) {
	rows, err := convsql.New(db).ListRunsByThread(ctx, threadID)
	if err != nil {
		return nil, fmt.Errorf("agentos conversation: list runs: %w", err)
	}

	runs := make([]agentos.ConversationRun, 0, len(rows))
	for i := range rows {
		row := &rows[i]
		runs = append(runs, toConversationRun(
			row.RunID, row.ThreadID, row.ProcessID, row.AccountID, row.ProjectID,
			row.Status, row.Outcome, row.Interrupt, row.ErrorCode, row.ErrorMessage,
			row.CreatedAt, row.StartedAt, row.CompletedAt,
		))
	}

	return runs, nil
}

func listRecentEvents(ctx context.Context, db convsql.DBTX, threadID string, limit int32) ([]agentos.ConversationEvent, error) {
	rows, err := convsql.New(db).ListRecentEventsByThread(ctx, convsql.ListRecentEventsByThreadParams{
		ThreadID: threadID,
		Limit:    limit,
	})
	if err != nil {
		return nil, fmt.Errorf("agentos conversation: list events: %w", err)
	}

	events := make([]agentos.ConversationEvent, 0, len(rows))
	for i := range rows {
		row := &rows[i]

		event, err := toConversationEvent(
			row.EventID, row.ThreadID, row.RunID, row.ProcessID,
			row.Sequence, row.SourceEventID, row.SourceSequence,
			row.EventType, row.OccurredAt, row.Payload,
		)
		if err != nil {
			return nil, err
		}

		events = append(events, event)
	}

	return events, nil
}

func toConversationEvent(
	eventID, threadID, runID, processID string,
	sequence int64,
	sourceEventID string,
	sourceSequence int64,
	eventType string,
	occurredAt time.Time,
	payloadJSON []byte,
) (agentos.ConversationEvent, error) {
	event := agentos.ConversationEvent{
		SchemaVersion:  agentos.ConversationSchemaVersion,
		EventID:        eventID,
		ThreadID:       threadID,
		RunID:          runID,
		ProcessID:      processID,
		Sequence:       sequence,
		SourceEventID:  sourceEventID,
		SourceSequence: sourceSequence,
		EventType:      core.EventType(eventType),
		OccurredAt:     occurredAt,
	}

	if err := json.Unmarshal(payloadJSON, &event.Payload); err != nil {
		return agentos.ConversationEvent{}, fmt.Errorf("agentos conversation: decode event payload: %w", err)
	}

	return event, nil
}

func marshalJSON(value any) ([]byte, error) {
	if value == nil {
		value = map[string]any{}
	}

	return json.Marshal(value)
}

func stringPayload(payload map[string]any, key string) string { return stringValue(payload[key]) }

func stringValue(value any) string {
	text, ok := value.(string)
	if !ok {
		return ""
	}

	return strings.TrimSpace(text)
}

func mapPayload(payload map[string]any, key string) map[string]any { return mapValue(payload[key]) }

func mapValue(value any) map[string]any {
	record, ok := value.(map[string]any)
	if !ok {
		return nil
	}

	return record
}

func cloneMap(source map[string]any) map[string]any {
	const expectedProjectionFields = 3

	cloned := make(map[string]any, len(source)+expectedProjectionFields)
	maps.Copy(cloned, source)

	return cloned
}

func transitionError(status, eventType string) error {
	return fmt.Errorf("%w: %s cannot accept %s", ErrInvalidTransition, status, eventType)
}

func wrapProjectionError(err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("agentos conversation: project event: %w", err)
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError

	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}
