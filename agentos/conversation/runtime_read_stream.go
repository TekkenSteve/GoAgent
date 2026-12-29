package conversation

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	"github.com/TekkenSteve/GoAgent/agentos/conversation/internal/convsql"
	"github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	_defaultSnapshotEventLimit = 200
	_maxSnapshotEventLimit     = 1000
)

func (r *Runtime) persistEvent(ctx context.Context, tx pgx.Tx, event *agentos.ExternalConversationEvent) (agentos.ConversationEvent, error) {
	run, replayed, err := admitEvent(ctx, tx, event)
	if err != nil {
		return agentos.ConversationEvent{}, err
	}

	if replayed != nil {
		return *replayed, nil
	}

	parked, projectionErr := projectionIsParked(event, applyEventProjectionIsolated(ctx, tx, &run, event))
	if projectionErr != nil && !parked {
		return agentos.ConversationEvent{}, projectionErr
	}

	stored, err := r.appendEvent(ctx, tx, event.ThreadID, run.AccountID, event.RunID, run.ProcessID, event.SourceEventID, event.SourceSequence, event.EventType, event.OccurredAt, event.Payload)
	if err != nil {
		return agentos.ConversationEvent{}, err
	}

	// The fact is durable either way; only its projection can be waiting.
	// Before, the caller was told the turn failed and the fact was lost with
	// it, which is how a steer turn disappeared silently.
	if parked {
		if err := deferProjection(ctx, tx, event.ThreadID, run.AccountID, stored.Sequence, event.RunID, string(event.EventType)); err != nil {
			return agentos.ConversationEvent{}, err
		}
	}

	if err := advanceRunCursor(ctx, tx, event); err != nil {
		return agentos.ConversationEvent{}, err
	}

	return stored, nil
}

// admitEvent runs the guards every incoming fact passes before it is stored:
// the run exists and is this producer's, the delivery is new, and it arrives in
// order. A delivery already stored comes back as the fact to answer with, which
// is what makes ingestion idempotent on the producer's event id.
func admitEvent(ctx context.Context, tx pgx.Tx, event *agentos.ExternalConversationEvent) (agentos.ConversationRun, *agentos.ConversationEvent, error) {
	run, lastSourceSequence, err := lockRun(ctx, tx, event.RunID)
	if err != nil {
		return agentos.ConversationRun{}, nil, err
	}

	if err := validateEventRunScope(&run, event); err != nil {
		return agentos.ConversationRun{}, nil, err
	}

	existing, found, err := eventBySource(ctx, tx, event.ThreadID, event.SourceEventID)
	if err != nil {
		return agentos.ConversationRun{}, nil, err
	}

	if found {
		return run, &existing, nil
	}

	if event.SourceSequence <= lastSourceSequence {
		return agentos.ConversationRun{}, nil, fmt.Errorf("%w: got %d after %d", ErrOutOfOrderSourceEvent, event.SourceSequence, lastSourceSequence)
	}

	return run, nil, nil
}

// projectionIsParked reports whether a projection failure means "wait for the
// thread" rather than "reject this event": only a run's start waits, and only
// because another run holds the thread.
func projectionIsParked(event *agentos.ExternalConversationEvent, projectionErr error) (bool, error) {
	parked := event.EventType == agentos.ConversationEventRunStarted && errors.Is(projectionErr, ErrRunAlreadyActive)

	return parked, projectionErr
}

// advanceRunCursor records how far the run's source stream has been read, and
// when it last produced a fact — the lease the sweeper reads.
func advanceRunCursor(ctx context.Context, tx pgx.Tx, event *agentos.ExternalConversationEvent) error {
	if err := convsql.New(tx).AdvanceRunCursor(ctx, convsql.AdvanceRunCursorParams{
		RunID:              event.RunID,
		LastSourceSequence: event.SourceSequence,
		LastActivityAt:     event.OccurredAt,
	}); err != nil {
		return fmt.Errorf("agentos conversation: update source cursor: %w", err)
	}

	return nil
}

// applyEventProjectionIsolated applies a projection so that a failure leaves the
// surrounding transaction usable.
//
// It matters for exactly one case: taking the thread's turn is a unique-index
// violation when another run already holds it, and Postgres aborts the whole
// transaction on that error — every later statement in it would fail with
// "current transaction is aborted". The projection therefore runs in a
// savepoint: a refusal rolls back to it, and the fact that could not take the
// turn is still recorded, queued, and applied later.
func applyEventProjectionIsolated(ctx context.Context, tx pgx.Tx, run *agentos.ConversationRun, event *agentos.ExternalConversationEvent) error {
	nested, err := tx.Begin(ctx)
	if err != nil {
		return fmt.Errorf("agentos conversation: projection savepoint: %w", err)
	}

	if projectionErr := applyEventProjection(ctx, nested, run, event); projectionErr != nil {
		if rollbackErr := nested.Rollback(ctx); rollbackErr != nil && !errors.Is(rollbackErr, pgx.ErrTxClosed) {
			return errors.Join(projectionErr, fmt.Errorf("agentos conversation: projection rollback: %w", rollbackErr))
		}

		return projectionErr
	}

	if err := nested.Commit(ctx); err != nil {
		return fmt.Errorf("agentos conversation: projection savepoint commit: %w", err)
	}

	return nil
}

// deferProjection queues an event whose projection cannot be applied yet.
func deferProjection(ctx context.Context, tx pgx.Tx, threadID, accountID string, sequence int64, runID, eventType string) error {
	if err := convsql.New(tx).InsertDeferredProjection(ctx, convsql.InsertDeferredProjectionParams{
		ThreadID:  threadID,
		Sequence:  sequence,
		AccountID: accountID,
		RunID:     runID,
		EventType: eventType,
	}); err != nil {
		return fmt.Errorf("agentos conversation: defer projection: %w", err)
	}

	return nil
}

func validateEventRunScope(run *agentos.ConversationRun, event *agentos.ExternalConversationEvent) error {
	if run.ThreadID != event.ThreadID || run.AccountID != event.AccountID || run.ProjectID != event.ProjectID {
		return ErrTenantMismatch
	}

	if event.ProcessID != "" && run.ProcessID != "" && event.ProcessID != run.ProcessID {
		return fmt.Errorf("%w: process ID does not match", ErrInvalidConversation)
	}

	return nil
}

// GetThreadSnapshot reads a consistent read-only snapshot of a thread's messages, runs, and recent events.
func (r *Runtime) GetThreadSnapshot(ctx context.Context, scope agentos.ThreadScope) (agentos.ThreadSnapshot, error) {
	if err := validateScope(scope.ThreadID, scope.AccountID, scope.ProjectID); err != nil {
		return agentos.ThreadSnapshot{}, err
	}

	tenantCtx := withTenantAccount(ctx, scope.AccountID)
	options := pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}

	return withConversationTx(tenantCtx, r.pool, &options, func(tx pgx.Tx) (agentos.ThreadSnapshot, error) {
		return loadThreadSnapshot(tenantCtx, tx, scope)
	})
}

func loadThreadSnapshot(ctx context.Context, tx pgx.Tx, scope agentos.ThreadScope) (agentos.ThreadSnapshot, error) {
	header, err := convsql.New(tx).GetThreadSnapshotHeader(ctx, convsql.GetThreadSnapshotHeaderParams{
		ThreadID:  scope.ThreadID,
		AccountID: scope.AccountID,
		ProjectID: scope.ProjectID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return agentos.ThreadSnapshot{}, ErrThreadNotFound
	}

	if err != nil {
		return agentos.ThreadSnapshot{}, fmt.Errorf("agentos conversation: read thread: %w", err)
	}

	messages, err := listMessages(ctx, tx, scope.ThreadID)
	if err != nil {
		return agentos.ThreadSnapshot{}, err
	}

	runs, err := listRuns(ctx, tx, scope.ThreadID)
	if err != nil {
		return agentos.ThreadSnapshot{}, err
	}

	limit := int32(_defaultSnapshotEventLimit)
	if scope.EventLimit > 0 && scope.EventLimit <= _maxSnapshotEventLimit {
		limit = int32(scope.EventLimit)
	}

	events, err := listRecentEvents(ctx, tx, scope.ThreadID, limit)
	if err != nil {
		return agentos.ThreadSnapshot{}, err
	}

	return agentos.ThreadSnapshot{
		SchemaVersion: agentos.ConversationSchemaVersion,
		ThreadID:      scope.ThreadID, AccountID: scope.AccountID, ProjectID: scope.ProjectID,
		Messages: messages, Runs: runs, Events: events, Cursor: header.NextSequence, UpdatedAt: header.UpdatedAt,
	}, nil
}

func withConversationTx[T any](ctx context.Context, pool *pgxpool.Pool, options *pgx.TxOptions, operation func(pgx.Tx) (T, error)) (T, error) {
	var zero T

	tx, err := pool.BeginTx(ctx, *options)
	if err != nil {
		return zero, fmt.Errorf("agentos conversation: begin transaction: %w", err)
	}

	result, operationErr := operation(tx)
	if operationErr != nil {
		rollbackErr := tx.Rollback(ctx)
		if rollbackErr != nil && !errors.Is(rollbackErr, pgx.ErrTxClosed) {
			return zero, errors.Join(operationErr, fmt.Errorf("agentos conversation: rollback transaction: %w", rollbackErr))
		}

		return zero, operationErr
	}

	if err := tx.Commit(ctx); err != nil {
		return zero, fmt.Errorf("agentos conversation: commit transaction: %w", err)
	}

	return result, nil
}

// SubscribeThread streams a thread's events by replaying persisted history and
// polling the durable event stream for new ones.
func (r *Runtime) SubscribeThread(ctx context.Context, scope agentos.ThreadStreamScope) (core.Subscription, error) {
	if err := validateScope(scope.ThreadID, scope.AccountID, scope.ProjectID); err != nil {
		return nil, err
	}

	tenantCtx := withTenantAccount(ctx, scope.AccountID)

	exists, err := convsql.New(r.pool).ThreadExistsForTenant(tenantCtx, convsql.ThreadExistsForTenantParams{
		ThreadID:  scope.ThreadID,
		AccountID: scope.AccountID,
		ProjectID: scope.ProjectID,
	})
	if err != nil {
		return nil, fmt.Errorf("agentos conversation: authorize subscription: %w", err)
	}

	if !exists {
		return nil, ErrThreadNotFound
	}

	subCtx, cancel := context.WithCancel(tenantCtx)
	stopRuntimeCancel := context.AfterFunc(r.closeCtx, cancel)
	sub := &subscription{events: make(chan core.Event, conversationSubscriberBuf), cancel: func() {
		stopRuntimeCancel()
		cancel()
	}}

	go func() {
		defer stopRuntimeCancel()

		r.streamSubscription(subCtx, sub, scope)
	}()

	return sub, nil
}

func (r *Runtime) streamSubscription(ctx context.Context, sub *subscription, scope agentos.ThreadStreamScope) {
	defer close(sub.events)

	cursor := scope.AfterSequence

	ticker := time.NewTicker(r.pollInterval)
	defer ticker.Stop()

	if !r.catchUpConversationEvents(ctx, sub, scope.ThreadID, &cursor) {
		return
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !r.catchUpConversationEvents(ctx, sub, scope.ThreadID, &cursor) {
				return
			}
		}
	}
}

func (r *Runtime) catchUpConversationEvents(ctx context.Context, sub *subscription, threadID string, cursor *int64) bool {
	for {
		events, err := r.listEventsAfter(ctx, threadID, *cursor, conversationEventBatch)
		if err != nil {
			return ctx.Err() == nil
		}

		for i := range events {
			event := &events[i]
			if event.Sequence <= *cursor {
				continue
			}

			if !sendConversationEvent(ctx, sub, cursor, event) {
				return false
			}
		}

		if len(events) < conversationEventBatch {
			return true
		}
	}
}

func sendConversationEvent(ctx context.Context, sub *subscription, cursor *int64, event *agentos.ConversationEvent) bool {
	select {
	case <-ctx.Done():
		return false
	case sub.events <- toCoreEvent(event):
		*cursor = event.Sequence

		return true
	}
}

func (r *Runtime) listEventsAfter(ctx context.Context, threadID string, after int64, limit int32) ([]agentos.ConversationEvent, error) {
	rows, err := convsql.New(r.pool).ListEventsAfterSequence(ctx, convsql.ListEventsAfterSequenceParams{
		ThreadID: threadID,
		Sequence: after,
		Limit:    limit,
	})
	if err != nil {
		return nil, err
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

type subscription struct {
	events    chan core.Event
	cancel    context.CancelFunc
	closeOnce sync.Once
}

func (s *subscription) Events() <-chan core.Event { return s.events }

func (s *subscription) Close() error {
	if s != nil {
		s.closeOnce.Do(s.cancel)
	}

	return nil
}

func toCoreEvent(event *agentos.ConversationEvent) core.Event {
	payload := cloneMap(event.Payload)
	payload["schema_version"] = event.SchemaVersion
	payload["source_event_id"] = event.SourceEventID
	payload["source_sequence"] = event.SourceSequence

	return core.Event{
		EventID: event.EventID, EventType: event.EventType, RunID: event.RunID,
		ProcessID: event.ProcessID, ThreadID: event.ThreadID, Sequence: event.Sequence,
		Timestamp: event.OccurredAt, Source: "agentos.conversation", Payload: payload,
	}
}
