package agentosruntime

import (
	"context"
	"errors"
	"fmt"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	"github.com/TekkenSteve/GoAgent/pkg/logger"
)

// The run dispatch relay re-drives accepted runs whose dispatch never
// settled: the crash window between acceptance and dispatch, and dispatches
// that left an unknown attempt. It is the loop that makes acceptance a
// promise the platform keeps without the caller's help — the redrive goes
// through Start, so the attempt protocol single-writes the dispatch and the
// cancel gate keeps an applied withdrawal respected.

const (
	// DefaultRelayBatchSize bounds one claim so a backlog cannot monopolize
	// the relay.
	DefaultRelayBatchSize = 50
	// DefaultRelayInterval is the idle poll interval.
	DefaultRelayInterval = time.Second
	// DefaultRelayLease parks a claimed row until its redrive finishes; a
	// crash mid-redrive is covered by the lease lapsing.
	DefaultRelayLease = 30 * time.Second
	// relayBackoffBase is where redrive backoff starts: the dispatch lease,
	// because an unknown attempt may not be probed inside it.
	relayBackoffBase = attemptDispatchLease
	// relayBackoffCap bounds how far an ailing acceptance is parked; the row
	// stays observable (attempts, last_error) rather than dead-lettered away.
	relayBackoffCap = 10 * time.Minute
)

var (
	// ErrRelayStarterRequired reports a relay without a dispatch path.
	ErrRelayStarterRequired = errors.New("run dispatch relay: starter is required")
	// ErrRelayOutboxRequired reports a relay without an outbox to drain.
	ErrRelayOutboxRequired = errors.New("run dispatch relay: outbox is required")
)

// dispatchStarter is the dispatch path the relay re-drives through. Router
// satisfies it; the seam exists so the relay is testable against a stub.
type dispatchStarter interface {
	Start(ctx context.Context, spec *agentos.RunSpec) (agentos.RunStatus, error)
}

// RelayResult reports what one relay pass did.
type RelayResult struct {
	Claimed   int
	Completed int
	Deferred  int
}

// RunDispatchRelay drains the dispatch outbox: each claimed acceptance is
// re-driven through Start; a settled dispatch drops its row, a failing one
// is parked behind a growing backoff with its cause recorded.
type RunDispatchRelay struct {
	starter   dispatchStarter
	outbox    RunDispatchOutbox
	logger    logger.Interface
	batchSize int
	interval  time.Duration
	lease     time.Duration
}

// RelayOption tunes a RunDispatchRelay.
type RelayOption func(*RunDispatchRelay)

// WithRelayBatchSize bounds how many rows one claim returns.
func WithRelayBatchSize(size int) RelayOption {
	return func(r *RunDispatchRelay) {
		if size > 0 {
			r.batchSize = size
		}
	}
}

// WithRelayInterval sets the idle poll interval.
func WithRelayInterval(interval time.Duration) RelayOption {
	return func(r *RunDispatchRelay) {
		if interval > 0 {
			r.interval = interval
		}
	}
}

// WithRelayLease sets the claim lease.
func WithRelayLease(lease time.Duration) RelayOption {
	return func(r *RunDispatchRelay) {
		if lease > 0 {
			r.lease = lease
		}
	}
}

// WithRelayLogger reports relay progress and per-run failures.
func WithRelayLogger(l logger.Interface) RelayOption {
	return func(r *RunDispatchRelay) {
		r.logger = l
	}
}

// NewRunDispatchRelay creates a relay over a dispatch outbox.
func NewRunDispatchRelay(starter dispatchStarter, outbox RunDispatchOutbox, options ...RelayOption) (*RunDispatchRelay, error) {
	if starter == nil {
		return nil, ErrRelayStarterRequired
	}

	if outbox == nil {
		return nil, ErrRelayOutboxRequired
	}

	relay := &RunDispatchRelay{
		starter:   starter,
		outbox:    outbox,
		batchSize: DefaultRelayBatchSize,
		interval:  DefaultRelayInterval,
		lease:     DefaultRelayLease,
	}

	for _, option := range options {
		option(relay)
	}

	return relay, nil
}

// RelayOnce re-drives one claimed batch and reports what happened. A redrive
// that fails is parked behind a backoff with its cause recorded — the row is
// never dropped on failure, because the acceptance is a promise, and never
// retried hot, because an unknown attempt may not be probed inside its lease.
func (r *RunDispatchRelay) RelayOnce(ctx context.Context) (RelayResult, error) {
	pending, err := r.outbox.ClaimPending(ctx, r.batchSize, r.lease)
	if err != nil {
		return RelayResult{}, fmt.Errorf("run dispatch relay - claim pending: %w", err)
	}

	result := RelayResult{Claimed: len(pending)}

	var failures []error

	for i := range pending {
		run := pending[i]

		if _, err := r.starter.Start(ctx, run.Spec); err != nil {
			attempts := run.Attempts + 1

			if deferErr := r.outbox.Defer(ctx, run.RunID, err.Error(), attempts, relayBackoff(attempts)); deferErr != nil {
				failures = append(failures, deferErr)
			}

			result.Deferred++

			r.warnf("run dispatch relay - deferred %s (attempts=%d): %v", run.RunID, attempts, err)

			continue
		}

		if err := r.outbox.Complete(ctx, run.RunID); err != nil {
			failures = append(failures, err)

			continue
		}

		result.Completed++
	}

	return result, errors.Join(failures...)
}

// Run relays until the context is canceled. A failing pass is reported to
// the logger and retried on the next interval: the relay is a hosted loop,
// and its host stops it by canceling the context — there is no error to
// propagate that the loop itself does not already survive.
func (r *RunDispatchRelay) Run(ctx context.Context) {
	for {
		result, err := r.RelayOnce(ctx)
		if err != nil {
			r.warnf("run dispatch relay - pass: %v", err)
		} else if result.Claimed > 0 {
			r.infof("run dispatch relay - claimed=%d completed=%d deferred=%d",
				result.Claimed, result.Completed, result.Deferred)
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(r.interval):
		}
	}
}

// relayBackoff grows from the dispatch lease — an unknown attempt may not be
// probed inside it — and caps, so an ailing acceptance is parked visibly
// rather than spun on or dead-lettered away.
func relayBackoff(attempts int) time.Duration {
	backoff := relayBackoffBase

	for range attempts - 1 {
		backoff *= 2

		if backoff >= relayBackoffCap {
			return relayBackoffCap
		}
	}

	return backoff
}

func (r *RunDispatchRelay) warnf(format string, args ...any) {
	if r.logger == nil {
		return
	}

	r.logger.Warn(format, args...)
}

func (r *RunDispatchRelay) infof(format string, args ...any) {
	if r.logger == nil {
		return
	}

	r.logger.Info(format, args...)
}
