// Package usecase defines the application service interfaces and entrypoints.
package usecase

import (
	"context"

	"github.com/TekkenSteve/GoAgent/internal/entity"
)

type (
	// StreamEventWriter is the destination for streaming events.
	StreamEventWriter interface {
		WriteEvent(ctx context.Context, event entity.StreamEvent) error
	}
)
