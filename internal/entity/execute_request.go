package entity

import "time"

// ControlOperation defines an external workflow control intent.
type ControlOperation string // @name entity.ControlOperation

const (
	// ControlPause requests a running run to pause.
	ControlPause ControlOperation = "pause"
	// ControlResume requests a paused run to resume.
	ControlResume ControlOperation = "resume"
	// ControlCancel requests a running run to cancel.
	ControlCancel ControlOperation = "cancel"
)

// RunStatus is a stable status payload for query and stream layers.
type RunStatus struct {
	RunID          string    `json:"run_id"           example:"run-550e8400-e29b-41d4-a716-446655440000"`
	LifecycleState string    `json:"lifecycle_state"    example:"running"`
	Step           int32     `json:"step"              example:"3"`
	Reason         string    `json:"reason"            example:""`
	UpdatedAt      time.Time `json:"updated_at"         example:"2026-01-01T00:00:00Z"`
} // @name entity.RunStatus
