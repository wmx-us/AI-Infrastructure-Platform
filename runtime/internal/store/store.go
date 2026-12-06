// Package store defines the transactional persistence contract shared by
// the PostgreSQL production store and deterministic in-memory test store.
package store

import (
	"context"
	"encoding/json"
	"time"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
)

// CreateRunInput holds parameters to enqueue a new agent run.
type CreateRunInput struct {
	TenantID               string
	ThreadID               string
	TraceID                string
	TaskType               string
	IdempotencyKey         string
	ParentRunID            string
	ForkedFromCheckpointID string
	ModelID                string
	PromptVersion          string
	PricingVersion         string
	InputPayload           json.RawMessage
}

// LeaseAcquisition captures the active lease ownership granted to a worker.
type LeaseAcquisition struct {
	Run          domain.Run
	Events       []domain.Event
	LatestCkpt   *domain.Checkpoint
	FencingToken int64
}

// ToolClaimStatus indicates the atomic outcome of claiming a tool call by (run_id, idempotency_key).
type ToolClaimStatus string

const (
	// ToolClaimAcquired means this worker atomically persisted the first tool_call_started event and may execute the tool.
	ToolClaimAcquired ToolClaimStatus = "acquired"
	// ToolClaimAlreadyStarted means tool_call_started already exists without completion; caller must enter recovery using StartedEvent.
	ToolClaimAlreadyStarted ToolClaimStatus = "already_started"
	// ToolClaimCompleted means tool_call_completed already exists; caller must reuse Receipt without calling the tool.
	ToolClaimCompleted ToolClaimStatus = "completed"
)

// ClaimToolCallRequest describes a side-effect tool operation to atomically claim or load.
type ClaimToolCallRequest struct {
	RunID          string
	WorkerID       string
	FencingToken   int64
	StepName       string
	ToolName       string
	Capability     domain.ToolCapability
	IdempotencyKey string
	Payload        json.RawMessage
	LeaseTTL       time.Duration
}

// ToolClaimResult captures the atomic claim/load result inside the Run row lock.
type ToolClaimResult struct {
	Status       ToolClaimStatus
	StartedEvent *domain.Event
	Receipt      map[string]any
	LastEventSeq int64
}

// NewEvent defines an event to append inside an ownership-verified transaction.
type NewEvent struct {
	EventType      domain.EventType
	StepName       string
	IdempotencyKey string
	ToolCapability domain.ToolCapability
	Payload        json.RawMessage
}

// NewCheckpoint defines an optional pre-step snapshot to persist in the same transaction.
type NewCheckpoint struct {
	ID                 string
	StepName           string
	StateSnapshot      json.RawMessage
	PendingWrites      json.RawMessage
	ParentCheckpointID string
}

// CommitRequest groups atomic updates committed together in one transaction.
type CommitRequest struct {
	RunID         string
	WorkerID      string
	FencingToken  int64
	Events        []NewEvent
	Checkpoint    *NewCheckpoint
	NextStatus    *domain.RunStatus
	OutputPayload json.RawMessage
	ErrorMessage  string
	LeaseTTL      time.Duration
}

// CommitResult returns the post-commit run sequence and persisted records.
type CommitResult struct {
	LastEventSeq int64
	Events       []domain.Event
	Checkpoint   *domain.Checkpoint
}

// RunStore abstracts durable run, event log, and checkpoint persistence.
type RunStore interface {
	// CreateRun inserts a queued run or returns the existing run if (tenant_id, idempotency_key) matches.
	CreateRun(ctx context.Context, in CreateRunInput) (domain.Run, bool, error)

	// AcquireOrTakeoverLease atomically claims a queued run or a running run whose lease has expired.
	// If taskTypes is non-empty, only runs matching one of those task_type values are eligible.
	AcquireOrTakeoverLease(ctx context.Context, workerID string, leaseTTL time.Duration, taskTypes ...string) (*LeaseAcquisition, error)

	// RenewLease extends lease_expires_at only if workerID and fencingToken still own the running run.
	RenewLease(ctx context.Context, runID, workerID string, fencingToken int64, leaseTTL time.Duration) error

	// ClaimOrLoadToolCall locks the run row, verifies lease ownership, and atomically checks or inserts
	// tool_call_started for (run_id, idempotency_key), preventing duplicate external tool executions.
	ClaimOrLoadToolCall(ctx context.Context, req ClaimToolCallRequest) (*ToolClaimResult, error)

	// CommitTransaction verifies ownership (SELECT ... FOR UPDATE / conditional check),
	// sanitizes and appends events with monotonic seq, updates run state, and optionally writes a checkpoint.
	// If ownership fails, the entire transaction rolls back with zero persisted side effects.
	CommitTransaction(ctx context.Context, req CommitRequest) (*CommitResult, error)

	// GetRun retrieves a run by ID.
	GetRun(ctx context.Context, runID string) (domain.Run, error)

	// ListEvents retrieves all immutable events for a run ordered by seq ascending.
	ListEvents(ctx context.Context, runID string) ([]domain.Event, error)

	// ListCheckpoints retrieves all checkpoints for a run ordered by covered_event_seq ascending.
	ListCheckpoints(ctx context.Context, runID string) ([]domain.Checkpoint, error)
}
