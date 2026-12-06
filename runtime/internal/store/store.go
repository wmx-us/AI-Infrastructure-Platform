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
	ForkSourceStepName     string
	ForkSideEffectMode     domain.ForkSideEffectMode
	ForkOverrides          json.RawMessage
	ModelID                string
	PromptVersion          string
	PricingVersion         string
	InputPayload           json.RawMessage
}

// ForkRunInput captures parameters to fork a new run from a specific pre-step Checkpoint.
type ForkRunInput struct {
	ParentRunID        string
	CheckpointID       string
	IdempotencyKey     string
	ForkSideEffectMode domain.ForkSideEffectMode
	ModelID            string
	PromptVersion      string
	PricingVersion     string
	InputOverrides     json.RawMessage
}

// SideEffectStepPreview describes a side-effect tool call recorded after a checkpoint
// or predicted to execute when forking from a pre-tool boundary on an active run.
type SideEffectStepPreview struct {
	Seq            int64                 `json:"seq"`
	StepName       string                `json:"step_name"`
	ToolName       string                `json:"tool_name"`
	Capability     domain.ToolCapability `json:"capability"`
	IdempotencyKey string                `json:"idempotency_key"`
	Predicted      bool                  `json:"predicted,omitempty"`
}

// ForkPreviewResult summarizes what will happen if a run is forked from CheckpointID.
type ForkPreviewResult struct {
	ParentRunID               string                  `json:"parent_run_id"`
	ParentStatus              string                  `json:"parent_status,omitempty"`
	CheckpointID              string                  `json:"checkpoint_id"`
	StepName                  string                  `json:"step_name"`
	CoveredEventSeq           int64                   `json:"covered_event_seq"`
	ReexecutedSideEffectSteps []SideEffectStepPreview `json:"reexecuted_side_effect_steps"`
}

// SpanTotals aggregates duration, tokens, and micro-USD cost over a slice of spans.
type SpanTotals struct {
	DurationMs          int64  `json:"duration_ms"`
	InputTokens         int64  `json:"input_tokens"`
	OutputTokens        int64  `json:"output_tokens"`
	CostMicros          int64  `json:"cost_micros"`
	SpanCount           int    `json:"span_count"`
	UnknownPricingSpans int    `json:"unknown_pricing_spans,omitempty"`
	PricingStatus       string `json:"pricing_status,omitempty"`
}

// RunVersionMetadata records model, prompt, and pricing versions for fair comparison.
type RunVersionMetadata struct {
	RunID                  string `json:"run_id"`
	Status                 string `json:"status"`
	ModelID                string `json:"model_id"`
	PromptVersion          string `json:"prompt_version"`
	PricingVersion         string `json:"pricing_version"`
	ForkedFromCheckpointID string `json:"forked_from_checkpoint_id,omitempty"`
}

// RunDiffResult compares a base run against a compare run using aligned baselines.
type RunDiffResult struct {
	Mode            string             `json:"mode"` // "fork_aligned" or "full_run_paired"
	SharedCkptID    string             `json:"shared_checkpoint_id,omitempty"`
	PricingStatus   string             `json:"pricing_status,omitempty"`
	Base            RunVersionMetadata `json:"base"`
	Compare         RunVersionMetadata `json:"compare"`
	AncestorPrefix  SpanTotals         `json:"ancestor_prefix"`
	BasePrefix      SpanTotals         `json:"base_prefix"`
	BasePostFork    SpanTotals         `json:"base_post_fork"`
	ComparePostFork SpanTotals         `json:"compare_post_fork"`
	EffectiveTotal  SpanTotals         `json:"effective_total"`
	DeltaPostFork   SpanTotals         `json:"delta_post_fork"` // compare_post_fork - base_post_fork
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
	// ToolClaimAlreadyStarted means tool_call_started already exists under the SAME active lease; caller must wait for in-flight completion.
	ToolClaimAlreadyStarted ToolClaimStatus = "already_started"
	// ToolClaimRecoveryAcquired means this worker atomically claimed takeover recovery (tool_takeover_claimed) under a newer fencing_token.
	ToolClaimRecoveryAcquired ToolClaimStatus = "recovery_acquired"
	// ToolClaimRecoveryInFlight means another concurrent caller on the same takeover lease already claimed recovery and is actively reconciling.
	ToolClaimRecoveryInFlight ToolClaimStatus = "recovery_in_flight"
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

// RunStore abstracts durable run, event log, checkpoint, and OTel span persistence.
type RunStore interface {
	CreateRun(ctx context.Context, in CreateRunInput) (domain.Run, bool, error)
	AcquireOrTakeoverLease(ctx context.Context, workerID string, leaseTTL time.Duration, taskTypes ...string) (*LeaseAcquisition, error)
	RenewLease(ctx context.Context, runID, workerID string, fencingToken int64, leaseTTL time.Duration) error
	ClaimOrLoadToolCall(ctx context.Context, req ClaimToolCallRequest) (*ToolClaimResult, error)
	CommitTransaction(ctx context.Context, req CommitRequest) (*CommitResult, error)
	GetRun(ctx context.Context, runID string) (domain.Run, error)
	ListRuns(ctx context.Context, tenantID string, limit int) ([]domain.Run, error)
	ListRunsByTrace(ctx context.Context, tenantID, traceID string, limit int) ([]domain.Run, error)
	ListEvents(ctx context.Context, runID string) ([]domain.Event, error)
	ListCheckpoints(ctx context.Context, runID string) ([]domain.Checkpoint, error)
	GetCheckpoint(ctx context.Context, runID, checkpointID string) (domain.Checkpoint, error)
	RecordSpan(ctx context.Context, span domain.Span) error
	ListSpans(ctx context.Context, runID string) ([]domain.Span, error)
	ForkPreview(ctx context.Context, runID, checkpointID string) (ForkPreviewResult, error)
	ForkRun(ctx context.Context, in ForkRunInput) (domain.Run, bool, error)
	DiffRuns(ctx context.Context, baseRunID, compareRunID string) (RunDiffResult, error)
	ResolveApproval(ctx context.Context, in ResolveApprovalInput) (domain.Run, bool, error)
	SaveEvalReport(ctx context.Context, report domain.EvalReport) (domain.EvalReport, error)
	ListEvalReports(ctx context.Context, tenantID string, limit int) ([]domain.EvalReport, error)
}

// ResolveApprovalInput resolves a waiting_approval run idempotently.
type ResolveApprovalInput struct {
	RunID           string
	IdempotencyKey  string
	ApproverRole    string
	ApproverSubject string
	Decision        string // "approved" or "rejected"
	Reason          string
}
