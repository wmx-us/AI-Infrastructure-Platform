// Package domain defines core persistence, lease fencing, and recovery models
// shared across the durable agent runtime (see ADR-0003 and ADR-0004).
package domain

import (
	"encoding/json"
	"errors"
	"time"
)

// RunStatus enumerates the lifecycle states of an agent execution run.
type RunStatus string

const (
	RunStatusQueued              RunStatus = "queued"
	RunStatusRunning             RunStatus = "running"
	RunStatusWaitingApproval     RunStatus = "waiting_approval"
	RunStatusNeedsReconciliation RunStatus = "needs_reconciliation"
	RunStatusCompleted           RunStatus = "completed"
	RunStatusFailed              RunStatus = "failed"
	RunStatusCancelled           RunStatus = "cancelled"
)

// EventType enumerates immutable event kinds persisted to the events table.
type EventType string

const (
	EventRunQueued               EventType = "run_queued"
	EventLeaseAcquired           EventType = "lease_acquired"
	EventLeaseRenewed            EventType = "lease_renewed"
	EventStepStarted             EventType = "step_started"
	EventLLMCallStarted          EventType = "llm_call_started"
	EventLLMCallCompleted        EventType = "llm_call_completed"
	EventLLMCallRetrying         EventType = "llm_call_retrying"
	EventToolCallStarted         EventType = "tool_call_started"
	EventToolTakeoverClaimed     EventType = "tool_takeover_claimed"
	EventToolCallCompleted       EventType = "tool_call_completed"
	EventToolCallReconciling     EventType = "tool_call_reconciling"
	EventToolCallFailed          EventType = "tool_call_failed"
	EventCheckpointSaved         EventType = "checkpoint_saved"
	EventApprovalRequested       EventType = "approval_requested"
	EventApprovalResolved        EventType = "approval_resolved"
	EventRunNeedsReconciliation  EventType = "run_needs_reconciliation"
	EventRunCompleted            EventType = "run_completed"
	EventRunFailed               EventType = "run_failed"
	EventRunCancelled            EventType = "run_cancelled"
)

// ToolCapability governs unified retry and crash-takeover recovery behavior.
type ToolCapability string

const (
	ToolCapabilityIdempotent ToolCapability = "idempotent"
	ToolCapabilityQueryable  ToolCapability = "queryable"
	ToolCapabilityOpaque     ToolCapability = "opaque"
)

// ForkSideEffectMode determines how write tools behave after a Time-Travel Fork.
type ForkSideEffectMode string

const (
	ForkSideEffectNewOperation           ForkSideEffectMode = "new_operation"
	ForkSideEffectContinueSameOperation  ForkSideEffectMode = "continue_same_operation"
)

// SpanKind enumerates OpenTelemetry GenAI trace span kinds.
type SpanKind string

const (
	SpanKindRun        SpanKind = "run"
	SpanKindStep       SpanKind = "step"
	SpanKindLLM        SpanKind = "llm"
	SpanKindTool       SpanKind = "tool"
	SpanKindCheckpoint SpanKind = "checkpoint"
)

// SpanStatus enumerates span completion status.
type SpanStatus string

const (
	SpanStatusOK    SpanStatus = "ok"
	SpanStatusError SpanStatus = "error"
)

// Role enumerates RBAC roles enforced by the control plane API (ADR-0008).
type Role string

const (
	RoleViewer       Role = "viewer"
	RoleOperator     Role = "operator"
	RoleEvalExporter Role = "eval_exporter"
	RoleAdmin        Role = "admin"
)

// Principal identifies the authenticated caller and tenant scope.
type Principal struct {
	TenantID string
	Role     Role
	Subject  string
}

var (
	// ErrNoRunnableWork indicates no queued or lease-expired run is available.
	ErrNoRunnableWork = errors.New("no runnable work available")
	// ErrLeaseLost indicates the worker no longer holds the active lease or fencing token.
	ErrLeaseLost = errors.New("worker lease or fencing token lost")
	// ErrNotFound indicates the requested run or checkpoint does not exist.
	ErrNotFound = errors.New("resource not found")
	// ErrNeedsReconciliation indicates an ambiguous side-effect requires manual/async reconciliation.
	ErrNeedsReconciliation = errors.New("step requires external reconciliation")
	// ErrAmbiguousToolKey indicates multiple conflicting tool operation keys were found in lineage history.
	ErrAmbiguousToolKey = errors.New("ambiguous tool operation key requires reconciliation")
	// ErrInvalidJSON indicates malformed JSON or unexpected top-level JSON structure at the persistence boundary.
	ErrInvalidJSON = errors.New("invalid JSON payload")
	// ErrToolInFlight indicates the same tool operation is currently executing under the same valid lease.
	ErrToolInFlight = errors.New("tool call already in flight under current lease")
	// ErrForbidden indicates the caller's role is not permitted to perform the requested action.
	ErrForbidden = errors.New("forbidden for caller role")
	// ErrInvalidCheckpoint indicates the specified checkpoint does not exist on the target parent run.
	ErrInvalidCheckpoint = errors.New("checkpoint does not belong to target run")
	// ErrInvalidForkMode indicates an unsupported fork_side_effect_mode value.
	ErrInvalidForkMode = errors.New("invalid fork_side_effect_mode")
	// ErrInvalidApprovalState indicates approval resolution was called when run is not waiting_approval.
	ErrInvalidApprovalState = errors.New("run is not waiting for approval")
	// ErrPermanentFailure indicates a deterministic non-retryable failure (e.g. HTTP 400 from gateway).
	ErrPermanentFailure = errors.New("permanent non-retryable failure")
	// ErrIdempotencyConflict indicates an idempotency key collided with a different run or fork target.
	ErrIdempotencyConflict = errors.New("idempotency key conflict")
	// ErrInvalidTaskType indicates an unregistered or unsupported task_type.
	ErrInvalidTaskType = errors.New("unsupported task_type")
)

// IsSupportedTaskType reports whether taskType is handled by registered runtime workers.
func IsSupportedTaskType(taskType string) bool {
	switch taskType {
	case "demo_echo", "ticket_agent":
		return true
	default:
		return false
	}
}

// Run represents a row in the runs table.
type Run struct {
	ID                     string
	TenantID               string
	ThreadID               string
	TraceID                string
	TaskType               string
	IdempotencyKey         string
	Status                 RunStatus
	LeaseOwner             string
	LeaseExpiresAt         *time.Time
	FencingToken           int64
	LastEventSeq           int64
	ParentRunID            string
	ForkedFromCheckpointID string
	ForkSourceStepName     string
	ForkSideEffectMode     ForkSideEffectMode
	ForkOverrides          json.RawMessage
	ModelID                string
	PromptVersion          string
	PricingVersion         string
	InputPayload           json.RawMessage
	OutputPayload          json.RawMessage
	ErrorMessage           string
	CreatedAt              time.Time
	UpdatedAt              time.Time
	CompletedAt            *time.Time
}

// Span represents an OpenTelemetry GenAI span stored in the spans table.
type Span struct {
	ID             string
	RunID          string
	TenantID       string
	TraceID        string
	SpanID         string
	ParentSpanID   string
	Name           string
	SpanKind       SpanKind
	StepName       string
	Status         SpanStatus
	GenAISystem    string
	ModelID        string
	PromptVersion  string
	PricingVersion string
	InputTokens    int64
	OutputTokens   int64
	CostMicros     int64
	ErrorMessage   string
	Attributes     json.RawMessage
	StartedAt      time.Time
	EndedAt        time.Time
	DurationMs     int64
	CreatedAt      time.Time
}

// EvalReport persists aggregated version comparison metrics from the Python eval pipeline.
type EvalReport struct {
	ID               string
	TenantID         string
	DatasetVersion   string
	ComparisonMode   string
	BaseLabel        string
	CompareLabel     string
	BaseModelID      string
	CompareModelID   string
	BasePromptVer    string
	ComparePromptVer string
	PricingVersion   string
	CaseCount        int
	BaseAccuracy     float64
	CompareAccuracy  float64
	SummaryPayload   json.RawMessage
	CreatedAt        time.Time
}

// Event represents an immutable record in the events table.
type Event struct {
	ID             int64
	RunID          string
	Seq            int64
	EventType      EventType
	StepName       string
	WorkerID       string
	FencingToken   int64
	IdempotencyKey string
	ToolCapability ToolCapability
	Payload        json.RawMessage
	CreatedAt      time.Time
}

// Checkpoint represents a deterministic pre-step state snapshot in checkpoints.
type Checkpoint struct {
	ID                 string
	RunID              string
	ThreadID           string
	StepName           string
	CoveredEventSeq    int64
	StateSnapshot      json.RawMessage
	PendingWrites      json.RawMessage
	ParentCheckpointID string
	CreatedAt          time.Time
}

var sensitiveKeyFragments = []string{
	"api_key",
	"apikey",
	"authorization",
	"bearer",
	"cookie",
	"credential",
	"passwd",
	"password",
	"private_key",
	"secret",
	"token",
}
