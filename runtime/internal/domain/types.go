// Package domain defines core persistence, lease fencing, and recovery models
// shared across the durable agent runtime (see ADR-0003 and ADR-0004).
package domain

import (
	"encoding/json"
	"errors"
	"strings"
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

var (
	// ErrNoRunnableWork indicates no queued or lease-expired run is available.
	ErrNoRunnableWork = errors.New("no runnable work available")
	// ErrLeaseLost indicates the worker no longer holds the active lease or fencing token.
	ErrLeaseLost = errors.New("worker lease or fencing token lost")
	// ErrNotFound indicates the requested run or checkpoint does not exist.
	ErrNotFound = errors.New("resource not found")
	// ErrNeedsReconciliation indicates an ambiguous side-effect requires manual/async reconciliation.
	ErrNeedsReconciliation = errors.New("step requires external reconciliation")
)

// Run represents a row in the runs table.
type Run struct {
	ID                     string
	TenantID               string
	ThreadID               string
	TraceID                string
	IdempotencyKey         string
	Status                 RunStatus
	LeaseOwner             string
	LeaseExpiresAt         *time.Time
	FencingToken           int64
	LastEventSeq           int64
	ParentRunID            string
	ForkedFromCheckpointID string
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
	"password",
	"secret",
	"token",
}

// RedactPayload returns a copy of a shallow/nested JSON object map with sensitive keys masked
// before persistence into immutable event or checkpoint logs.
func RedactPayload(raw map[string]any) json.RawMessage {
	if raw == nil {
		return json.RawMessage(`{}`)
	}
	sanitized := redactValue(raw)
	encoded, err := json.Marshal(sanitized)
	if err != nil {
		return json.RawMessage(`{}`)
	}
	return encoded
}

func redactValue(v any) any {
	switch typed := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(typed))
		for k, val := range typed {
			if isSensitiveKey(k) {
				out[k] = "[REDACTED]"
				continue
			}
			out[k] = redactValue(val)
		}
		return out
	case []any:
		out := make([]any, len(typed))
		for i, item := range typed {
			out[i] = redactValue(item)
		}
		return out
	default:
		return v
	}
}

func isSensitiveKey(key string) bool {
	lower := strings.ToLower(key)
	for _, frag := range sensitiveKeyFragments {
		if strings.Contains(lower, frag) && lower != "fencing_token" {
			return true
		}
	}
	return false
}
