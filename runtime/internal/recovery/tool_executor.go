// Package recovery implements atomic tool-call claiming and unified crash-takeover
// decision logic per ADR-0003 and ADR-0005.
package recovery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"time"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/retry"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store"
)

// LookupStatus represents the outcome of querying a queryable downstream system.
type LookupStatus string

const (
	// LookupStatusConfirmedApplied indicates the downstream receipt exists.
	LookupStatusConfirmedApplied LookupStatus = "confirmed_applied"
	// LookupStatusConfirmedAbsent indicates the downstream definitively confirms the request never took effect.
	LookupStatusConfirmedAbsent LookupStatus = "confirmed_absent"
	// LookupStatusPendingOrUnknown indicates receipt propagation lag or ambiguous query response.
	LookupStatusPendingOrUnknown LookupStatus = "pending_or_unknown"
)

// ToolRequest describes an external side-effect invocation.
type ToolRequest struct {
	RunID          string
	WorkerID       string
	FencingToken   int64
	StepName       string
	ToolName       string
	Capability     domain.ToolCapability
	IdempotencyKey string
	AuthRef        string
	Args           map[string]any
}

// ToolOutcome describes the invocation result returned by a ToolDriver.
type ToolOutcome struct {
	Receipt   map[string]any
	Ambiguous bool // e.g., HTTP 5xx or transport timeout where downstream effect is uncertain
	Err       error
}

// LookupOutcome describes the result of checking downstream state for a queryable tool.
type LookupOutcome struct {
	Status  LookupStatus
	Receipt map[string]any
	Err     error
}

// ToolDriver abstracts the downstream external tool.
type ToolDriver interface {
	Execute(ctx context.Context, req ToolRequest) ToolOutcome
	Lookup(ctx context.Context, req ToolRequest) LookupOutcome
}

// Config configures retry/reconciliation deadlines and sleep behavior.
type Config struct {
	RetryPolicy         retry.Policy
	ReconcileMaxChecks  int
	ReconcilePollPolicy retry.Policy
	LeaseTTL            time.Duration
	Sleep               func(context.Context, time.Duration) error
	RNG                 *rand.Rand
}

// DefaultConfig returns sensible production defaults.
func DefaultConfig() Config {
	return Config{
		RetryPolicy:         retry.DefaultPolicy(),
		ReconcileMaxChecks:  4,
		ReconcilePollPolicy: retry.DefaultPolicy(),
		LeaseTTL:            30 * time.Second,
		Sleep:               sleepWithContext,
	}
}

// Executor coordinates atomic tool claiming and unified 3-way recovery.
type Executor struct {
	store store.RunStore
	cfg   Config
}

// NewExecutor creates a unified tool recovery executor.
func NewExecutor(s store.RunStore, cfg Config) *Executor {
	if cfg.Sleep == nil {
		cfg.Sleep = sleepWithContext
	}
	if cfg.RetryPolicy.MaxAttempts <= 0 {
		cfg.RetryPolicy = retry.DefaultPolicy()
	}
	if cfg.ReconcileMaxChecks <= 0 {
		cfg.ReconcileMaxChecks = 4
	}
	if cfg.ReconcilePollPolicy.MaxAttempts <= 0 {
		cfg.ReconcilePollPolicy = retry.DefaultPolicy()
	}
	return &Executor{store: s, cfg: cfg}
}

// ExecuteOrRecover atomically claims or loads a tool call from the store and drives
// execution or unified 3-way recovery.
func (e *Executor) ExecuteOrRecover(ctx context.Context, req ToolRequest, driver ToolDriver) (map[string]any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if req.IdempotencyKey == "" {
		req.IdempotencyKey = fmt.Sprintf("%s:%s", req.RunID, req.StepName)
	}

	claimPayload := domain.RedactPayload(map[string]any{
		"tool_name": req.ToolName,
		"args":      req.Args,
		"auth_ref":  req.AuthRef,
	})

	claim, err := e.store.ClaimOrLoadToolCall(ctx, store.ClaimToolCallRequest{
		RunID:          req.RunID,
		WorkerID:       req.WorkerID,
		FencingToken:   req.FencingToken,
		StepName:       req.StepName,
		ToolName:       req.ToolName,
		Capability:     req.Capability,
		IdempotencyKey: req.IdempotencyKey,
		Payload:        claimPayload,
		LeaseTTL:       e.cfg.LeaseTTL,
	})
	if err != nil {
		return nil, err
	}

	switch claim.Status {
	case store.ToolClaimCompleted:
		return claim.Receipt, nil

	case store.ToolClaimAlreadyStarted:
		// Always recover using the persisted tool_call_started intent rather than caller overrides.
		req = restoreRequestFromStartedEvent(req, claim.StartedEvent)

	case store.ToolClaimAcquired:
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		outcome := driver.Execute(ctx, req)
		if outcome.Err == nil && !outcome.Ambiguous {
			return e.persistSuccess(ctx, req, outcome.Receipt)
		}
		if outcome.Err != nil && !outcome.Ambiguous {
			return nil, e.persistDefiniteFailure(ctx, req, outcome.Err)
		}
	}

	// Unified 3-way capability decision applies identically to both in-worker ambiguous failures
	// and post-takeover already-started tool calls.
	switch req.Capability {
	case domain.ToolCapabilityIdempotent:
		return e.recoverIdempotent(ctx, req, driver)
	case domain.ToolCapabilityQueryable:
		return e.recoverQueryable(ctx, req, driver)
	case domain.ToolCapabilityOpaque:
		return nil, e.enterNeedsReconciliation(ctx, req, "opaque tool outcome unknown; automatic retry forbidden")
	default:
		return nil, e.enterNeedsReconciliation(ctx, req, fmt.Sprintf("unknown tool capability %q", req.Capability))
	}
}

func (e *Executor) recoverIdempotent(ctx context.Context, req ToolRequest, driver ToolDriver) (map[string]any, error) {
	for attempt := 0; attempt < e.cfg.RetryPolicy.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, err := e.store.CommitTransaction(ctx, store.CommitRequest{
			RunID:        req.RunID,
			WorkerID:     req.WorkerID,
			FencingToken: req.FencingToken,
			LeaseTTL:     e.cfg.LeaseTTL,
			Events: []store.NewEvent{
				{
					EventType:      domain.EventToolCallReconciling,
					StepName:       req.StepName,
					IdempotencyKey: req.IdempotencyKey,
					ToolCapability: req.Capability,
					Payload: domain.RedactPayload(map[string]any{
						"strategy":  "idempotent_retry",
						"attempt":   attempt + 1,
						"tool_name": req.ToolName,
					}),
				},
			},
		}); err != nil {
			return nil, err
		}

		if err := ctx.Err(); err != nil {
			return nil, err
		}
		outcome := driver.Execute(ctx, req)
		if outcome.Err == nil && !outcome.Ambiguous {
			return e.persistSuccess(ctx, req, outcome.Receipt)
		}
		if outcome.Err != nil && !outcome.Ambiguous {
			return nil, e.persistDefiniteFailure(ctx, req, outcome.Err)
		}

		if attempt+1 < e.cfg.RetryPolicy.MaxAttempts {
			if err := e.cfg.Sleep(ctx, e.cfg.RetryPolicy.Delay(attempt, e.cfg.RNG)); err != nil {
				return nil, err
			}
		}
	}
	return nil, e.enterNeedsReconciliation(ctx, req, "idempotent tool exhausted retry attempts")
}

func (e *Executor) recoverQueryable(ctx context.Context, req ToolRequest, driver ToolDriver) (map[string]any, error) {
	for check := 0; check < e.cfg.ReconcileMaxChecks; check++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, err := e.store.CommitTransaction(ctx, store.CommitRequest{
			RunID:        req.RunID,
			WorkerID:     req.WorkerID,
			FencingToken: req.FencingToken,
			LeaseTTL:     e.cfg.LeaseTTL,
			Events: []store.NewEvent{
				{
					EventType:      domain.EventToolCallReconciling,
					StepName:       req.StepName,
					IdempotencyKey: req.IdempotencyKey,
					ToolCapability: req.Capability,
					Payload: domain.RedactPayload(map[string]any{
						"strategy":  "queryable_lookup",
						"check":     check + 1,
						"tool_name": req.ToolName,
					}),
				},
			},
		}); err != nil {
			return nil, err
		}

		if err := ctx.Err(); err != nil {
			return nil, err
		}
		lookup := driver.Lookup(ctx, req)
		// Any lookup error forces unknown outcome; never trust Status when Err != nil.
		if lookup.Err == nil {
			switch lookup.Status {
			case LookupStatusConfirmedApplied:
				return e.persistSuccess(ctx, req, lookup.Receipt)

			case LookupStatusConfirmedAbsent:
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				outcome := driver.Execute(ctx, req)
				if outcome.Err == nil && !outcome.Ambiguous {
					return e.persistSuccess(ctx, req, outcome.Receipt)
				}
				if outcome.Err != nil && !outcome.Ambiguous {
					return nil, e.persistDefiniteFailure(ctx, req, outcome.Err)
				}
			}
		}

		if check+1 < e.cfg.ReconcileMaxChecks {
			if err := e.cfg.Sleep(ctx, e.cfg.ReconcilePollPolicy.Delay(check, e.cfg.RNG)); err != nil {
				return nil, err
			}
		}
	}

	return nil, e.enterNeedsReconciliation(ctx, req, "queryable tool lookup exceeded reconciliation deadline")
}

func (e *Executor) persistSuccess(ctx context.Context, req ToolRequest, receipt map[string]any) (map[string]any, error) {
	_, err := e.store.CommitTransaction(ctx, store.CommitRequest{
		RunID:        req.RunID,
		WorkerID:     req.WorkerID,
		FencingToken: req.FencingToken,
		LeaseTTL:     e.cfg.LeaseTTL,
		Events: []store.NewEvent{
			{
				EventType:      domain.EventToolCallCompleted,
				StepName:       req.StepName,
				IdempotencyKey: req.IdempotencyKey,
				ToolCapability: req.Capability,
				Payload: domain.RedactPayload(map[string]any{
					"tool_name": req.ToolName,
					"receipt":   receipt,
				}),
			},
		},
	})
	if err != nil {
		return nil, err
	}
	return receipt, nil
}

func (e *Executor) persistDefiniteFailure(ctx context.Context, req ToolRequest, toolErr error) error {
	failedStatus := domain.RunStatusFailed
	safeErr := domain.SanitizeErrorMessage(toolErr.Error())
	_, err := e.store.CommitTransaction(ctx, store.CommitRequest{
		RunID:        req.RunID,
		WorkerID:     req.WorkerID,
		FencingToken: req.FencingToken,
		NextStatus:   &failedStatus,
		ErrorMessage: safeErr,
		Events: []store.NewEvent{
			{
				EventType:      domain.EventToolCallFailed,
				StepName:       req.StepName,
				IdempotencyKey: req.IdempotencyKey,
				ToolCapability: req.Capability,
				Payload: domain.RedactPayload(map[string]any{
					"tool_name": req.ToolName,
					"error":     safeErr,
				}),
			},
			{
				EventType: domain.EventRunFailed,
				StepName:  req.StepName,
				Payload:   domain.RedactPayload(map[string]any{"error": safeErr}),
			},
		},
	})
	if err != nil {
		return err
	}
	return toolErr
}

func (e *Executor) enterNeedsReconciliation(ctx context.Context, req ToolRequest, reason string) error {
	reconStatus := domain.RunStatusNeedsReconciliation
	_, err := e.store.CommitTransaction(ctx, store.CommitRequest{
		RunID:        req.RunID,
		WorkerID:     req.WorkerID,
		FencingToken: req.FencingToken,
		NextStatus:   &reconStatus,
		ErrorMessage: reason,
		Events: []store.NewEvent{
			{
				EventType:      domain.EventRunNeedsReconciliation,
				StepName:       req.StepName,
				IdempotencyKey: req.IdempotencyKey,
				ToolCapability: req.Capability,
				Payload: domain.RedactPayload(map[string]any{
					"reason":    reason,
					"tool_name": req.ToolName,
					"step_name": req.StepName,
				}),
			},
		},
	})
	if err != nil {
		return err
	}
	return errors.Join(domain.ErrNeedsReconciliation, errors.New(reason))
}

func restoreRequestFromStartedEvent(req ToolRequest, started *domain.Event) ToolRequest {
	if started == nil {
		return req
	}
	req.Capability = started.ToolCapability
	if started.IdempotencyKey != "" {
		req.IdempotencyKey = started.IdempotencyKey
	}
	if started.StepName != "" {
		req.StepName = started.StepName
	}
	var meta struct {
		ToolName string         `json:"tool_name"`
		Args     map[string]any `json:"args"`
		AuthRef  string         `json:"auth_ref"`
	}
	if err := json.Unmarshal(started.Payload, &meta); err == nil {
		if meta.ToolName != "" {
			req.ToolName = meta.ToolName
		}
		if meta.Args != nil {
			req.Args = meta.Args
		}
		if meta.AuthRef != "" {
			req.AuthRef = meta.AuthRef
		}
	}
	return req
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
