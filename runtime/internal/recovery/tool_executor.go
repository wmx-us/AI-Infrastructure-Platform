// Package recovery implements atomic tool-call claiming, in-flight concurrent
// coordination, and unified crash-takeover decision logic per ADR-0003, ADR-0005, and ADR-0007.
package recovery

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"sync"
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
	CallTimeout    time.Duration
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

// Config configures retry/reconciliation deadlines, in-flight waits, and sleep behavior.
type Config struct {
	RetryPolicy         retry.Policy
	ReconcileMaxChecks  int
	ReconcilePollPolicy retry.Policy
	InFlightWaitTimeout time.Duration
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
		InFlightWaitTimeout: 5 * time.Second,
		LeaseTTL:            30 * time.Second,
		Sleep:               sleepWithContext,
	}
}

type flightKey struct {
	runID          string
	idempotencyKey string
	fencingToken   int64
}

type flightState struct {
	done chan struct{}
}

// Executor coordinates atomic tool claiming, in-flight waiting, and unified 3-way recovery.
type Executor struct {
	store    store.RunStore
	cfg      Config
	mu       sync.Mutex
	inFlight map[flightKey]*flightState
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
	if cfg.InFlightWaitTimeout <= 0 {
		cfg.InFlightWaitTimeout = 5 * time.Second
	}
	return &Executor{
		store:    s,
		cfg:      cfg,
		inFlight: make(map[flightKey]*flightState),
	}
}

func (e *Executor) startFlight(k flightKey) func() {
	e.mu.Lock()
	fs := &flightState{done: make(chan struct{})}
	e.inFlight[k] = fs
	e.mu.Unlock()
	return func() {
		e.mu.Lock()
		delete(e.inFlight, k)
		close(fs.done)
		e.mu.Unlock()
	}
}

func (e *Executor) getFlight(k flightKey) *flightState {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.inFlight[k]
}

// ToolExecutionResult captures both the recovered/produced receipt and execution provenance.
type ToolExecutionResult struct {
	Receipt          map[string]any
	ReusedReceipt    bool
	DidExecuteDriver bool
}

type driverExecTracker struct {
	inner    ToolDriver
	executed bool
}

func (t *driverExecTracker) Execute(ctx context.Context, req ToolRequest) ToolOutcome {
	t.executed = true
	return t.inner.Execute(ctx, req)
}

func (t *driverExecTracker) Lookup(ctx context.Context, req ToolRequest) LookupOutcome {
	return t.inner.Lookup(ctx, req)
}

// ExecuteOrRecover atomically claims or loads a tool call from the store.
// Overlapping concurrent calls under the same active lease wait for the in-flight execution
// rather than entering crash-takeover recovery prematurely.
func (e *Executor) ExecuteOrRecover(ctx context.Context, req ToolRequest, driver ToolDriver) (map[string]any, error) {
	res, err := e.ExecuteOrRecoverDetailed(ctx, req, driver)
	if err != nil {
		return nil, err
	}
	return res.Receipt, nil
}

// ExecuteOrRecoverDetailed behaves identically to ExecuteOrRecover while reporting
// whether an already-persisted tool receipt was reused and whether driver.Execute ran.
func (e *Executor) ExecuteOrRecoverDetailed(ctx context.Context, req ToolRequest, driver ToolDriver) (ToolExecutionResult, error) {
	if err := ctx.Err(); err != nil {
		return ToolExecutionResult{}, err
	}
	if req.IdempotencyKey == "" {
		req.IdempotencyKey = fmt.Sprintf("%s:%s", req.RunID, req.StepName)
	}
	trackedDriver := &driverExecTracker{inner: driver}

	claimPayload := domain.RedactPayload(map[string]any{
		"tool_name": req.ToolName,
		"args":      req.Args,
		"auth_ref":  req.AuthRef,
	})
	claimReq := store.ClaimToolCallRequest{
		RunID:          req.RunID,
		WorkerID:       req.WorkerID,
		FencingToken:   req.FencingToken,
		StepName:       req.StepName,
		ToolName:       req.ToolName,
		Capability:     req.Capability,
		IdempotencyKey: req.IdempotencyKey,
		Payload:        claimPayload,
		LeaseTTL:       e.cfg.LeaseTTL,
	}

	claim, err := e.store.ClaimOrLoadToolCall(ctx, claimReq)
	if err != nil {
		return ToolExecutionResult{DidExecuteDriver: false}, err
	}

	switch claim.Status {
	case store.ToolClaimCompleted:
		return ToolExecutionResult{Receipt: claim.Receipt, ReusedReceipt: true, DidExecuteDriver: false}, nil

	case store.ToolClaimAlreadyStarted, store.ToolClaimRecoveryInFlight:
		rec, err := e.waitForSameLeaseCompletion(ctx, req, claimReq)
		if err != nil {
			return ToolExecutionResult{DidExecuteDriver: false}, err
		}
		return ToolExecutionResult{Receipt: rec, ReusedReceipt: true, DidExecuteDriver: false}, nil

	case store.ToolClaimRecoveryAcquired:
		finishFlight := e.startFlight(flightKey{
			runID:          req.RunID,
			idempotencyKey: req.IdempotencyKey,
			fencingToken:   req.FencingToken,
		})
		defer finishFlight()
		// True lease takeover (StartedEvent.FencingToken < req.FencingToken): restore persisted intent and recover.
		req = restoreRequestFromStartedEvent(req, claim.StartedEvent)

	case store.ToolClaimAcquired:
		finishFlight := e.startFlight(flightKey{
			runID:          req.RunID,
			idempotencyKey: req.IdempotencyKey,
			fencingToken:   req.FencingToken,
		})
		defer finishFlight()

		if err := ctx.Err(); err != nil {
			return ToolExecutionResult{DidExecuteDriver: false}, err
		}
		callStart := time.Now().UTC()
		callCtx, cancelCall := withOptionalTimeout(ctx, req.CallTimeout)
		outcome := trackedDriver.Execute(callCtx, req)
		cancelCall()
		if outcome.Err == nil && !outcome.Ambiguous {
			rec, err := e.persistSuccess(ctx, req, outcome.Receipt, time.Since(callStart).Milliseconds())
			return ToolExecutionResult{Receipt: rec, ReusedReceipt: false, DidExecuteDriver: trackedDriver.executed}, err
		}
		if outcome.Err != nil && !outcome.Ambiguous {
			return ToolExecutionResult{DidExecuteDriver: trackedDriver.executed}, e.persistDefiniteFailure(ctx, req, outcome.Err)
		}
	}

	switch req.Capability {
	case domain.ToolCapabilityIdempotent:
		rec, err := e.recoverIdempotent(ctx, req, trackedDriver)
		return ToolExecutionResult{Receipt: rec, ReusedReceipt: false, DidExecuteDriver: trackedDriver.executed}, err
	case domain.ToolCapabilityQueryable:
		rec, err := e.recoverQueryable(ctx, req, trackedDriver)
		return ToolExecutionResult{Receipt: rec, ReusedReceipt: false, DidExecuteDriver: trackedDriver.executed}, err
	case domain.ToolCapabilityOpaque:
		return ToolExecutionResult{DidExecuteDriver: trackedDriver.executed}, e.enterNeedsReconciliation(ctx, req, "opaque tool outcome unknown; automatic retry forbidden")
	default:
		return ToolExecutionResult{DidExecuteDriver: trackedDriver.executed}, e.enterNeedsReconciliation(ctx, req, fmt.Sprintf("unknown tool capability %q", req.Capability))
	}
}

func (e *Executor) waitForSameLeaseCompletion(
	ctx context.Context,
	req ToolRequest,
	claimReq store.ClaimToolCallRequest,
) (map[string]any, error) {
	fk := flightKey{
		runID:          req.RunID,
		idempotencyKey: req.IdempotencyKey,
		fencingToken:   req.FencingToken,
	}
	deadline := time.NewTimer(e.cfg.InFlightWaitTimeout)
	defer deadline.Stop()

	if fs := e.getFlight(fk); fs != nil {
		select {
		case <-fs.done:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-deadline.C:
			return nil, domain.ErrToolInFlight
		}
		recheck, err := e.store.ClaimOrLoadToolCall(ctx, claimReq)
		if err != nil {
			return nil, err
		}
		if recheck.Status == store.ToolClaimCompleted {
			return recheck.Receipt, nil
		}
		return nil, domain.ErrToolInFlight
	}

	// Cross-executor or out-of-band same-lease call: poll briefly until completion or timeout.
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-deadline.C:
			return nil, domain.ErrToolInFlight
		default:
		}
		if err := e.cfg.Sleep(ctx, 10*time.Millisecond); err != nil {
			return nil, err
		}
		recheck, err := e.store.ClaimOrLoadToolCall(ctx, claimReq)
		if err != nil {
			return nil, err
		}
		if recheck.Status == store.ToolClaimCompleted {
			return recheck.Receipt, nil
		}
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
		callStart := time.Now().UTC()
		callCtx, cancelCall := withOptionalTimeout(ctx, req.CallTimeout)
		outcome := driver.Execute(callCtx, req)
		cancelCall()
		if outcome.Err == nil && !outcome.Ambiguous {
			return e.persistSuccess(ctx, req, outcome.Receipt, time.Since(callStart).Milliseconds())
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
		lookupStart := time.Now().UTC()
		lookupCtx, cancelLookup := withOptionalTimeout(ctx, req.CallTimeout)
		lookup := driver.Lookup(lookupCtx, req)
		cancelLookup()
		if lookup.Err == nil {
			switch lookup.Status {
			case LookupStatusConfirmedApplied:
				return e.persistSuccess(ctx, req, lookup.Receipt, time.Since(lookupStart).Milliseconds())

			case LookupStatusConfirmedAbsent:
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				callStart := time.Now().UTC()
				callCtx, cancelCall := withOptionalTimeout(ctx, req.CallTimeout)
				outcome := driver.Execute(callCtx, req)
				cancelCall()
				if outcome.Err == nil && !outcome.Ambiguous {
					return e.persistSuccess(ctx, req, outcome.Receipt, time.Since(callStart).Milliseconds())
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

func (e *Executor) persistSuccess(ctx context.Context, req ToolRequest, receipt map[string]any, latencyMs int64) (map[string]any, error) {
	if latencyMs < 0 {
		latencyMs = 0
	}
	workKey := fmt.Sprintf("tool:%s:%s:%s", req.RunID, req.StepName, req.IdempotencyKey)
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
					"tool_name":  req.ToolName,
					"receipt":    receipt,
					"latency_ms": latencyMs,
					"work_key":   workKey,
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
	failPayload := map[string]any{
		"tool_name": req.ToolName,
		"error":     safeErr,
	}
	if errors.Is(toolErr, context.DeadlineExceeded) {
		failPayload["error_code"] = "timeout"
	} else if errors.Is(toolErr, context.Canceled) {
		failPayload["error_code"] = "cancelled"
	}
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
				Payload:        domain.RedactPayload(failPayload),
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
	dec := json.NewDecoder(bytes.NewReader(started.Payload))
	dec.UseNumber()
	if err := dec.Decode(&meta); err == nil {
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

func withOptionalTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if d <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, d)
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
