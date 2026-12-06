package internal_test

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/recovery"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/retry"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store/memory"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/worker"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 12, 6, 14, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// simulatedTicketService models an external ticket backend for Phase 1 fault injection.
type simulatedTicketService struct {
	mu              sync.Mutex
	ticketsByIdem   map[string]string
	createdCount    int
	lookupCalls     int
	crashOnFirstRun bool
	return5xx       bool
	emptyLookups    int
}

func (s *simulatedTicketService) Execute(_ context.Context, req recovery.ToolRequest) recovery.ToolOutcome {
	s.mu.Lock()
	defer s.mu.Unlock()

	if req.Capability == domain.ToolCapabilityIdempotent {
		if existingID, ok := s.ticketsByIdem[req.IdempotencyKey]; ok {
			return recovery.ToolOutcome{
				Receipt: map[string]any{"ticket_id": existingID, "deduplicated": true},
			}
		}
		s.createdCount++
		ticketID := "TKT-001"
		s.ticketsByIdem[req.IdempotencyKey] = ticketID
		if s.crashOnFirstRun {
			s.crashOnFirstRun = false
			return recovery.ToolOutcome{Ambiguous: true, Err: errors.New("simulated worker crash before receipt persisted")}
		}
		return recovery.ToolOutcome{Receipt: map[string]any{"ticket_id": ticketID}}
	}

	// Non-idempotent (queryable or opaque): always creates a new downstream record if called again!
	s.createdCount++
	ticketID := "TKT-NON-IDEM"
	s.ticketsByIdem[req.IdempotencyKey] = ticketID
	if s.return5xx {
		return recovery.ToolOutcome{Ambiguous: true, Err: errors.New("downstream HTTP 502 after write")}
	}
	return recovery.ToolOutcome{Receipt: map[string]any{"ticket_id": ticketID}}
}

func (s *simulatedTicketService) Lookup(_ context.Context, req recovery.ToolRequest) recovery.LookupOutcome {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.lookupCalls++
	if s.lookupCalls <= s.emptyLookups {
		return recovery.LookupOutcome{Status: recovery.LookupStatusPendingOrUnknown}
	}
	if ticketID, ok := s.ticketsByIdem[req.IdempotencyKey]; ok {
		return recovery.LookupOutcome{
			Status:  recovery.LookupStatusConfirmedApplied,
			Receipt: map[string]any{"ticket_id": ticketID},
		}
	}
	return recovery.LookupOutcome{Status: recovery.LookupStatusConfirmedAbsent}
}

func TestCrashRecovery_IdempotentTicketTool(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	st := memory.New(clk.Now)

	run, created, err := st.CreateRun(ctx, store.CreateRunInput{
		TenantID:       "tenant-1",
		ThreadID:       "thread-1",
		TraceID:        "trace-1",
		IdempotencyKey: "req-1",
		InputPayload:   json.RawMessage(`{"issue":"gpu quota"}`),
	})
	if err != nil || !created {
		t.Fatalf("CreateRun failed: created=%v err=%v", created, err)
	}

	// Worker 1 acquires lease, writes pre-step checkpoint + tool_call_started, invokes downstream ticket API
	// which succeeds downstream, and "crashes" before persisting tool_call_completed.
	acq1, err := st.AcquireOrTakeoverLease(ctx, "worker-1", 10*time.Second)
	if err != nil {
		t.Fatalf("worker-1 lease failed: %v", err)
	}

	svc := &simulatedTicketService{
		ticketsByIdem:   make(map[string]string),
		crashOnFirstRun: true,
	}

	req := recovery.ToolRequest{
		RunID:          acq1.Run.ID,
		WorkerID:       "worker-1",
		FencingToken:   acq1.FencingToken,
		StepName:       "create_ticket",
		ToolName:       "ticket_api",
		Capability:     domain.ToolCapabilityIdempotent,
		IdempotencyKey: "idem-ticket-1",
		Args:           map[string]any{"title": "gpu quota"},
	}

	if _, err := st.CommitTransaction(ctx, store.CommitRequest{
		RunID:        run.ID,
		WorkerID:     "worker-1",
		FencingToken: acq1.FencingToken,
		Checkpoint: &store.NewCheckpoint{
			StepName:      "create_ticket",
			StateSnapshot: json.RawMessage(`{"step":"before_create_ticket"}`),
		},
		Events: []store.NewEvent{
			{
				EventType:      domain.EventToolCallStarted,
				StepName:       req.StepName,
				IdempotencyKey: req.IdempotencyKey,
				ToolCapability: req.Capability,
				Payload:        domain.RedactPayload(map[string]any{"tool": "ticket_api"}),
			},
		},
	}); err != nil {
		t.Fatalf("worker-1 intent commit failed: %v", err)
	}

	// Downstream executes & succeeds, then worker-1 dies before persisting receipt!
	_ = svc.Execute(ctx, req)

	// Lease expires; worker-2 takes over and recovers using unified ToolExecutor.
	clk.Advance(15 * time.Second)
	acq2, err := st.AcquireOrTakeoverLease(ctx, "worker-2", 10*time.Second)
	if err != nil {
		t.Fatalf("worker-2 takeover failed: %v", err)
	}
	if acq2.FencingToken != 2 {
		t.Fatalf("expected fencing_token=2 after takeover, got %d", acq2.FencingToken)
	}

	exec := recovery.NewExecutor(st, recovery.Config{
		RetryPolicy: retry.Policy{BaseDelay: 0, MaxDelay: 0, MaxAttempts: 3},
		LeaseTTL:    10 * time.Second,
		Sleep:       func(context.Context, time.Duration) error { return nil },
	})

	req.WorkerID = "worker-2"
	req.FencingToken = acq2.FencingToken
	receipt, err := exec.ExecuteOrRecover(ctx, req, acq2.Events, svc)
	if err != nil {
		t.Fatalf("worker-2 recovery failed: %v", err)
	}
	if receipt["ticket_id"] != "TKT-001" {
		t.Fatalf("unexpected receipt: %+v", receipt)
	}

	done := domain.RunStatusCompleted
	if _, err := st.CommitTransaction(ctx, store.CommitRequest{
		RunID:        run.ID,
		WorkerID:     "worker-2",
		FencingToken: acq2.FencingToken,
		NextStatus:   &done,
		Events: []store.NewEvent{
			{EventType: domain.EventRunCompleted, StepName: "finish"},
		},
	}); err != nil {
		t.Fatalf("complete run failed: %v", err)
	}

	finalRun, _ := st.GetRun(ctx, run.ID)
	if finalRun.Status != domain.RunStatusCompleted {
		t.Fatalf("expected completed run, got %s", finalRun.Status)
	}
	if svc.createdCount != 1 {
		t.Fatalf("expected exactly 1 downstream ticket, got %d", svc.createdCount)
	}

	evs, _ := st.ListEvents(ctx, run.ID)
	var sawW1Lease, sawW2Lease bool
	for _, ev := range evs {
		if ev.EventType == domain.EventLeaseAcquired && ev.WorkerID == "worker-1" && ev.FencingToken == 1 {
			sawW1Lease = true
		}
		if ev.EventType == domain.EventLeaseAcquired && ev.WorkerID == "worker-2" && ev.FencingToken == 2 {
			sawW2Lease = true
		}
	}
	if !sawW1Lease || !sawW2Lease {
		t.Fatalf("event log failed to capture full worker handoff: %+v", evs)
	}
}

func TestOwnershipFencing_LateWorkerRejected(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	st := memory.New(clk.Now)

	run, _, err := st.CreateRun(ctx, store.CreateRunInput{
		TenantID: "t1", ThreadID: "th1", TraceID: "tr1",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Worker A acquires lease (token=1), then pauses.
	acqA, err := st.AcquireOrTakeoverLease(ctx, "worker-A", 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	// Lease expires -> Worker B takes over (token=2).
	clk.Advance(15 * time.Second)
	acqB, err := st.AcquireOrTakeoverLease(ctx, "worker-B", 10*time.Second)
	if err != nil {
		t.Fatalf("worker-B takeover failed: %v", err)
	}

	eventsBeforeLateCommit, _ := st.ListEvents(ctx, run.ID)
	ckptsBeforeLateCommit, _ := st.ListCheckpoints(ctx, run.ID)

	// Worker A wakes up and attempts a late commit with stale token=1.
	_, err = st.CommitTransaction(ctx, store.CommitRequest{
		RunID:        run.ID,
		WorkerID:     "worker-A",
		FencingToken: acqA.FencingToken,
		Checkpoint: &store.NewCheckpoint{
			StepName:      "stale_step",
			StateSnapshot: json.RawMessage(`{"stale":true}`),
		},
		Events: []store.NewEvent{
			{EventType: domain.EventStepStarted, StepName: "stale_step"},
		},
	})
	if !errors.Is(err, domain.ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost for late worker A, got %v", err)
	}

	eventsAfter, _ := st.ListEvents(ctx, run.ID)
	ckptsAfter, _ := st.ListCheckpoints(ctx, run.ID)
	if len(eventsAfter) != len(eventsBeforeLateCommit) {
		t.Fatalf("expected 0 new events from late worker A, got +%d", len(eventsAfter)-len(eventsBeforeLateCommit))
	}
	if len(ckptsAfter) != len(ckptsBeforeLateCommit) {
		t.Fatalf("expected 0 new checkpoints from late worker A, got +%d", len(ckptsAfter)-len(ckptsBeforeLateCommit))
	}

	// Worker B can still commit cleanly with token=2.
	if _, err := st.CommitTransaction(ctx, store.CommitRequest{
		RunID:        run.ID,
		WorkerID:     "worker-B",
		FencingToken: acqB.FencingToken,
		Events: []store.NewEvent{
			{EventType: domain.EventStepStarted, StepName: "valid_step"},
		},
	}); err != nil {
		t.Fatalf("expected worker B commit to succeed, got %v", err)
	}
}

func TestLeaseRenewal_PreventsPrematureTakeover(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	st := memory.New(clk.Now)

	run, _, err := st.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th1", TraceID: "tr1"})
	if err != nil {
		t.Fatal(err)
	}

	acqA, err := st.AcquireOrTakeoverLease(ctx, "worker-A", 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	clk.Advance(8 * time.Second)
	if err := st.RenewLease(ctx, run.ID, "worker-A", acqA.FencingToken, 10*time.Second); err != nil {
		t.Fatalf("renew lease failed: %v", err)
	}

	// Advance 4s (12s since start, but 4s since renewal -> still valid!).
	clk.Advance(4 * time.Second)
	if _, err := st.AcquireOrTakeoverLease(ctx, "worker-B", 10*time.Second); !errors.Is(err, domain.ErrNoRunnableWork) {
		t.Fatalf("expected ErrNoRunnableWork while worker-A lease is renewed, got %v", err)
	}
}

func TestQueryableTool_DelayedReceiptNoDuplicate(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	st := memory.New(clk.Now)

	run, _, err := st.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th1", TraceID: "tr1"})
	if err != nil {
		t.Fatal(err)
	}

	acq, err := st.AcquireOrTakeoverLease(ctx, "worker-1", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	svc := &simulatedTicketService{
		ticketsByIdem: make(map[string]string),
		return5xx:     true, // Ticket created downstream, then HTTP 502 returned.
		emptyLookups:  1,    // First lookup hits propagation lag -> empty, second finds receipt!
	}

	exec := recovery.NewExecutor(st, recovery.Config{
		ReconcileMaxChecks:  3,
		ReconcilePollPolicy: retry.Policy{BaseDelay: 0, MaxDelay: 0, MaxAttempts: 3},
		LeaseTTL:            30 * time.Second,
		Sleep:               func(context.Context, time.Duration) error { return nil },
	})

	receipt, err := exec.ExecuteOrRecover(ctx, recovery.ToolRequest{
		RunID:          run.ID,
		WorkerID:       "worker-1",
		FencingToken:   acq.FencingToken,
		StepName:       "create_ticket",
		ToolName:       "legacy_ticket_api",
		Capability:     domain.ToolCapabilityQueryable,
		IdempotencyKey: "biz-ref-100",
	}, acq.Events, svc)
	if err != nil {
		t.Fatalf("expected delayed receipt recovery to succeed, got %v", err)
	}
	if receipt["ticket_id"] != "TKT-NON-IDEM" {
		t.Fatalf("unexpected receipt: %+v", receipt)
	}
	if svc.createdCount != 1 {
		t.Fatalf("expected downstream ticket creation count=1, got %d", svc.createdCount)
	}
	if svc.lookupCalls != 2 {
		t.Fatalf("expected 2 lookup checks before receipt appeared, got %d", svc.lookupCalls)
	}
}

func TestQueryableTool_ExceedsDeadlineEntersNeedsReconciliation(t *testing.T) {
	ctx := context.Background()
	st := memory.New(nil)
	run, _, _ := st.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th1", TraceID: "tr1"})
	acq, _ := st.AcquireOrTakeoverLease(ctx, "worker-1", 30*time.Second)

	svc := &simulatedTicketService{
		ticketsByIdem: make(map[string]string),
		return5xx:     true,
		emptyLookups:  99, // Never settles within polling budget.
	}

	exec := recovery.NewExecutor(st, recovery.Config{
		ReconcileMaxChecks:  2,
		ReconcilePollPolicy: retry.Policy{BaseDelay: 0, MaxDelay: 0, MaxAttempts: 2},
		LeaseTTL:            30 * time.Second,
		Sleep:               func(context.Context, time.Duration) error { return nil },
	})

	_, err := exec.ExecuteOrRecover(ctx, recovery.ToolRequest{
		RunID:          run.ID,
		WorkerID:       "worker-1",
		FencingToken:   acq.FencingToken,
		StepName:       "create_ticket",
		ToolName:       "legacy_ticket_api",
		Capability:     domain.ToolCapabilityQueryable,
		IdempotencyKey: "biz-ref-101",
	}, acq.Events, svc)
	if !errors.Is(err, domain.ErrNeedsReconciliation) {
		t.Fatalf("expected ErrNeedsReconciliation, got %v", err)
	}
	if svc.createdCount != 1 {
		t.Fatalf("must not re-send non-idempotent request without confirmed absence, got createdCount=%d", svc.createdCount)
	}
	updated, _ := st.GetRun(ctx, run.ID)
	if updated.Status != domain.RunStatusNeedsReconciliation {
		t.Fatalf("expected status needs_reconciliation, got %s", updated.Status)
	}
}

func TestOpaqueTool_EntersNeedsReconciliationWithoutRetry(t *testing.T) {
	ctx := context.Background()
	st := memory.New(nil)
	run, _, _ := st.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th1", TraceID: "tr1"})
	acq, _ := st.AcquireOrTakeoverLease(ctx, "worker-1", 30*time.Second)

	svc := &simulatedTicketService{
		ticketsByIdem: make(map[string]string),
		return5xx:     true,
	}

	exec := recovery.NewExecutor(st, recovery.DefaultConfig())
	_, err := exec.ExecuteOrRecover(ctx, recovery.ToolRequest{
		RunID:        run.ID,
		WorkerID:     "worker-1",
		FencingToken: acq.FencingToken,
		StepName:     "opaque_write",
		ToolName:     "opaque_api",
		Capability:   domain.ToolCapabilityOpaque,
	}, acq.Events, svc)
	if !errors.Is(err, domain.ErrNeedsReconciliation) {
		t.Fatalf("expected ErrNeedsReconciliation, got %v", err)
	}
	if svc.createdCount != 1 {
		t.Fatalf("expected single execution for opaque tool, got %d", svc.createdCount)
	}
}

func TestWorkerPool_GracefulShutdownAndExecution(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	st := memory.New(nil)
	run, _, err := st.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th1", TraceID: "tr1"})
	if err != nil {
		t.Fatal(err)
	}

	pool := worker.NewPool(st, func(ctx context.Context, workerID string, acq *store.LeaseAcquisition, s store.RunStore) error {
		done := domain.RunStatusCompleted
		_, commitErr := s.CommitTransaction(ctx, store.CommitRequest{
			RunID:        acq.Run.ID,
			WorkerID:     workerID,
			FencingToken: acq.FencingToken,
			NextStatus:   &done,
			Events:       []store.NewEvent{{EventType: domain.EventRunCompleted, StepName: "done"}},
		})
		cancel()
		return commitErr
	}, worker.Config{
		Concurrency:   2,
		LeaseTTL:      5 * time.Second,
		RenewInterval: time.Second,
		PollInterval:  10 * time.Millisecond,
	})

	if err := pool.Run(ctx); err != nil {
		t.Fatalf("pool run failed: %v", err)
	}
	got, _ := st.GetRun(context.Background(), run.ID)
	if got.Status != domain.RunStatusCompleted {
		t.Fatalf("expected completed, got %s", got.Status)
	}
}

func TestRetryPolicy_ExponentialBackoffWithJitter(t *testing.T) {
	p := retry.Policy{BaseDelay: 100 * time.Millisecond, MaxDelay: 500 * time.Millisecond}
	if d := p.Delay(0, nil); d != 100*time.Millisecond {
		t.Fatalf("attempt 0 expected 100ms, got %v", d)
	}
	if d := p.Delay(1, nil); d != 200*time.Millisecond {
		t.Fatalf("attempt 1 expected 200ms, got %v", d)
	}
	if d := p.Delay(5, nil); d != 500*time.Millisecond {
		t.Fatalf("attempt 5 expected capped 500ms, got %v", d)
	}

	rng := rand.New(rand.NewSource(42))
	for i := 0; i < 20; i++ {
		d := p.Delay(2, rng)
		if d < 0 || d > 400*time.Millisecond {
			t.Fatalf("jittered delay out of range [0, 400ms]: %v", d)
		}
	}
}
