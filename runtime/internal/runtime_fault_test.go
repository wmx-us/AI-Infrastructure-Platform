package internal_test

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand"
	"strings"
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
	executeCalls    int
	lookupCalls     int
	crashOnFirstRun bool
	return5xx       bool
	emptyLookups    int
	lookupErr       error
	forceLookupStat recovery.LookupStatus
	onExecute       func()
}

func (s *simulatedTicketService) Execute(ctx context.Context, req recovery.ToolRequest) recovery.ToolOutcome {
	if ctx.Err() != nil {
		return recovery.ToolOutcome{Ambiguous: true, Err: ctx.Err()}
	}
	if s.onExecute != nil {
		s.onExecute()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.executeCalls++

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

	s.createdCount++
	ticketID := "TKT-NON-IDEM"
	s.ticketsByIdem[req.IdempotencyKey] = ticketID
	if s.return5xx {
		return recovery.ToolOutcome{Ambiguous: true, Err: errors.New("downstream HTTP 502 after write")}
	}
	return recovery.ToolOutcome{Receipt: map[string]any{"ticket_id": ticketID}}
}

func (s *simulatedTicketService) Lookup(ctx context.Context, req recovery.ToolRequest) recovery.LookupOutcome {
	if ctx.Err() != nil {
		return recovery.LookupOutcome{Status: recovery.LookupStatusPendingOrUnknown, Err: ctx.Err()}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.lookupCalls++
	if s.lookupErr != nil {
		return recovery.LookupOutcome{Status: s.forceLookupStat, Err: s.lookupErr}
	}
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

func countEventType(evs []domain.Event, eventType domain.EventType) int {
	n := 0
	for _, ev := range evs {
		if ev.EventType == eventType {
			n++
		}
	}
	return n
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
	}); err != nil {
		t.Fatalf("worker-1 checkpoint failed: %v", err)
	}

	if _, err := st.ClaimOrLoadToolCall(ctx, store.ClaimToolCallRequest{
		RunID:          run.ID,
		WorkerID:       "worker-1",
		FencingToken:   acq1.FencingToken,
		StepName:       req.StepName,
		ToolName:       req.ToolName,
		Capability:     req.Capability,
		IdempotencyKey: req.IdempotencyKey,
		Payload:        json.RawMessage(`{"tool_name":"ticket_api"}`),
	}); err != nil {
		t.Fatalf("worker-1 claim failed: %v", err)
	}

	// Downstream executes & succeeds, then worker-1 crashes before persisting tool_call_completed.
	_ = svc.Execute(ctx, req)

	clk.Advance(15 * time.Second)
	acq2, err := st.AcquireOrTakeoverLease(ctx, "worker-2", 10*time.Second)
	if err != nil {
		t.Fatalf("worker-2 takeover failed: %v", err)
	}
	if acq2.FencingToken != 2 {
		t.Fatalf("expected fencing_token=2 after takeover, got %d", acq2.FencingToken)
	}

	exec := recovery.NewExecutor(st, recovery.Config{
		RetryPolicy: retry.Policy{BaseDelay: 0, MaxDelay: 0, MaxAttempts: 3, DisableJitter: true},
		LeaseTTL:    10 * time.Second,
		Sleep:       func(context.Context, time.Duration) error { return nil },
	})

	req.WorkerID = "worker-2"
	req.FencingToken = acq2.FencingToken
	receipt, err := exec.ExecuteOrRecover(ctx, req, svc)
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
		Events:       []store.NewEvent{{EventType: domain.EventRunCompleted, StepName: "finish"}},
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
	if countEventType(evs, domain.EventToolCallCompleted) != 1 {
		t.Fatalf("expected 1 tool_call_completed event, got %d", countEventType(evs, domain.EventToolCallCompleted))
	}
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

func TestToolClaim_OverlappingConcurrentOpaqueCallsExecuteOnce(t *testing.T) {
	ctx := context.Background()
	st := memory.New(nil)
	run, _, _ := st.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th1", TraceID: "tr1"})
	acq, _ := st.AcquireOrTakeoverLease(ctx, "worker-1", 30*time.Second)

	execStarted := make(chan struct{})
	releaseExec := make(chan struct{})
	svc := &simulatedTicketService{
		ticketsByIdem: make(map[string]string),
		onExecute: func() {
			close(execStarted)
			<-releaseExec
		},
	}
	exec := recovery.NewExecutor(st, recovery.DefaultConfig())

	req := recovery.ToolRequest{
		RunID:          run.ID,
		WorkerID:       "worker-1",
		FencingToken:   acq.FencingToken,
		StepName:       "create_ticket",
		ToolName:       "opaque_ticket_api",
		Capability:     domain.ToolCapabilityOpaque,
		IdempotencyKey: "shared-opaque-op",
	}

	type result struct {
		receipt map[string]any
		err     error
	}
	ch1 := make(chan result, 1)
	ch2 := make(chan result, 1)

	go func() {
		r, err := exec.ExecuteOrRecover(ctx, req, svc)
		ch1 <- result{receipt: r, err: err}
	}()

	<-execStarted
	// Start overlapping second call while first call is actively executing inside driver.Execute.
	go func() {
		r, err := exec.ExecuteOrRecover(ctx, req, svc)
		ch2 <- result{receipt: r, err: err}
	}()

	time.Sleep(20 * time.Millisecond)
	close(releaseExec)

	res1 := <-ch1
	res2 := <-ch2
	if res1.err != nil || res2.err != nil {
		t.Fatalf("overlapping opaque calls failed: err1=%v err2=%v", res1.err, res2.err)
	}
	if res1.receipt["ticket_id"] != "TKT-NON-IDEM" || res2.receipt["ticket_id"] != "TKT-NON-IDEM" {
		t.Fatalf("unexpected receipts: r1=%v r2=%v", res1.receipt, res2.receipt)
	}

	done := domain.RunStatusCompleted
	if _, err := st.CommitTransaction(ctx, store.CommitRequest{
		RunID:        run.ID,
		WorkerID:     "worker-1",
		FencingToken: acq.FencingToken,
		NextStatus:   &done,
		Events:       []store.NewEvent{{EventType: domain.EventRunCompleted, StepName: "finish"}},
	}); err != nil {
		t.Fatalf("complete run failed: %v", err)
	}

	if svc.createdCount != 1 || svc.executeCalls != 1 {
		t.Fatalf("expected single downstream execution, got created=%d executeCalls=%d", svc.createdCount, svc.executeCalls)
	}
	finalRun, _ := st.GetRun(ctx, run.ID)
	if finalRun.Status != domain.RunStatusCompleted {
		t.Fatalf("expected RunStatusCompleted, got %s", finalRun.Status)
	}
	evs, _ := st.ListEvents(ctx, run.ID)
	if countEventType(evs, domain.EventToolCallStarted) != 1 || countEventType(evs, domain.EventToolCallCompleted) != 1 {
		t.Fatalf("expected 1 started and 1 completed event, got started=%d completed=%d",
			countEventType(evs, domain.EventToolCallStarted), countEventType(evs, domain.EventToolCallCompleted))
	}
}

func TestWorkerPool_TaskTypeRoutingIsolatesBusinessRuns(t *testing.T) {
	ctx := context.Background()
	st := memory.New(nil)

	bizRun, _, err := st.CreateRun(ctx, store.CreateRunInput{
		TenantID: "t1", ThreadID: "th-biz", TraceID: "tr-biz", TaskType: "ticket_agent",
	})
	if err != nil {
		t.Fatal(err)
	}
	demoRun, _, err := st.CreateRun(ctx, store.CreateRunInput{
		TenantID: "t1", ThreadID: "th-demo", TraceID: "tr-demo", TaskType: "demo_echo",
	})
	if err != nil {
		t.Fatal(err)
	}

	pool := worker.NewPool(st, func(execCtx context.Context, workerID string, acq *store.LeaseAcquisition, s store.RunStore) error {
		done := domain.RunStatusCompleted
		_, commitErr := s.CommitTransaction(execCtx, store.CommitRequest{
			RunID:        acq.Run.ID,
			WorkerID:     workerID,
			FencingToken: acq.FencingToken,
			NextStatus:   &done,
			Events:       []store.NewEvent{{EventType: domain.EventRunCompleted, StepName: "done"}},
		})
		return commitErr
	}, worker.Config{
		LeaseTTL:  5 * time.Second,
		TaskTypes: []string{"demo_echo"},
	})

	worked, err := pool.StepOnce(ctx, "demo-worker")
	if err != nil || !worked {
		t.Fatalf("expected demo worker to claim demo run: worked=%v err=%v", worked, err)
	}
	workedAgain, err := pool.StepOnce(ctx, "demo-worker")
	if err != nil || workedAgain {
		t.Fatalf("demo worker must NOT claim business run: worked=%v err=%v", workedAgain, err)
	}

	gotDemo, _ := st.GetRun(ctx, demoRun.ID)
	gotBiz, _ := st.GetRun(ctx, bizRun.ID)
	if gotDemo.Status != domain.RunStatusCompleted {
		t.Fatalf("expected demo run completed, got %s", gotDemo.Status)
	}
	if gotBiz.Status != domain.RunStatusQueued {
		t.Fatalf("expected business run to remain queued, got %s", gotBiz.Status)
	}
}

func TestSanitization_Preserves64BitIntegersAndRejectsMalformedJSON(t *testing.T) {
	ctx := context.Background()
	st := memory.New(nil)

	if _, _, err := st.CreateRun(ctx, store.CreateRunInput{
		TenantID: "t1", ThreadID: "th1", TraceID: "tr1",
		InputPayload: json.RawMessage(`{"order_id":9007199254740993`), // malformed JSON
	}); !errors.Is(err, domain.ErrInvalidJSON) {
		t.Fatalf("expected ErrInvalidJSON on malformed input_payload, got %v", err)
	}

	run, _, err := st.CreateRun(ctx, store.CreateRunInput{
		TenantID: "t1", ThreadID: "th1", TraceID: "tr1",
		InputPayload: json.RawMessage(`{"order_id":9007199254740993,"api_key":"secret"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(run.InputPayload), "9007199254740993") {
		t.Fatalf("64-bit integer precision lost in InputPayload: %s", run.InputPayload)
	}

	acq, _ := st.AcquireOrTakeoverLease(ctx, "worker-1", 30*time.Second)

	if _, err := st.CommitTransaction(ctx, store.CommitRequest{
		RunID:        run.ID,
		WorkerID:     "worker-1",
		FencingToken: acq.FencingToken,
		Checkpoint: &store.NewCheckpoint{
			StepName:      "bad",
			StateSnapshot: json.RawMessage(`not-json`),
		},
	}); !errors.Is(err, domain.ErrInvalidJSON) {
		t.Fatalf("expected ErrInvalidJSON on malformed checkpoint snapshot, got %v", err)
	}

	if _, err := st.CommitTransaction(ctx, store.CommitRequest{
		RunID:        run.ID,
		WorkerID:     "worker-1",
		FencingToken: acq.FencingToken,
		Checkpoint: &store.NewCheckpoint{
			StepName:      "step1",
			StateSnapshot: json.RawMessage(`{"order_id":9007199254740993,"token":"raw-secret"}`),
			PendingWrites: json.RawMessage(`[{"order_id":9007199254740993,"secret":"s"}]`),
		},
		Events: []store.NewEvent{
			{
				EventType:      domain.EventToolCallCompleted,
				StepName:       "step1",
				IdempotencyKey: "k-big",
				ToolCapability: domain.ToolCapabilityIdempotent,
				Payload:        json.RawMessage(`{"tool_name":"t","receipt":{"order_id":9007199254740993}}`),
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	evs, _ := st.ListEvents(ctx, run.ID)
	ckpts, _ := st.ListCheckpoints(ctx, run.ID)
	lastEv := evs[len(evs)-1]
	if !strings.Contains(string(lastEv.Payload), "9007199254740993") {
		t.Fatalf("64-bit integer precision lost in event payload: %s", lastEv.Payload)
	}
	if !strings.Contains(string(ckpts[0].StateSnapshot), "9007199254740993") ||
		!strings.Contains(string(ckpts[0].PendingWrites), "9007199254740993") {
		t.Fatalf("64-bit integer precision lost in checkpoint: snap=%s pw=%s", ckpts[0].StateSnapshot, ckpts[0].PendingWrites)
	}

	// Replaying the completed tool call must also preserve 64-bit integer precision in Receipt.
	claim, err := st.ClaimOrLoadToolCall(ctx, store.ClaimToolCallRequest{
		RunID:          run.ID,
		WorkerID:       "worker-1",
		FencingToken:   acq.FencingToken,
		StepName:       "step1",
		ToolName:       "t",
		Capability:     domain.ToolCapabilityIdempotent,
		IdempotencyKey: "k-big",
	})
	if err != nil {
		t.Fatal(err)
	}
	replayedJSON, _ := json.Marshal(claim.Receipt)
	if !strings.Contains(string(replayedJSON), "9007199254740993") {
		t.Fatalf("64-bit integer precision lost on receipt replay: %s", replayedJSON)
	}
}

func TestWorkerPool_LeaseLostCancelsHandlerContext(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	st := memory.New(clk.Now)

	_, _, err := st.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th1", TraceID: "tr1"})
	if err != nil {
		t.Fatal(err)
	}

	enteredHandler := make(chan struct{})
	takeoverDone := make(chan struct{})
	svc := &simulatedTicketService{ticketsByIdem: make(map[string]string)}
	var handlerCtxErr error

	pool := worker.NewPool(st, func(execCtx context.Context, workerID string, acq *store.LeaseAcquisition, s store.RunStore) error {
		close(enteredHandler)
		<-takeoverDone
		// Wait for heartbeat to observe ErrLeaseLost and cancel execCtx.
		select {
		case <-execCtx.Done():
			handlerCtxErr = execCtx.Err()
		case <-time.After(time.Second):
			return errors.New("timed out waiting for lease-loss context cancellation")
		}
		// Any downstream call using cancelled execCtx must not execute.
		exec := recovery.NewExecutor(s, recovery.DefaultConfig())
		_, _ = exec.ExecuteOrRecover(execCtx, recovery.ToolRequest{
			RunID:          acq.Run.ID,
			WorkerID:       workerID,
			FencingToken:   acq.FencingToken,
			StepName:       "post_loss_step",
			ToolName:       "ticket_api",
			Capability:     domain.ToolCapabilityIdempotent,
			IdempotencyKey: "post-loss-key",
		}, svc)
		return handlerCtxErr
	}, worker.Config{
		LeaseTTL:      50 * time.Millisecond,
		RenewInterval: 10 * time.Millisecond,
	})

	stepDone := make(chan error, 1)
	go func() {
		_, err := pool.StepOnce(ctx, "worker-old")
		stepDone <- err
	}()

	<-enteredHandler
	clk.Advance(100 * time.Millisecond)
	if _, err := st.AcquireOrTakeoverLease(ctx, "worker-new", 10*time.Second); err != nil {
		t.Fatalf("worker-new takeover failed: %v", err)
	}
	close(takeoverDone)

	if err := <-stepDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from cancelled handler, got %v", err)
	}
	if !errors.Is(handlerCtxErr, context.Canceled) {
		t.Fatalf("expected execCtx cancelled on lease loss, got %v", handlerCtxErr)
	}
	if svc.executeCalls != 0 {
		t.Fatalf("expected 0 tool executions after lease loss cancellation, got %d", svc.executeCalls)
	}
}

func TestRecovery_UsesPersistedToolCapabilityAndIgnoresLookupErr(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	st := memory.New(clk.Now)

	run, _, _ := st.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th1", TraceID: "tr1"})
	acq1, _ := st.AcquireOrTakeoverLease(ctx, "worker-1", 10*time.Second)

	// Persist started intent as OPAQUE, then simulate takeover where caller mistakenly passes IDEMPOTENT.
	if _, err := st.ClaimOrLoadToolCall(ctx, store.ClaimToolCallRequest{
		RunID:          run.ID,
		WorkerID:       "worker-1",
		FencingToken:   acq1.FencingToken,
		StepName:       "step_opaque",
		ToolName:       "persisted_opaque_api",
		Capability:     domain.ToolCapabilityOpaque,
		IdempotencyKey: "op-opaque",
		Payload:        json.RawMessage(`{"tool_name":"persisted_opaque_api"}`),
	}); err != nil {
		t.Fatal(err)
	}

	clk.Advance(15 * time.Second)
	acq2, _ := st.AcquireOrTakeoverLease(ctx, "worker-2", 10*time.Second)

	svc := &simulatedTicketService{ticketsByIdem: make(map[string]string)}
	exec := recovery.NewExecutor(st, recovery.DefaultConfig())
	_, err := exec.ExecuteOrRecover(ctx, recovery.ToolRequest{
		RunID:          run.ID,
		WorkerID:       "worker-2",
		FencingToken:   acq2.FencingToken,
		StepName:       "step_opaque",
		ToolName:       "wrong_caller_name",
		Capability:     domain.ToolCapabilityIdempotent, // Mismatched caller capability; must obey persisted OPAQUE!
		IdempotencyKey: "op-opaque",
	}, svc)
	if !errors.Is(err, domain.ErrNeedsReconciliation) {
		t.Fatalf("expected ErrNeedsReconciliation honoring persisted opaque capability, got %v", err)
	}
	if svc.executeCalls != 0 {
		t.Fatalf("expected 0 retries when persisted capability is opaque, got %d", svc.executeCalls)
	}

	// Subtest: queryable driver returning BOTH LookupStatusConfirmedAbsent AND non-nil Err must NOT re-send.
	run2, _, _ := st.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th2", TraceID: "tr2"})
	acq3, _ := st.AcquireOrTakeoverLease(ctx, "worker-3", 30*time.Second)
	svc2 := &simulatedTicketService{
		ticketsByIdem:   make(map[string]string),
		return5xx:       true,
		lookupErr:       errors.New("lookup transport error"),
		forceLookupStat: recovery.LookupStatusConfirmedAbsent,
	}
	exec2 := recovery.NewExecutor(st, recovery.Config{
		ReconcileMaxChecks:  2,
		ReconcilePollPolicy: retry.Policy{BaseDelay: 0, MaxDelay: 0, MaxAttempts: 2, DisableJitter: true},
		LeaseTTL:            30 * time.Second,
		Sleep:               func(context.Context, time.Duration) error { return nil },
	})
	_, err = exec2.ExecuteOrRecover(ctx, recovery.ToolRequest{
		RunID:          run2.ID,
		WorkerID:       "worker-3",
		FencingToken:   acq3.FencingToken,
		StepName:       "queryable_step",
		ToolName:       "legacy_api",
		Capability:     domain.ToolCapabilityQueryable,
		IdempotencyKey: "op-query-err",
	}, svc2)
	if !errors.Is(err, domain.ErrNeedsReconciliation) {
		t.Fatalf("expected ErrNeedsReconciliation when lookup returns error, got %v", err)
	}
	if svc2.executeCalls != 1 {
		t.Fatalf("must not re-send when lookup returned Err alongside ConfirmedAbsent; executeCalls=%d", svc2.executeCalls)
	}
}

func TestSanitization_StoreBoundaryEnforcesAllowlistAndRedaction(t *testing.T) {
	ctx := context.Background()
	st := memory.New(nil)

	run, _, err := st.CreateRun(ctx, store.CreateRunInput{
		TenantID:     "t1",
		ThreadID:     "th1",
		TraceID:      "tr1",
		InputPayload: json.RawMessage(`{"query":"hello","api_key":"secret-123","nested":{"authorization":"Bearer topsecret"}}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(run.InputPayload), "secret-123") || strings.Contains(string(run.InputPayload), "topsecret") {
		t.Fatalf("input payload was not redacted at store boundary: %s", run.InputPayload)
	}

	acq, _ := st.AcquireOrTakeoverLease(ctx, "worker-1", 30*time.Second)
	failed := domain.RunStatusFailed
	_, err = st.CommitTransaction(ctx, store.CommitRequest{
		RunID:        run.ID,
		WorkerID:     "worker-1",
		FencingToken: acq.FencingToken,
		NextStatus:   &failed,
		ErrorMessage: "upstream failed with Bearer abc.def.ghi and sk-1234567890abcdef",
		Checkpoint: &store.NewCheckpoint{
			StepName:      "step1",
			StateSnapshot: json.RawMessage(`{"token":"raw-jwt","safe":"ok"}`),
			PendingWrites: json.RawMessage(`[{"secret":"p-secret","step":"s1"}]`),
		},
		Events: []store.NewEvent{
			{
				EventType:      domain.EventToolCallFailed,
				StepName:       "step1",
				IdempotencyKey: "k1",
				ToolCapability: domain.ToolCapabilityIdempotent,
				Payload:        json.RawMessage(`{"tool_name":"t","error":"Bearer mysecret","unlisted_field":"must_be_dropped"}`),
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	gotRun, _ := st.GetRun(ctx, run.ID)
	if strings.Contains(gotRun.ErrorMessage, "abc.def.ghi") || strings.Contains(gotRun.ErrorMessage, "sk-1234567890abcdef") {
		t.Fatalf("error message leaked credentials: %s", gotRun.ErrorMessage)
	}
	evs, _ := st.ListEvents(ctx, run.ID)
	lastEv := evs[len(evs)-1]
	if strings.Contains(string(lastEv.Payload), "unlisted_field") || strings.Contains(string(lastEv.Payload), "mysecret") {
		t.Fatalf("event payload bypassed allowlist or redaction: %s", lastEv.Payload)
	}
	ckpts, _ := st.ListCheckpoints(ctx, run.ID)
	if strings.Contains(string(ckpts[0].StateSnapshot), "raw-jwt") || strings.Contains(string(ckpts[0].PendingWrites), "p-secret") {
		t.Fatalf("checkpoint leaked secrets: snap=%s pw=%s", ckpts[0].StateSnapshot, ckpts[0].PendingWrites)
	}
}

func TestOwnershipFencing_LateWorkerRejected(t *testing.T) {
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

	clk.Advance(15 * time.Second)
	acqB, err := st.AcquireOrTakeoverLease(ctx, "worker-B", 10*time.Second)
	if err != nil {
		t.Fatalf("worker-B takeover failed: %v", err)
	}

	eventsBeforeLateCommit, _ := st.ListEvents(ctx, run.ID)
	ckptsBeforeLateCommit, _ := st.ListCheckpoints(ctx, run.ID)

	_, err = st.CommitTransaction(ctx, store.CommitRequest{
		RunID:        run.ID,
		WorkerID:     "worker-A",
		FencingToken: acqA.FencingToken,
		Checkpoint: &store.NewCheckpoint{
			StepName:      "stale_step",
			StateSnapshot: json.RawMessage(`{"stale":true}`),
		},
		Events: []store.NewEvent{{EventType: domain.EventStepStarted, StepName: "stale_step"}},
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

	if _, err := st.CommitTransaction(ctx, store.CommitRequest{
		RunID:        run.ID,
		WorkerID:     "worker-B",
		FencingToken: acqB.FencingToken,
		Events:       []store.NewEvent{{EventType: domain.EventStepStarted, StepName: "valid_step"}},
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
		return5xx:     true,
		emptyLookups:  1,
	}

	exec := recovery.NewExecutor(st, recovery.Config{
		ReconcileMaxChecks:  3,
		ReconcilePollPolicy: retry.Policy{BaseDelay: 0, MaxDelay: 0, MaxAttempts: 3, DisableJitter: true},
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
	}, svc)
	if err != nil {
		t.Fatalf("expected delayed receipt recovery to succeed, got %v", err)
	}
	if receipt["ticket_id"] != "TKT-NON-IDEM" {
		t.Fatalf("unexpected receipt: %+v", receipt)
	}

	done := domain.RunStatusCompleted
	if _, err := st.CommitTransaction(ctx, store.CommitRequest{
		RunID:        run.ID,
		WorkerID:     "worker-1",
		FencingToken: acq.FencingToken,
		NextStatus:   &done,
		Events:       []store.NewEvent{{EventType: domain.EventRunCompleted, StepName: "finish"}},
	}); err != nil {
		t.Fatalf("complete run failed: %v", err)
	}

	if svc.createdCount != 1 {
		t.Fatalf("expected downstream ticket creation count=1, got %d", svc.createdCount)
	}
	if svc.lookupCalls != 2 {
		t.Fatalf("expected 2 lookup checks before receipt appeared, got %d", svc.lookupCalls)
	}
	evs, _ := st.ListEvents(ctx, run.ID)
	if countEventType(evs, domain.EventToolCallCompleted) != 1 {
		t.Fatalf("expected exactly 1 tool_call_completed event, got %d", countEventType(evs, domain.EventToolCallCompleted))
	}
	finalRun, _ := st.GetRun(ctx, run.ID)
	if finalRun.Status != domain.RunStatusCompleted {
		t.Fatalf("expected RunStatusCompleted, got %s", finalRun.Status)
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
		emptyLookups:  99,
	}

	exec := recovery.NewExecutor(st, recovery.Config{
		ReconcileMaxChecks:  2,
		ReconcilePollPolicy: retry.Policy{BaseDelay: 0, MaxDelay: 0, MaxAttempts: 2, DisableJitter: true},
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
	}, svc)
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
	}, svc)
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

func TestRetryPolicy_ExponentialBackoffWithJitterAndDefaultRNG(t *testing.T) {
	det := retry.Policy{BaseDelay: 100 * time.Millisecond, MaxDelay: 500 * time.Millisecond, DisableJitter: true}
	if d := det.Delay(0, nil); d != 100*time.Millisecond {
		t.Fatalf("attempt 0 expected 100ms, got %v", d)
	}
	if d := det.Delay(1, nil); d != 200*time.Millisecond {
		t.Fatalf("attempt 1 expected 200ms, got %v", d)
	}
	if d := det.Delay(5, nil); d != 500*time.Millisecond {
		t.Fatalf("attempt 5 expected capped 500ms, got %v", d)
	}

	// Default policy with nil RNG must apply full jitter via math/rand/v2 (not fixed constant).
	def := retry.DefaultPolicy()
	seen := make(map[time.Duration]struct{})
	for i := 0; i < 20; i++ {
		d := def.Delay(3, nil)
		if d < 0 || d > 800*time.Millisecond {
			t.Fatalf("default jittered delay out of bounds [0, 800ms]: %v", d)
		}
		seen[d] = struct{}{}
	}
	if len(seen) < 2 {
		t.Fatalf("expected jittered delays with nil RNG, got constant values: %+v", seen)
	}

	rng := rand.New(rand.NewSource(42))
	p := retry.Policy{BaseDelay: 100 * time.Millisecond, MaxDelay: 500 * time.Millisecond}
	for i := 0; i < 20; i++ {
		d := p.Delay(2, rng)
		if d < 0 || d > 400*time.Millisecond {
			t.Fatalf("jittered delay out of range [0, 400ms]: %v", d)
		}
	}
}
