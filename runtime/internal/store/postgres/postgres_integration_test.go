//go:build integration

// Package postgres_test exercises real PostgreSQL 16 migrations, isolated temporary
// databases, two competing workers via worker.Pool, crash before receipt persisted,
// fencing rejection while still running, incremental schema upgrades, and JSON precision.
//
// Each test creates and drops its own temporary PostgreSQL database so existing data
// in the database referenced by DATABASE_URL is never modified or deleted.
//
//	DATABASE_URL="postgres://ai_infra:ai_infra_dev@localhost:5432/ai_infra?sslmode=disable" go test -tags=integration -count=1 -v -race ./internal/store/postgres/...
package postgres_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/migrate"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/recovery"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/retry"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store/postgres"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/telemetry"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/worker"
)

var tempDBSeq atomic.Int64

type pgTicketBackend struct {
	mu                sync.Mutex
	tickets           map[string]string
	createdCount      int
	executeCalls      int
	lookupCalls       int
	abortAfterSuccess bool
	return5xx         bool
	emptyLookups      int
}

func (b *pgTicketBackend) Execute(ctx context.Context, req recovery.ToolRequest) recovery.ToolOutcome {
	if ctx.Err() != nil {
		return recovery.ToolOutcome{Ambiguous: true, Err: ctx.Err()}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.executeCalls++

	if req.Capability == domain.ToolCapabilityIdempotent {
		if id, ok := b.tickets[req.IdempotencyKey]; ok {
			return recovery.ToolOutcome{Receipt: map[string]any{"ticket_id": id, "deduplicated": true}}
		}
		b.createdCount++
		id := "PG-TKT-001"
		b.tickets[req.IdempotencyKey] = id
		if b.abortAfterSuccess {
			b.abortAfterSuccess = false
			return recovery.ToolOutcome{Ambiguous: true, Err: errors.New("simulated crash before receipt persisted")}
		}
		return recovery.ToolOutcome{Receipt: map[string]any{"ticket_id": id}}
	}

	b.createdCount++
	id := "PG-TKT-QUERYABLE"
	b.tickets[req.IdempotencyKey] = id
	if b.return5xx {
		return recovery.ToolOutcome{Ambiguous: true, Err: errors.New("downstream HTTP 502")}
	}
	return recovery.ToolOutcome{Receipt: map[string]any{"ticket_id": id}}
}

func (b *pgTicketBackend) Lookup(ctx context.Context, req recovery.ToolRequest) recovery.LookupOutcome {
	if ctx.Err() != nil {
		return recovery.LookupOutcome{Status: recovery.LookupStatusPendingOrUnknown, Err: ctx.Err()}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.lookupCalls++
	if b.lookupCalls <= b.emptyLookups {
		return recovery.LookupOutcome{Status: recovery.LookupStatusPendingOrUnknown}
	}
	if id, ok := b.tickets[req.IdempotencyKey]; ok {
		return recovery.LookupOutcome{Status: recovery.LookupStatusConfirmedApplied, Receipt: map[string]any{"ticket_id": id}}
	}
	return recovery.LookupOutcome{Status: recovery.LookupStatusConfirmedAbsent}
}

func openIsolatedTestDB(t *testing.T, applyMigrations bool, maxVersion string) (*sql.DB, string) {
	t.Helper()
	baseDSN := os.Getenv("DATABASE_URL")
	if baseDSN == "" {
		t.Skip("DATABASE_URL is not set; skipping PostgreSQL integration test")
	}

	parsed, err := url.Parse(baseDSN)
	if err != nil {
		t.Fatalf("parse DATABASE_URL: %v", err)
	}

	// Connect to postgres system DB (or base DSN) only to create/drop an isolated temporary database.
	adminURL := *parsed
	adminURL.Path = "/postgres"
	adminDB, err := sql.Open("pgx", adminURL.String())
	if err != nil {
		t.Fatalf("open admin db: %v", err)
	}

	dbName := fmt.Sprintf("ai_infra_it_%d_%d", time.Now().UnixNano(), tempDBSeq.Add(1))
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if _, err := adminDB.ExecContext(ctx, fmt.Sprintf(`CREATE DATABASE "%s"`, dbName)); err != nil {
		_ = adminDB.Close()
		t.Fatalf("create isolated test database %s: %v", dbName, err)
	}

	t.Cleanup(func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanCancel()
		_, _ = adminDB.ExecContext(cleanCtx, fmt.Sprintf(`DROP DATABASE IF EXISTS "%s" WITH (FORCE)`, dbName))
		_ = adminDB.Close()
	})

	testURL := *parsed
	testURL.Path = "/" + dbName
	testDB, err := sql.Open("pgx", testURL.String())
	if err != nil {
		t.Fatalf("open isolated test db %s: %v", dbName, err)
	}
	t.Cleanup(func() { _ = testDB.Close() })

	if applyMigrations {
		if _, err := migrate.Up(ctx, testDB, "../../../migrations", maxVersion); err != nil {
			t.Fatalf("apply migrations on %s: %v", dbName, err)
		}
	}

	return testDB, baseDSN
}

func TestPostgresIntegration_IsolationPreservesBaseDatabase(t *testing.T) {
	baseDSN := os.Getenv("DATABASE_URL")
	if baseDSN == "" {
		t.Skip("DATABASE_URL is not set; skipping PostgreSQL integration test")
	}

	baseDB, err := sql.Open("pgx", baseDSN)
	if err != nil {
		t.Fatalf("open base db: %v", err)
	}
	defer baseDB.Close()

	ctx := context.Background()
	var baseHasRuns sql.NullString
	if err := baseDB.QueryRowContext(ctx, `SELECT to_regclass('runs')::text`).Scan(&baseHasRuns); err != nil {
		t.Fatalf("check base runs table: %v", err)
	}

	var countBefore int64
	if baseHasRuns.Valid {
		if err := baseDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM runs`).Scan(&countBefore); err != nil {
			t.Fatalf("count base runs before: %v", err)
		}
	}

	// Run full migration + down teardown inside an isolated temporary database.
	testDB, _ := openIsolatedTestDB(t, true, "")
	var currentDB string
	if err := testDB.QueryRowContext(ctx, `SELECT current_database()`).Scan(&currentDB); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(currentDB, "ai_infra_it_") {
		t.Fatalf("expected isolated temp database, got %s", currentDB)
	}
	if err := migrate.DownAll(ctx, testDB, "../../../migrations"); err != nil {
		t.Fatalf("down migrations in temp db failed: %v", err)
	}

	if baseHasRuns.Valid {
		var countAfter int64
		if err := baseDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM runs`).Scan(&countAfter); err != nil {
			t.Fatalf("count base runs after: %v", err)
		}
		if countAfter != countBefore {
			t.Fatalf("base database runs count changed! before=%d after=%d", countBefore, countAfter)
		}
	}
}

func TestPostgresIntegration_CrashBeforeReceiptPersisted(t *testing.T) {
	db, _ := openIsolatedTestDB(t, true, "")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	st := postgres.New(db)
	run, created, err := st.CreateRun(ctx, store.CreateRunInput{
		TenantID:       "pg-tenant",
		ThreadID:       "pg-thread-crash",
		TraceID:        "pg-trace-crash",
		TaskType:       "ticket_agent",
		IdempotencyKey: "pg-crash-run-1",
		InputPayload:   json.RawMessage(`{"order_id":9007199254740993,"api_key":"secret-must-redact"}`),
	})
	if err != nil || !created {
		t.Fatalf("create run failed: created=%v err=%v", created, err)
	}
	if strings.Contains(string(run.InputPayload), "secret-must-redact") {
		t.Fatalf("expected input_payload redacted in PG, got %s", run.InputPayload)
	}
	if !strings.Contains(string(run.InputPayload), "9007199254740993") {
		t.Fatalf("expected 64-bit integer preserved in PG, got %s", run.InputPayload)
	}

	backend := &pgTicketBackend{
		tickets:           make(map[string]string),
		abortAfterSuccess: true,
	}

	// Worker 1 creates the ticket downstream and aborts BEFORE tool_call_completed is persisted.
	pool1 := worker.NewPool(st, func(execCtx context.Context, workerID string, acq *store.LeaseAcquisition, _ store.RunStore) error {
		claim, err := st.ClaimOrLoadToolCall(execCtx, store.ClaimToolCallRequest{
			RunID:          acq.Run.ID,
			WorkerID:       workerID,
			FencingToken:   acq.FencingToken,
			StepName:       "create_ticket",
			ToolName:       "ticket_api",
			Capability:     domain.ToolCapabilityIdempotent,
			IdempotencyKey: "pg-crash-ticket-op-1",
			Payload:        json.RawMessage(`{"tool_name":"ticket_api"}`),
			LeaseTTL:       300 * time.Millisecond,
		})
		if err != nil {
			return err
		}
		if claim.Status != store.ToolClaimAcquired {
			return fmt.Errorf("expected ToolClaimAcquired, got %s", claim.Status)
		}
		// Ticket IS created downstream, then Worker 1 dies immediately without persisting completion.
		out := backend.Execute(execCtx, recovery.ToolRequest{
			Capability:     domain.ToolCapabilityIdempotent,
			IdempotencyKey: "pg-crash-ticket-op-1",
		})
		return out.Err
	}, worker.Config{LeaseTTL: 300 * time.Millisecond, RenewInterval: time.Hour, TaskTypes: []string{"ticket_agent"}})

	worked1, _ := pool1.StepOnce(ctx, "pg-worker-1")
	if !worked1 {
		t.Fatal("expected worker-1 to claim run")
	}

	// Confirm tool_call_completed is NOT in PG yet!
	evsMid, _ := st.ListEvents(ctx, run.ID)
	for _, ev := range evsMid {
		if ev.EventType == domain.EventToolCallCompleted {
			t.Fatalf("tool_call_completed must not exist yet before worker-2 takeover")
		}
	}

	// Wait for lease expiry, then Worker 2 takes over and completes recovery.
	time.Sleep(450 * time.Millisecond)

	exec2 := recovery.NewExecutor(st, recovery.Config{
		RetryPolicy: retry.Policy{BaseDelay: 5 * time.Millisecond, MaxDelay: 10 * time.Millisecond, MaxAttempts: 3, DisableJitter: true},
		LeaseTTL:    5 * time.Second,
	})
	pool2 := worker.NewPool(st, func(execCtx context.Context, workerID string, acq *store.LeaseAcquisition, s store.RunStore) error {
		receipt, err := exec2.ExecuteOrRecover(execCtx, recovery.ToolRequest{
			RunID:          acq.Run.ID,
			WorkerID:       workerID,
			FencingToken:   acq.FencingToken,
			StepName:       "create_ticket",
			ToolName:       "ticket_api",
			Capability:     domain.ToolCapabilityIdempotent,
			IdempotencyKey: "pg-crash-ticket-op-1",
		}, backend)
		if err != nil {
			return err
		}
		if receipt["ticket_id"] != "PG-TKT-001" {
			return fmt.Errorf("unexpected receipt: %+v", receipt)
		}
		done := domain.RunStatusCompleted
		_, err = s.CommitTransaction(execCtx, store.CommitRequest{
			RunID:        acq.Run.ID,
			WorkerID:     workerID,
			FencingToken: acq.FencingToken,
			NextStatus:   &done,
			Events:       []store.NewEvent{{EventType: domain.EventRunCompleted, StepName: "finish"}},
		})
		return err
	}, worker.Config{LeaseTTL: 5 * time.Second, RenewInterval: time.Second, TaskTypes: []string{"ticket_agent"}})

	worked2, err := pool2.StepOnce(ctx, "pg-worker-2")
	if err != nil || !worked2 {
		t.Fatalf("worker-2 takeover failed: worked=%v err=%v", worked2, err)
	}

	if backend.createdCount != 1 {
		t.Fatalf("expected exactly 1 downstream ticket, got %d", backend.createdCount)
	}
	finalRun, _ := st.GetRun(ctx, run.ID)
	if finalRun.Status != domain.RunStatusCompleted {
		t.Fatalf("expected completed run, got %s", finalRun.Status)
	}
	evsFinal, _ := st.ListEvents(ctx, run.ID)
	var completedCount int
	var sawW1, sawW2 bool
	for _, ev := range evsFinal {
		if ev.EventType == domain.EventToolCallCompleted {
			completedCount++
		}
		if ev.EventType == domain.EventLeaseAcquired && ev.WorkerID == "pg-worker-1" && ev.FencingToken == 1 {
			sawW1 = true
		}
		if ev.EventType == domain.EventLeaseAcquired && ev.WorkerID == "pg-worker-2" && ev.FencingToken == 2 {
			sawW2 = true
		}
	}
	if completedCount != 1 {
		t.Fatalf("expected 1 tool_call_completed event, got %d", completedCount)
	}
	if !sawW1 || !sawW2 {
		t.Fatalf("expected full worker handoff in events, got %+v", evsFinal)
	}
}

func TestPostgresIntegration_FencingRejectsLateCommitWhileStillRunning(t *testing.T) {
	db, _ := openIsolatedTestDB(t, true, "")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	st := postgres.New(db)
	run, _, err := st.CreateRun(ctx, store.CreateRunInput{
		TenantID: "pg-tenant",
		ThreadID: "pg-thread-fence",
		TraceID:  "pg-trace-fence",
		TaskType: "ticket_agent",
	})
	if err != nil {
		t.Fatal(err)
	}

	worker1Paused := make(chan struct{})
	worker2TookOver := make(chan struct{})
	lateWriteAttempted := make(chan struct{})
	var lateCommitErr error

	pool1 := worker.NewPool(st, func(_ context.Context, workerID string, acq *store.LeaseAcquisition, s store.RunStore) error {
		close(worker1Paused)
		<-worker2TookOver

		// Run is STILL 'running' under Worker 2's lease when Worker 1 attempts late commit!
		_, lateCommitErr = s.CommitTransaction(context.Background(), store.CommitRequest{
			RunID:        acq.Run.ID,
			WorkerID:     workerID,
			FencingToken: acq.FencingToken,
			Checkpoint:   &store.NewCheckpoint{StepName: "late", StateSnapshot: json.RawMessage(`{"late":true}`)},
			Events:       []store.NewEvent{{EventType: domain.EventStepStarted, StepName: "late"}},
		})
		close(lateWriteAttempted)
		return lateCommitErr
	}, worker.Config{LeaseTTL: 300 * time.Millisecond, RenewInterval: time.Hour, TaskTypes: []string{"ticket_agent"}})

	pool2 := worker.NewPool(st, func(execCtx context.Context, workerID string, acq *store.LeaseAcquisition, s store.RunStore) error {
		// Verify Run is still 'running' while Worker 1 tries its stale commit.
		close(worker2TookOver)
		<-lateWriteAttempted

		done := domain.RunStatusCompleted
		_, err := s.CommitTransaction(execCtx, store.CommitRequest{
			RunID:        acq.Run.ID,
			WorkerID:     workerID,
			FencingToken: acq.FencingToken,
			NextStatus:   &done,
			Events:       []store.NewEvent{{EventType: domain.EventRunCompleted, StepName: "finish"}},
		})
		return err
	}, worker.Config{LeaseTTL: 5 * time.Second, RenewInterval: time.Second, TaskTypes: []string{"ticket_agent"}})

	w1Done := make(chan error, 1)
	go func() {
		_, err := pool1.StepOnce(ctx, "pg-worker-1")
		w1Done <- err
	}()

	<-worker1Paused
	time.Sleep(450 * time.Millisecond)

	worked, err := pool2.StepOnce(ctx, "pg-worker-2")
	if err != nil || !worked {
		t.Fatalf("worker-2 failed: worked=%v err=%v", worked, err)
	}
	<-w1Done

	if !errors.Is(lateCommitErr, domain.ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost on late commit while run still running, got %v", lateCommitErr)
	}

	ckpts, _ := st.ListCheckpoints(ctx, run.ID)
	if len(ckpts) != 0 {
		t.Fatalf("expected 0 checkpoints from late worker-1 commit, got %d", len(ckpts))
	}
	evs, _ := st.ListEvents(ctx, run.ID)
	for _, ev := range evs {
		if ev.WorkerID == "pg-worker-1" && ev.StepName == "late" {
			t.Fatalf("late worker-1 event persisted unexpectedly: %+v", ev)
		}
	}
	finalRun, _ := st.GetRun(ctx, run.ID)
	if finalRun.Status != domain.RunStatusCompleted {
		t.Fatalf("expected completed run, got %s", finalRun.Status)
	}
}

func TestPostgresIntegration_IncrementalUpgradeAndTaskTypeIsolation(t *testing.T) {
	// 1. Initialize a 0001-only database and insert a historical run.
	db, _ := openIsolatedTestDB(t, true, "0001")
	ctx := context.Background()

	var histRunID string
	err := db.QueryRowContext(ctx, `
		INSERT INTO runs (tenant_id, thread_id, trace_id, status, input_payload)
		VALUES ('hist-t', 'hist-th', 'hist-tr', 'queued', '{"order_id":9007199254740993}'::jsonb)
		RETURNING id::text
	`).Scan(&histRunID)
	if err != nil {
		t.Fatalf("insert historical 0001 run failed: %v", err)
	}

	// 2. Upgrade from 0001 -> 0002 -> 0003 -> 0004 -> 0005 incrementally, then re-run migrate (must be idempotent).
	applied, err := migrate.Up(ctx, db, "../../../migrations", "")
	if err != nil {
		t.Fatalf("incremental upgrade failed: %v", err)
	}
	if len(applied) != 4 {
		t.Fatalf("expected 4 incremental migrations (0002..0005), got %v", applied)
	}
	appliedAgain, err := migrate.Up(ctx, db, "../../../migrations", "")
	if err != nil {
		t.Fatalf("idempotent re-migrate failed: %v", err)
	}
	if len(appliedAgain) != 0 {
		t.Fatalf("expected 0 migrations on second run, got %v", appliedAgain)
	}

	// 3. Verify historical run survived intact with default task_type and 64-bit integer ID.
	st := postgres.New(db)
	histRun, err := st.GetRun(ctx, histRunID)
	if err != nil {
		t.Fatalf("get historical run failed: %v", err)
	}
	if histRun.TaskType != "default" || !strings.Contains(string(histRun.InputPayload), "9007199254740993") {
		t.Fatalf("historical run corrupted on upgrade: %+v payload=%s", histRun, histRun.InputPayload)
	}

	// 4. Enqueue a demo_echo run; demo worker must process ONLY demo_echo and leave historical business run queued.
	demoRun, _, err := st.CreateRun(ctx, store.CreateRunInput{
		TenantID: "demo-t", ThreadID: "demo-th", TraceID: "demo-tr", TaskType: "demo_echo",
	})
	if err != nil {
		t.Fatal(err)
	}

	demoPool := worker.NewPool(st, func(execCtx context.Context, workerID string, acq *store.LeaseAcquisition, s store.RunStore) error {
		done := domain.RunStatusCompleted
		_, commitErr := s.CommitTransaction(execCtx, store.CommitRequest{
			RunID:        acq.Run.ID,
			WorkerID:     workerID,
			FencingToken: acq.FencingToken,
			NextStatus:   &done,
			Events:       []store.NewEvent{{EventType: domain.EventRunCompleted, StepName: "finish"}},
		})
		return commitErr
	}, worker.Config{LeaseTTL: 5 * time.Second, TaskTypes: []string{"demo_echo"}})

	worked, err := demoPool.StepOnce(ctx, "demo-worker-1")
	if err != nil || !worked {
		t.Fatalf("demo worker failed: worked=%v err=%v", worked, err)
	}
	workedMore, err := demoPool.StepOnce(ctx, "demo-worker-1")
	if err != nil || workedMore {
		t.Fatalf("demo worker must not touch historical default run: worked=%v err=%v", workedMore, err)
	}

	gotDemo, _ := st.GetRun(ctx, demoRun.ID)
	gotHist, _ := st.GetRun(ctx, histRunID)
	if gotDemo.Status != domain.RunStatusCompleted {
		t.Fatalf("expected demo run completed, got %s", gotDemo.Status)
	}
	if gotHist.Status != domain.RunStatusQueued {
		t.Fatalf("expected historical run untouched (queued), got %s", gotHist.Status)
	}
}

func TestPostgresIntegration_QueryableDelayedReceiptAndUniqueClaim(t *testing.T) {
	db, _ := openIsolatedTestDB(t, true, "")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	st := postgres.New(db)
	run, _, err := st.CreateRun(ctx, store.CreateRunInput{
		TenantID:     "pg-tenant",
		ThreadID:     "pg-thread-2",
		TraceID:      "pg-trace-2",
		InputPayload: json.RawMessage(`{"issue":"delayed receipt"}`),
	})
	if err != nil {
		t.Fatalf("create run: %v", err)
	}

	backend := &pgTicketBackend{
		tickets:      make(map[string]string),
		return5xx:    true,
		emptyLookups: 1,
	}
	exec := recovery.NewExecutor(st, recovery.Config{
		ReconcileMaxChecks:  3,
		ReconcilePollPolicy: retry.Policy{BaseDelay: 5 * time.Millisecond, MaxDelay: 10 * time.Millisecond, MaxAttempts: 3, DisableJitter: true},
		LeaseTTL:            5 * time.Second,
	})

	pool := worker.NewPool(st, func(execCtx context.Context, workerID string, acq *store.LeaseAcquisition, s store.RunStore) error {
		req := recovery.ToolRequest{
			RunID:          acq.Run.ID,
			WorkerID:       workerID,
			FencingToken:   acq.FencingToken,
			StepName:       "create_legacy_ticket",
			ToolName:       "legacy_api",
			Capability:     domain.ToolCapabilityQueryable,
			IdempotencyKey: "pg-queryable-op-1",
		}
		if _, err := exec.ExecuteOrRecover(execCtx, req, backend); err != nil {
			return err
		}
		if _, err := exec.ExecuteOrRecover(execCtx, req, backend); err != nil {
			return err
		}
		done := domain.RunStatusCompleted
		_, err := s.CommitTransaction(execCtx, store.CommitRequest{
			RunID:        acq.Run.ID,
			WorkerID:     workerID,
			FencingToken: acq.FencingToken,
			NextStatus:   &done,
			Events:       []store.NewEvent{{EventType: domain.EventRunCompleted, StepName: "finish"}},
		})
		return err
	}, worker.Config{LeaseTTL: 5 * time.Second, RenewInterval: time.Second})

	worked, err := pool.StepOnce(ctx, "pg-worker-queryable")
	if err != nil || !worked {
		t.Fatalf("pool step failed: worked=%v err=%v", worked, err)
	}

	if backend.createdCount != 1 || backend.executeCalls != 1 {
		t.Fatalf("expected single downstream creation, got created=%d executeCalls=%d", backend.createdCount, backend.executeCalls)
	}
	if backend.lookupCalls != 2 {
		t.Fatalf("expected 2 lookup checks, got %d", backend.lookupCalls)
	}
	finalRun, _ := st.GetRun(ctx, run.ID)
	if finalRun.Status != domain.RunStatusCompleted {
		t.Fatalf("expected completed run, got %s", finalRun.Status)
	}
}

func TestPostgresIntegration_SpansForkPreviewAndAlignedDiff(t *testing.T) {
	db, _ := openIsolatedTestDB(t, true, "")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	st := postgres.New(db)
	rec := telemetry.NewRecorder(st, nil)

	parent, _, err := st.CreateRun(ctx, store.CreateRunInput{
		TenantID:       "pg-t2",
		ThreadID:       "pg-th2",
		TraceID:        "pg-tr-parent",
		TaskType:       "demo_echo",
		ModelID:        "gpt-4.1-mini",
		PromptVersion:  "v1",
		PricingVersion: "2026-12",
		InputPayload:   json.RawMessage(`{"order_id":9007199254740993,"prompt":"v1"}`),
	})
	if err != nil {
		t.Fatal(err)
	}

	acq, err := st.AcquireOrTakeoverLease(ctx, "pg-w1", 5*time.Second, "demo_echo")
	if err != nil {
		t.Fatal(err)
	}

	sp1 := rec.Start(telemetry.SpanInput{
		RunID: parent.ID, TenantID: "pg-t2", TraceID: parent.TraceID,
		Name: "gen_ai.plan", Kind: domain.SpanKindLLM, StepName: "plan_step",
		ModelID: "gpt-4.1-mini", PromptVersion: "v1", PricingVersion: "2026-12",
	})
	time.Sleep(15 * time.Millisecond)
	if _, err := sp1.Finish(ctx, 100, 50, 200, nil, nil); err != nil {
		t.Fatal(err)
	}

	resCkpt, err := st.CommitTransaction(ctx, store.CommitRequest{
		RunID:        parent.ID,
		WorkerID:     "pg-w1",
		FencingToken: acq.FencingToken,
		Checkpoint: &store.NewCheckpoint{
			StepName:      "tool_step",
			StateSnapshot: json.RawMessage(`{"order_id":9007199254740993,"prompt":"v1"}`),
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	time.Sleep(15 * time.Millisecond)
	if _, err := st.ClaimOrLoadToolCall(ctx, store.ClaimToolCallRequest{
		RunID: parent.ID, WorkerID: "pg-w1", FencingToken: acq.FencingToken,
		StepName: "tool_step", ToolName: "echo_tool", Capability: domain.ToolCapabilityIdempotent,
		IdempotencyKey: "pg-parent-tool", Payload: json.RawMessage(`{"tool_name":"echo_tool"}`),
	}); err != nil {
		t.Fatal(err)
	}

	sp2 := rec.Start(telemetry.SpanInput{
		RunID: parent.ID, TenantID: "pg-t2", TraceID: parent.TraceID,
		Name: "gen_ai.synth", Kind: domain.SpanKindLLM, StepName: "synth_step",
		ModelID: "gpt-4.1-mini", PromptVersion: "v1", PricingVersion: "2026-12",
	})
	if _, err := sp2.Finish(ctx, 400, 200, 800, nil, nil); err != nil {
		t.Fatal(err)
	}

	done := domain.RunStatusCompleted
	_, _ = st.CommitTransaction(ctx, store.CommitRequest{
		RunID: parent.ID, WorkerID: "pg-w1", FencingToken: acq.FencingToken, NextStatus: &done,
	})

	preview, err := st.ForkPreview(ctx, parent.ID, resCkpt.Checkpoint.ID)
	if err != nil {
		t.Fatalf("fork preview: %v", err)
	}
	if len(preview.ReexecutedSideEffectSteps) != 1 || preview.ReexecutedSideEffectSteps[0].ToolName != "echo_tool" {
		t.Fatalf("unexpected fork preview: %+v", preview)
	}

	forked, err := st.ForkRun(ctx, store.ForkRunInput{
		ParentRunID:        parent.ID,
		CheckpointID:       resCkpt.Checkpoint.ID,
		ForkSideEffectMode: domain.ForkSideEffectNewOperation,
		ModelID:            "gpt-4.1",
		PromptVersion:      "v2",
		InputOverrides:     json.RawMessage(`{"prompt":"v2"}`),
	})
	if err != nil {
		t.Fatalf("fork run: %v", err)
	}
	if !strings.Contains(string(forked.InputPayload), "9007199254740993") {
		t.Fatalf("64-bit integer lost in PG fork: %s", forked.InputPayload)
	}

	spFork := rec.Start(telemetry.SpanInput{
		RunID: forked.ID, TenantID: "pg-t2", TraceID: forked.TraceID,
		Name: "gen_ai.synth", Kind: domain.SpanKindLLM, StepName: "synth_step",
		ModelID: "gpt-4.1", PromptVersion: "v2", PricingVersion: "2026-12",
	})
	if _, err := spFork.Finish(ctx, 200, 100, 350, nil, nil); err != nil {
		t.Fatal(err)
	}

	diff, err := st.DiffRuns(ctx, parent.ID, forked.ID)
	if err != nil {
		t.Fatalf("diff runs: %v", err)
	}
	if diff.Mode != "fork_aligned" || diff.BasePrefix.CostMicros != 200 || diff.BasePostFork.CostMicros != 800 || diff.ComparePostFork.CostMicros != 350 {
		t.Fatalf("unexpected PG aligned diff: %+v", diff)
	}
}

func TestPostgresIntegration_ApprovalSuspensionIdempotentAndEvalReports(t *testing.T) {
	db, _ := openIsolatedTestDB(t, true, "")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	st := postgres.New(db)
	run, _, err := st.CreateRun(ctx, store.CreateRunInput{
		TenantID: "pg-t3", ThreadID: "pg-th3", TraceID: "pg-tr3", TaskType: "demo_echo",
	})
	if err != nil {
		t.Fatal(err)
	}

	acq, err := st.AcquireOrTakeoverLease(ctx, "pg-w-appr", 5*time.Second, "demo_echo")
	if err != nil {
		t.Fatal(err)
	}
	waiting := domain.RunStatusWaitingApproval
	if _, err := st.CommitTransaction(ctx, store.CommitRequest{
		RunID:        run.ID,
		WorkerID:     "pg-w-appr",
		FencingToken: acq.FencingToken,
		NextStatus:   &waiting,
		Events:       []store.NewEvent{{EventType: domain.EventApprovalRequested, StepName: "approve"}},
	}); err != nil {
		t.Fatal(err)
	}

	// Duplicate callback must apply once and write only 1 approval_resolved event.
	r1, applied1, err := st.ResolveApproval(ctx, store.ResolveApprovalInput{
		RunID: run.ID, IdempotencyKey: "pg-appr-1", ApproverRole: "admin", Decision: "approved",
	})
	if err != nil || !applied1 || r1.Status != domain.RunStatusQueued {
		t.Fatalf("first approval failed: applied=%v status=%s err=%v", applied1, r1.Status, err)
	}
	r2, applied2, err := st.ResolveApproval(ctx, store.ResolveApprovalInput{
		RunID: run.ID, IdempotencyKey: "pg-appr-1", ApproverRole: "admin", Decision: "approved",
	})
	if err != nil || applied2 || r2.Status != domain.RunStatusQueued {
		t.Fatalf("duplicate approval not idempotent: applied=%v status=%s err=%v", applied2, r2.Status, err)
	}

	// Persist and read back eval report in PG16.
	saved, err := st.SaveEvalReport(ctx, domain.EvalReport{
		TenantID: "pg-t3", DatasetVersion: "v1.0", ComparisonMode: "full_run_paired",
		BaseLabel: "v1", CompareLabel: "v2", BaseModelID: "gpt-4.1-mini", CompareModelID: "gpt-4.1",
		BasePromptVer: "v1", ComparePromptVer: "v2", PricingVersion: "2026-12",
		CaseCount: 35, BaseAccuracy: 0.80, CompareAccuracy: 0.94,
		SummaryPayload: json.RawMessage(`{"delta_accuracy":0.14,"api_key":"must-redact"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(saved.SummaryPayload), "must-redact") {
		t.Fatalf("eval report summary leaked secret: %s", saved.SummaryPayload)
	}
	reports, err := st.ListEvalReports(ctx, "pg-t3", 10)
	if err != nil || len(reports) != 1 || reports[0].CaseCount != 35 {
		t.Fatalf("list eval reports failed: err=%v reports=%+v", err, reports)
	}
}
