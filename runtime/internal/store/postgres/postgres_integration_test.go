//go:build integration

// Package postgres_test exercises real PostgreSQL 16 migrations, two competing workers
// via worker.Pool, atomic tool claiming, queryable delayed-receipt reconciliation,
// boundary redaction, and lease-loss fencing end-to-end.
//
// Run with DATABASE_URL set:
//
//	DATABASE_URL="postgres://ai_infra:ai_infra_dev@localhost:5432/ai_infra?sslmode=disable" go test -tags=integration -v -race ./internal/store/postgres/...
package postgres_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/recovery"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/retry"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store/postgres"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/worker"
)

type pgTicketBackend struct {
	mu              sync.Mutex
	tickets         map[string]string
	createdCount    int
	executeCalls    int
	lookupCalls     int
	return5xx       bool
	emptyLookups    int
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

func openAndMigratePG(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL is not set; skipping PostgreSQL integration test")
	}

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Verify clean down/up migration cycle on a fresh schema state.
	downFiles, err := filepath.Glob("../../../migrations/*.down.sql")
	if err != nil {
		t.Fatalf("glob down migrations: %v", err)
	}
	sort.Sort(sort.Reverse(sort.StringSlice(downFiles)))
	for _, f := range downFiles {
		b, readErr := os.ReadFile(f)
		if readErr != nil {
			t.Fatalf("read %s: %v", f, readErr)
		}
		if _, execErr := db.ExecContext(ctx, string(b)); execErr != nil {
			t.Fatalf("exec down migration %s: %v", f, execErr)
		}
	}

	upFiles, err := filepath.Glob("../../../migrations/*.up.sql")
	if err != nil || len(upFiles) == 0 {
		t.Fatalf("glob up migrations failed: err=%v count=%d", err, len(upFiles))
	}
	sort.Strings(upFiles)
	for _, f := range upFiles {
		b, readErr := os.ReadFile(f)
		if readErr != nil {
			t.Fatalf("read %s: %v", f, readErr)
		}
		if _, execErr := db.ExecContext(ctx, string(b)); execErr != nil {
			t.Fatalf("exec up migration %s: %v", f, execErr)
		}
	}

	return db
}

func TestPostgresIntegration_TwoWorkersTakeoverAndFencing(t *testing.T) {
	db := openAndMigratePG(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	st := postgres.New(db)
	run, created, err := st.CreateRun(ctx, store.CreateRunInput{
		TenantID:       "pg-tenant",
		ThreadID:       "pg-thread-1",
		TraceID:        "pg-trace-1",
		IdempotencyKey: "pg-run-takeover-" + time.Now().Format("150405.000"),
		InputPayload:   json.RawMessage(`{"issue":"postgres integration","api_key":"secret-must-redact"}`),
	})
	if err != nil || !created {
		t.Fatalf("create run failed: created=%v err=%v", created, err)
	}
	if strings.Contains(string(run.InputPayload), "secret-must-redact") {
		t.Fatalf("expected input_payload redacted in PG, got %s", run.InputPayload)
	}

	backend := &pgTicketBackend{tickets: make(map[string]string)}
	exec1 := recovery.NewExecutor(st, recovery.Config{LeaseTTL: 300 * time.Millisecond})
	exec2 := recovery.NewExecutor(st, recovery.Config{LeaseTTL: 5 * time.Second})

	worker1Entered := make(chan struct{})
	worker2Finished := make(chan struct{})
	var lateCommitErr error

	pool1 := worker.NewPool(st, func(execCtx context.Context, workerID string, acq *store.LeaseAcquisition, s store.RunStore) error {
		if _, err := exec1.ExecuteOrRecover(execCtx, recovery.ToolRequest{
			RunID:          acq.Run.ID,
			WorkerID:       workerID,
			FencingToken:   acq.FencingToken,
			StepName:       "create_ticket",
			ToolName:       "ticket_api",
			Capability:     domain.ToolCapabilityIdempotent,
			IdempotencyKey: "pg-ticket-op-1",
		}, backend); err != nil {
			return err
		}
		close(worker1Entered)
		<-worker2Finished

		_, lateCommitErr = s.CommitTransaction(context.Background(), store.CommitRequest{
			RunID:        acq.Run.ID,
			WorkerID:     workerID,
			FencingToken: acq.FencingToken,
			Checkpoint:   &store.NewCheckpoint{StepName: "late", StateSnapshot: json.RawMessage(`{"late":true}`)},
			Events:       []store.NewEvent{{EventType: domain.EventStepStarted, StepName: "late"}},
		})
		return lateCommitErr
	}, worker.Config{LeaseTTL: 300 * time.Millisecond, RenewInterval: time.Hour})

	pool2 := worker.NewPool(st, func(execCtx context.Context, workerID string, acq *store.LeaseAcquisition, s store.RunStore) error {
		if _, err := exec2.ExecuteOrRecover(execCtx, recovery.ToolRequest{
			RunID:          acq.Run.ID,
			WorkerID:       workerID,
			FencingToken:   acq.FencingToken,
			StepName:       "create_ticket",
			ToolName:       "ticket_api",
			Capability:     domain.ToolCapabilityIdempotent,
			IdempotencyKey: "pg-ticket-op-1",
		}, backend); err != nil {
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

	w1Done := make(chan error, 1)
	go func() {
		_, err := pool1.StepOnce(ctx, "pg-worker-1")
		w1Done <- err
	}()

	<-worker1Entered
	time.Sleep(500 * time.Millisecond)

	worked, err := pool2.StepOnce(ctx, "pg-worker-2")
	if err != nil || !worked {
		t.Fatalf("worker-2 step failed: worked=%v err=%v", worked, err)
	}
	close(worker2Finished)
	<-w1Done

	if !errors.Is(lateCommitErr, domain.ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost on late worker-1 commit, got %v", lateCommitErr)
	}
	if backend.createdCount != 1 || backend.executeCalls != 1 {
		t.Fatalf("expected 1 downstream ticket & 1 execute call, got created=%d executeCalls=%d", backend.createdCount, backend.executeCalls)
	}

	finalRun, _ := st.GetRun(ctx, run.ID)
	if finalRun.Status != domain.RunStatusCompleted {
		t.Fatalf("expected completed run, got %s", finalRun.Status)
	}
	evs, _ := st.ListEvents(ctx, run.ID)
	ckpts, _ := st.ListCheckpoints(ctx, run.ID)
	if len(ckpts) != 0 {
		t.Fatalf("expected 0 checkpoints from late worker-1 commit, got %d", len(ckpts))
	}

	completedCount := 0
	for _, ev := range evs {
		if ev.EventType == domain.EventToolCallCompleted {
			completedCount++
		}
		if ev.WorkerID == "pg-worker-1" && ev.StepName == "late" {
			t.Fatalf("late worker-1 event must not be persisted: %+v", ev)
		}
	}
	if completedCount != 1 {
		t.Fatalf("expected 1 tool_call_completed event, got %d", completedCount)
	}
}

func TestPostgresIntegration_QueryableDelayedReceiptAndUniqueClaim(t *testing.T) {
	db := openAndMigratePG(t)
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
		// Second invocation sharing same operation key must load persisted receipt without re-executing.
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
