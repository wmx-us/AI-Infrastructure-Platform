//go:build integration

// Package postgres_test exercises real PostgreSQL 16 migrations, two competing workers
// via worker.Pool, atomic tool claiming, and lease-loss fencing end-to-end.
//
// Run with a PostgreSQL driver registered and DATABASE_URL set:
//   DATABASE_URL="postgres://ai_infra:ai_infra_dev@localhost:5432/ai_infra?sslmode=disable" go test -tags=integration -v ./internal/store/postgres/...
package postgres_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/recovery"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store/postgres"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/worker"
)

type pgTicketBackend struct {
	mu           sync.Mutex
	tickets      map[string]string
	createdCount int
}

func (b *pgTicketBackend) Execute(ctx context.Context, req recovery.ToolRequest) recovery.ToolOutcome {
	if ctx.Err() != nil {
		return recovery.ToolOutcome{Ambiguous: true, Err: ctx.Err()}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if id, ok := b.tickets[req.IdempotencyKey]; ok {
		return recovery.ToolOutcome{Receipt: map[string]any{"ticket_id": id, "deduplicated": true}}
	}
	b.createdCount++
	id := "PG-TKT-001"
	b.tickets[req.IdempotencyKey] = id
	return recovery.ToolOutcome{Receipt: map[string]any{"ticket_id": id}}
}

func (b *pgTicketBackend) Lookup(_ context.Context, req recovery.ToolRequest) recovery.LookupOutcome {
	b.mu.Lock()
	defer b.mu.Unlock()
	if id, ok := b.tickets[req.IdempotencyKey]; ok {
		return recovery.LookupOutcome{Status: recovery.LookupStatusConfirmedApplied, Receipt: map[string]any{"ticket_id": id}}
	}
	return recovery.LookupOutcome{Status: recovery.LookupStatusConfirmedAbsent}
}

func TestPostgresIntegration_TwoWorkersTakeoverAndFencing(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL is not set; skipping PostgreSQL integration test")
	}

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Apply up migrations cleanly in deterministic order.
	migrations, err := filepath.Glob("../../../migrations/*.up.sql")
	if err != nil || len(migrations) == 0 {
		t.Fatalf("locate migrations failed: err=%v count=%d", err, len(migrations))
	}
	sort.Strings(migrations)
	for _, m := range migrations {
		sqlBytes, readErr := os.ReadFile(m)
		if readErr != nil {
			t.Fatalf("read migration %s: %v", m, readErr)
		}
		if _, execErr := db.ExecContext(ctx, string(sqlBytes)); execErr != nil {
			t.Logf("migration %s notice (may already exist): %v", m, execErr)
		}
	}

	st := postgres.New(db)
	run, _, err := st.CreateRun(ctx, store.CreateRunInput{
		TenantID:       "pg-tenant",
		ThreadID:       "pg-thread",
		TraceID:        "pg-trace",
		IdempotencyKey: "pg-run-" + time.Now().Format("150405.000"),
		InputPayload:   json.RawMessage(`{"issue":"postgres integration"}`),
	})
	if err != nil {
		t.Fatalf("create run: %v", err)
	}

	backend := &pgTicketBackend{tickets: make(map[string]string)}
	exec := recovery.NewExecutor(st, recovery.DefaultConfig())

	worker1Entered := make(chan struct{})
	worker2Finished := make(chan struct{})
	var lateCommitErr error

	pool1 := worker.NewPool(st, func(execCtx context.Context, workerID string, acq *store.LeaseAcquisition, s store.RunStore) error {
		// Worker 1 executes ticket tool, then stalls until Worker 2 steals lease and completes run.
		if _, err := exec.ExecuteOrRecover(execCtx, recovery.ToolRequest{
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
		if _, err := exec.ExecuteOrRecover(execCtx, recovery.ToolRequest{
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

	if backend.createdCount != 1 {
		t.Fatalf("expected 1 downstream ticket, got %d", backend.createdCount)
	}
	finalRun, _ := st.GetRun(ctx, run.ID)
	if finalRun.Status != domain.RunStatusCompleted {
		t.Fatalf("expected completed run, got %s", finalRun.Status)
	}
	evs, _ := st.ListEvents(ctx, run.ID)
	completedCount := 0
	for _, ev := range evs {
		if ev.EventType == domain.EventToolCallCompleted {
			completedCount++
		}
	}
	if completedCount != 1 {
		t.Fatalf("expected 1 tool_call_completed event, got %d", completedCount)
	}
}
