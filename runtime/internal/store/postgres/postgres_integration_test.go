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
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/migrate"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/rag"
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

func openIsolatedTestDB(t *testing.T, applyMigrations bool, maxVersion string) (*sql.DB, string, string) {
	t.Helper()
	baseDSN := os.Getenv("DATABASE_URL")
	if baseDSN == "" {
		t.Skip("DATABASE_URL is not set; skipping PostgreSQL integration test")
	}

	parsed, err := url.Parse(baseDSN)
	if err != nil {
		t.Fatalf("parse DATABASE_URL: %v", err)
	}
	baseDBName := strings.TrimPrefix(parsed.Path, "/")
	if qName := parsed.Query().Get("dbname"); qName != "" {
		baseDBName = qName
	}

	stripDBQuery := func(u url.URL) url.URL {
		q := u.Query()
		q.Del("dbname")
		q.Del("database")
		u.RawQuery = q.Encode()
		return u
	}

	adminURL := stripDBQuery(*parsed)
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

	testURL := stripDBQuery(*parsed)
	testURL.Path = "/" + dbName
	testDSN := testURL.String()
	testDB, err := sql.Open("pgx", testDSN)
	if err != nil {
		t.Fatalf("open isolated test db %s: %v", dbName, err)
	}
	t.Cleanup(func() { _ = testDB.Close() })

	// Verify exact target database identity BEFORE running any migration.
	var actualDB string
	if err := testDB.QueryRowContext(ctx, `SELECT current_database()`).Scan(&actualDB); err != nil {
		t.Fatalf("verify current_database(): %v", err)
	}
	if actualDB != dbName || actualDB == baseDBName {
		t.Fatalf("isolation check failed: expected %q (not %q), got %q", dbName, baseDBName, actualDB)
	}

	if applyMigrations {
		if _, err := migrate.Up(ctx, testDB, "../../../migrations", maxVersion); err != nil {
			t.Fatalf("apply migrations on %s: %v", dbName, err)
		}
	}

	return testDB, testDSN, dbName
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
	testDB, _, expectedDB := openIsolatedTestDB(t, true, "")
	var currentDB string
	if err := testDB.QueryRowContext(ctx, `SELECT current_database()`).Scan(&currentDB); err != nil {
		t.Fatal(err)
	}
	if currentDB != expectedDB {
		t.Fatalf("expected isolated temp database %q, got %q", expectedDB, currentDB)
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
	db, _, _ := openIsolatedTestDB(t, true, "")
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

	worked1, stepErr1 := pool1.StepOnce(ctx, "pg-worker-1")
	if !worked1 || stepErr1 == nil {
		t.Fatalf("expected worker-1 to claim run and fail with simulated crash, got worked=%v err=%v", worked1, stepErr1)
	}

	// Confirm exact pre-takeover fault state: 1 downstream ticket created, 1 tool_call_started, 0 tool_call_completed!
	if backend.createdCount != 1 {
		t.Fatalf("expected exactly 1 downstream ticket before takeover, got %d", backend.createdCount)
	}
	evsMid, _ := st.ListEvents(ctx, run.ID)
	startedMid := 0
	for _, ev := range evsMid {
		if ev.EventType == domain.EventToolCallStarted {
			startedMid++
		}
		if ev.EventType == domain.EventToolCallCompleted {
			t.Fatalf("tool_call_completed must not exist yet before worker-2 takeover")
		}
	}
	if startedMid != 1 {
		t.Fatalf("expected exactly 1 tool_call_started before takeover, got %d", startedMid)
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

func TestPostgresIntegration_RealSubprocessSIGKILLCrashRecovery(t *testing.T) {
	db, testDSN, _ := openIsolatedTestDB(t, true, "")
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	// Build standalone crash-worker binary in TempDir.
	binPath := filepath.Join(t.TempDir(), "sigkill_worker")
	buildCmd := exec.CommandContext(ctx, "go", "build", "-o", binPath, "./testdata/sigkill_worker.go")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("build sigkill_worker failed: %v\n%s", err, out)
	}

	// HTTP ticket server backed by idempotency_key.
	var mu sync.Mutex
	tickets := make(map[string]string)
	createdCount := 0
	ticketSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			IdempotencyKey string `json:"idempotency_key"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		defer mu.Unlock()
		id, ok := tickets[body.IdempotencyKey]
		if !ok {
			createdCount++
			id = fmt.Sprintf("SIGKILL-TKT-%d", createdCount)
			tickets[body.IdempotencyKey] = id
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"ticket_id": id})
	}))
	defer ticketSrv.Close()

	st := postgres.New(db)
	run, _, err := st.CreateRun(ctx, store.CreateRunInput{
		TenantID: "pg-tenant", ThreadID: "pg-sigkill", TraceID: "tr-sigkill", TaskType: "ticket_agent",
	})
	if err != nil {
		t.Fatal(err)
	}

	const idemKey = "sigkill-op-1"
	cmd := exec.CommandContext(ctx, binPath)
	cmd.Env = append(os.Environ(),
		"TEST_DB_DSN="+testDSN,
		"TEST_TICKET_URL="+ticketSrv.URL,
		"TEST_IDEM_KEY="+idemKey,
	)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start sigkill_worker: %v", err)
	}

	scanner := bufio.NewScanner(stdout)
	ready := false
	for scanner.Scan() {
		if strings.TrimSpace(scanner.Text()) == "READY_FOR_SIGKILL" {
			ready = true
			break
		}
	}
	if !ready {
		_ = cmd.Process.Kill()
		t.Fatalf("sigkill_worker exited before ready; stderr=%s", stderr.String())
	}

	// Send real OS SIGKILL before tool_call_completed can be persisted.
	if err := cmd.Process.Kill(); err != nil {
		t.Fatalf("SIGKILL failed: %v", err)
	}
	_ = cmd.Wait()

	// Verify exact mid-crash invariants in PG and downstream.
	mu.Lock()
	midCreated := createdCount
	mu.Unlock()
	if midCreated != 1 {
		t.Fatalf("expected 1 downstream ticket at SIGKILL moment, got %d", midCreated)
	}
	midEvs, _ := st.ListEvents(ctx, run.ID)
	if len(midEvs) == 0 || midEvs[len(midEvs)-1].EventType != domain.EventToolCallStarted {
		t.Fatalf("expected last event before SIGKILL to be tool_call_started, got %+v", midEvs)
	}

	// Wait for 400ms lease expiry, then Worker 2 recovers via HTTP ticket driver.
	time.Sleep(500 * time.Millisecond)

	httpDriver := &httpTicketDriver{baseURL: ticketSrv.URL}
	exec2 := recovery.NewExecutor(st, recovery.Config{
		RetryPolicy: retry.Policy{BaseDelay: 5 * time.Millisecond, MaxDelay: 10 * time.Millisecond, MaxAttempts: 3, DisableJitter: true},
		LeaseTTL:    5 * time.Second,
	})
	pool2 := worker.NewPool(st, func(execCtx context.Context, workerID string, acq *store.LeaseAcquisition, s store.RunStore) error {
		receipt, err := exec2.ExecuteOrRecover(execCtx, recovery.ToolRequest{
			RunID: acq.Run.ID, WorkerID: workerID, FencingToken: acq.FencingToken,
			StepName: "create_ticket", ToolName: "ticket_api",
			Capability: domain.ToolCapabilityIdempotent, IdempotencyKey: idemKey,
		}, httpDriver)
		if err != nil {
			return err
		}
		if receipt["ticket_id"] != "SIGKILL-TKT-1" {
			return fmt.Errorf("unexpected receipt: %+v", receipt)
		}
		done := domain.RunStatusCompleted
		_, err = s.CommitTransaction(execCtx, store.CommitRequest{
			RunID: acq.Run.ID, WorkerID: workerID, FencingToken: acq.FencingToken,
			NextStatus: &done, Events: []store.NewEvent{{EventType: domain.EventRunCompleted, StepName: "finish"}},
		})
		return err
	}, worker.Config{LeaseTTL: 5 * time.Second, TaskTypes: []string{"ticket_agent"}})

	worked2, err := pool2.StepOnce(ctx, "pg-worker-after-sigkill")
	if err != nil || !worked2 {
		t.Fatalf("worker-2 takeover after SIGKILL failed: worked=%v err=%v", worked2, err)
	}

	mu.Lock()
	finalCreated := createdCount
	mu.Unlock()
	if finalCreated != 1 {
		t.Fatalf("expected exactly 1 downstream ticket after SIGKILL recovery, got %d", finalCreated)
	}
	finalRun, _ := st.GetRun(ctx, run.ID)
	if finalRun.Status != domain.RunStatusCompleted {
		t.Fatalf("expected completed run, got %s", finalRun.Status)
	}
}

type httpTicketDriver struct {
	baseURL string
}

func (d *httpTicketDriver) Execute(ctx context.Context, req recovery.ToolRequest) recovery.ToolOutcome {
	body, _ := json.Marshal(map[string]string{"idempotency_key": req.IdempotencyKey})
	httpReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, d.baseURL+"/tickets", bytes.NewReader(body))
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		return recovery.ToolOutcome{Ambiguous: true, Err: err}
	}
	defer resp.Body.Close()
	var receipt map[string]any
	dec := json.NewDecoder(resp.Body)
	dec.UseNumber()
	_ = dec.Decode(&receipt)
	return recovery.ToolOutcome{Receipt: receipt}
}

func (d *httpTicketDriver) Lookup(_ context.Context, _ recovery.ToolRequest) recovery.LookupOutcome {
	return recovery.LookupOutcome{Status: recovery.LookupStatusPendingOrUnknown}
}

func TestPostgresIntegration_FencingRejectsLateCommitWhileStillRunning(t *testing.T) {
	db, _, _ := openIsolatedTestDB(t, true, "")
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
	// 1. Initialize an UNTRACKED legacy 0001-only database (raw SQL without schema_migrations) and insert a historical run.
	db, _, _ := openIsolatedTestDB(t, false, "")
	ctx := context.Background()

	raw0001, err := os.ReadFile("../../../migrations/0001_init_core_tables.up.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, string(raw0001)); err != nil {
		t.Fatalf("apply raw 0001 failed: %v", err)
	}

	var histRunID string
	err = db.QueryRowContext(ctx, `
		INSERT INTO runs (tenant_id, thread_id, trace_id, status, input_payload)
		VALUES ('hist-t', 'hist-th', 'hist-tr', 'queued', '{"order_id":9007199254740993}'::jsonb)
		RETURNING id::text
	`).Scan(&histRunID)
	if err != nil {
		t.Fatalf("insert historical 0001 run failed: %v", err)
	}

	// 2. Inject failure right before committing 0002 to prove DDL + schema_migrations roll back together!
	_, hookErr := migrate.UpWithHook(ctx, db, "../../../migrations", "0002", func(version string) error {
		if strings.HasPrefix(version, "0002") {
			return errors.New("injected failure before commit")
		}
		return nil
	})
	if hookErr == nil {
		t.Fatal("expected injected migration hook failure")
	}
	var idxExists sql.NullString
	if err := db.QueryRowContext(ctx, `SELECT to_regclass('uq_events_run_tool_started')::text`).Scan(&idxExists); err != nil {
		t.Fatal(err)
	}
	if idxExists.Valid {
		t.Fatal("0002 DDL was not rolled back when migration transaction aborted")
	}

	// 3. Retry full incremental upgrade from adopted 0001 -> 0002..0006, then verify idempotent re-run.
	applied, err := migrate.Up(ctx, db, "../../../migrations", "")
	if err != nil {
		t.Fatalf("incremental upgrade failed: %v", err)
	}
	if len(applied) != 10 {
		t.Fatalf("expected 10 incremental migrations (0002..0011) after baseline adoption, got %v", applied)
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
	db, _, _ := openIsolatedTestDB(t, true, "")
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
	db, _, _ := openIsolatedTestDB(t, true, "")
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

	forked, _, err := st.ForkRun(ctx, store.ForkRunInput{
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
	db, _, _ := openIsolatedTestDB(t, true, "")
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

func TestPostgresIntegration_Upgrade0005LegacyForkAndSafe0006DowngradeWithTakeoverData(t *testing.T) {
	// 1. Apply through 0005 only, create parent + active continue_same_operation Fork (fork_source_step_name NULL, no _inherited_tool_keys),
	//    save a tool_call_completed under parent key while child is still running, then upgrade 0006 + 0007.
	db, _, _ := openIsolatedTestDB(t, true, "0005")
	migrationsDir := "../../../migrations"
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var parentID, ckptID, childID string
	if err := db.QueryRowContext(ctx, `
		INSERT INTO runs (tenant_id, thread_id, trace_id, task_type, status, fencing_token, last_event_seq, input_payload)
		VALUES ('pg-up', 'th1', 'tr-p', 'demo_echo', 'running', 1, 2, '{"order_id":1}'::jsonb)
		RETURNING id::text
	`).Scan(&parentID); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, `
		INSERT INTO checkpoints (run_id, thread_id, step_name, covered_event_seq, state_snapshot)
		VALUES ($1::uuid, 'th1', 'tool_step', 2, '{"order_id":1}'::jsonb)
		RETURNING id::text
	`, parentID).Scan(&ckptID); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, `
		INSERT INTO runs (tenant_id, thread_id, trace_id, task_type, status, fencing_token, last_event_seq,
		                  parent_run_id, forked_from_checkpoint_id, fork_side_effect_mode, fork_overrides, input_payload)
		VALUES ('pg-up', 'th1', 'tr-c', 'demo_echo', 'queued', 0, 2,
		        $1::uuid, $2::uuid, 'continue_same_operation', '{}'::jsonb, '{"order_id":1}'::jsonb)
		RETURNING id::text
	`, parentID, ckptID).Scan(&childID); err != nil {
		t.Fatal(err)
	}

	// Upgrade to 0006 + 0007 + 0008 and verify fork_source_step_name & _inherited_tool_keys backfilled.
	applied, err := migrate.Up(ctx, db, migrationsDir, "")
	if err != nil {
		t.Fatalf("upgrade 0005 -> latest failed: %v", err)
	}
	if len(applied) != 6 {
		t.Fatalf("expected 0006..0011 applied, got %v", applied)
	}
	st := postgres.New(db)
	upgradedChild, err := st.GetRun(ctx, childID)
	if err != nil {
		t.Fatal(err)
	}
	if upgradedChild.ForkSourceStepName != "tool_step" {
		t.Fatalf("expected backfilled fork_source_step_name=tool_step, got %q", upgradedChild.ForkSourceStepName)
	}
	if key, kErr := store.ResolveEffectiveToolKey(ctx, st, upgradedChild, "tool_step"); kErr != nil || key != parentID+":tool_step" {
		t.Fatalf("expected upgraded legacy fork to resolve parent key %q, got %q err=%v", parentID+":tool_step", key, kErr)
	}

	// 2. Insert a tool_takeover_claimed event and verify downgrading 0006 succeeds without SQLSTATE 23514 AND preserves the row!
	if _, err := db.ExecContext(ctx, `
		INSERT INTO events (run_id, seq, event_type, step_name, fencing_token, idempotency_key, payload)
		VALUES ($1::uuid, 3, 'tool_takeover_claimed', 'tool_step', 2, 'op-takeover-1', '{"strategy":"idempotent"}'::jsonb)
	`, parentID); err != nil {
		t.Fatalf("insert tool_takeover_claimed failed: %v", err)
	}
	// Downgrade 0007 -> 0006 specifically while keeping data tables, verifying takeover event row is preserved (no SQLSTATE 23514).
	for _, f := range []string{"0007_backfill_fork_lineage_and_trace_index.down.sql", "0006_takeover_claim_and_fork_idem.down.sql"} {
		sqlBytes, err := os.ReadFile(filepath.Join(migrationsDir, f))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(ctx, string(sqlBytes)); err != nil {
			t.Fatalf("downgrade %s with existing takeover row failed: %v", f, err)
		}
	}
	var downgradedType string
	if err := db.QueryRowContext(ctx, `SELECT event_type FROM events WHERE run_id = $1::uuid AND seq = 3`, parentID).Scan(&downgradedType); err != nil || downgradedType != "tool_call_reconciling" {
		t.Fatalf("expected preserved takeover event as tool_call_reconciling after 0006 down, got %q err=%v", downgradedType, err)
	}
	// Re-apply 0006 up and verify tool_takeover_claimed is restored seamlessly.
	up0006, err := os.ReadFile(filepath.Join(migrationsDir, "0006_takeover_claim_and_fork_idem.up.sql"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, string(up0006)); err != nil {
		t.Fatalf("re-apply 0006 up failed: %v", err)
	}
	var restoredType string
	if err := db.QueryRowContext(ctx, `SELECT event_type FROM events WHERE run_id = $1::uuid AND seq = 3`, parentID).Scan(&restoredType); err != nil || restoredType != "tool_takeover_claimed" {
		t.Fatalf("expected restored tool_takeover_claimed after 0006 re-up, got %q err=%v", restoredType, err)
	}
}

func TestPostgresIntegration_Recompute0006WrongInheritedKeyAndConcurrentCrossParentForkConflict(t *testing.T) {
	// 1. Seed a 0006-era B(new_operation) -> C(continue_same_operation) where C wrongly carries A's key
	//    and A->B->C where C already persisted in-flight tool_call_started with B's key; then apply 0008.
	db, _, _ := openIsolatedTestDB(t, true, "0006")
	migrationsDir := "../../../migrations"
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var rootA, ckptA, branchB, ckptB, childC, inFlightC string
	_ = db.QueryRowContext(ctx, `INSERT INTO runs (tenant_id, thread_id, trace_id, task_type, status, input_payload) VALUES ('pg-re', 'th', 'tr-a', 'demo_echo', 'completed', '{}'::jsonb) RETURNING id::text`).Scan(&rootA)
	_ = db.QueryRowContext(ctx, `INSERT INTO checkpoints (run_id, thread_id, step_name, covered_event_seq, state_snapshot) VALUES ($1::uuid, 'th', 'tool_step', 2, '{}'::jsonb) RETURNING id::text`, rootA).Scan(&ckptA)
	_ = db.QueryRowContext(ctx, `
		INSERT INTO runs (tenant_id, thread_id, trace_id, task_type, status, parent_run_id, forked_from_checkpoint_id, fork_source_step_name, fork_side_effect_mode, fork_overrides, input_payload)
		VALUES ('pg-re', 'th', 'tr-b', 'demo_echo', 'completed', $1::uuid, $2::uuid, 'tool_step', 'new_operation', jsonb_build_object('_inherited_tool_keys', jsonb_build_object('tool_step', $1::text || ':tool_step')), '{}'::jsonb)
		RETURNING id::text`, rootA, ckptA).Scan(&branchB)
	_ = db.QueryRowContext(ctx, `INSERT INTO checkpoints (run_id, thread_id, step_name, covered_event_seq, state_snapshot) VALUES ($1::uuid, 'th', 'tool_step', 2, '{}'::jsonb) RETURNING id::text`, branchB).Scan(&ckptB)
	_ = db.QueryRowContext(ctx, `
		INSERT INTO runs (tenant_id, thread_id, trace_id, task_type, status, parent_run_id, forked_from_checkpoint_id, fork_source_step_name, fork_side_effect_mode, fork_overrides, input_payload)
		VALUES ('pg-re', 'th', 'tr-c1', 'demo_echo', 'queued', $1::uuid, $2::uuid, 'tool_step', 'continue_same_operation', jsonb_build_object('_inherited_tool_keys', jsonb_build_object('tool_step', $3::text || ':tool_step')), '{}'::jsonb)
		RETURNING id::text`, branchB, ckptB, rootA).Scan(&childC)

	// Also create inFlightC whose own tool_call_started already persisted branchB's key while wrongly inheriting rootA.
	_ = db.QueryRowContext(ctx, `
		INSERT INTO runs (tenant_id, thread_id, trace_id, task_type, status, last_event_seq, parent_run_id, forked_from_checkpoint_id, fork_source_step_name, fork_side_effect_mode, fork_overrides, input_payload)
		VALUES ('pg-re', 'th', 'tr-c2', 'demo_echo', 'running', 2, $1::uuid, $2::uuid, 'tool_step', 'continue_same_operation', jsonb_build_object('_inherited_tool_keys', jsonb_build_object('tool_step', $3::text || ':tool_step')), '{}'::jsonb)
		RETURNING id::text`, branchB, ckptB, rootA).Scan(&inFlightC)
	_, _ = db.ExecContext(ctx, `INSERT INTO events (run_id, seq, event_type, step_name, fencing_token, idempotency_key, tool_capability, payload) VALUES ($1::uuid, 2, 'tool_call_started', 'tool_step', 1, 'persisted-c-key', 'idempotent', '{}'::jsonb)`, inFlightC)

	if _, err := migrate.Up(ctx, db, migrationsDir, ""); err != nil {
		t.Fatalf("upgrade 0006 -> 0008 failed: %v", err)
	}
	st := postgres.New(db)
	gotC, _ := st.GetRun(ctx, childC)
	if k, kErr := store.ResolveEffectiveToolKey(ctx, st, gotC, "tool_step"); kErr != nil || k != branchB+":tool_step" {
		t.Fatalf("0008/0009 should recompute childC inherited key to branchB %q, got %q err=%v", branchB+":tool_step", k, kErr)
	}
	gotInFlight, _ := st.GetRun(ctx, inFlightC)
	if k, kErr := store.ResolveEffectiveToolKey(ctx, st, gotInFlight, "tool_step"); kErr != nil || k != "persisted-c-key" {
		t.Fatalf("in-flight child must preserve persisted tool_call_started key, got %q err=%v", k, kErr)
	}

	// 2. Concurrent ForkRun on DIFFERENT parents with SAME idempotency_key: one succeeds, one MUST get ErrIdempotencyConflict!
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	runs := make(chan domain.Run, 2)
	for _, target := range []struct {
		p, ck string
	}{{rootA, ckptA}, {branchB, ckptB}} {
		wg.Add(1)
		go func(parentID, ckptID string) {
			defer wg.Done()
			r, _, err := st.ForkRun(ctx, store.ForkRunInput{
				ParentRunID: parentID, CheckpointID: ckptID, IdempotencyKey: "race-fork-key-1",
				ForkSideEffectMode: domain.ForkSideEffectNewOperation,
			})
			errs <- err
			runs <- r
		}(target.p, target.ck)
	}
	wg.Wait()
	close(errs)
	close(runs)

	var okCount, conflictCount int
	for e := range errs {
		if e == nil {
			okCount++
		} else if errors.Is(e, domain.ErrIdempotencyConflict) {
			conflictCount++
		} else {
			t.Fatalf("unexpected concurrent fork error: %v", e)
		}
	}
	if okCount != 1 || conflictCount != 1 {
		t.Fatalf("expected 1 success and 1 ErrIdempotencyConflict under concurrent cross-parent fork, got ok=%d conflict=%d", okCount, conflictCount)
	}
}

func TestPostgresIntegration_0009ConflictingIntentsAlignsOnCompletedKey(t *testing.T) {
	// Simulate 0008 DB where Run C has started(key-B), started(key-A), completed(key-A),
	// and stale 0008 _inherited_tool_keys = key-B; then apply 0009 and fork D with continue_same_operation.
	db, _, _ := openIsolatedTestDB(t, true, "0008")
	migrationsDir := "../../../migrations"
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var parentB, ckptB, runC, ckptC string
	_ = db.QueryRowContext(ctx, `INSERT INTO runs (tenant_id, thread_id, trace_id, task_type, status, input_payload) VALUES ('pg-09', 'th', 'tr-b', 'demo_echo', 'completed', '{}'::jsonb) RETURNING id::text`).Scan(&parentB)
	_ = db.QueryRowContext(ctx, `INSERT INTO checkpoints (run_id, thread_id, step_name, covered_event_seq, state_snapshot) VALUES ($1::uuid, 'th', 'tool_step', 2, '{}'::jsonb) RETURNING id::text`, parentB).Scan(&ckptB)
	_ = db.QueryRowContext(ctx, `
		INSERT INTO runs (tenant_id, thread_id, trace_id, task_type, status, last_event_seq, parent_run_id, forked_from_checkpoint_id, fork_source_step_name, fork_side_effect_mode, fork_overrides, input_payload)
		VALUES ('pg-09', 'th', 'tr-c', 'demo_echo', 'completed', 4, $1::uuid, $2::uuid, 'tool_step', 'continue_same_operation', jsonb_build_object('_inherited_tool_keys', jsonb_build_object('tool_step', 'key-B')), '{}'::jsonb)
		RETURNING id::text`, parentB, ckptB).Scan(&runC)
	_ = db.QueryRowContext(ctx, `INSERT INTO checkpoints (run_id, thread_id, step_name, covered_event_seq, state_snapshot) VALUES ($1::uuid, 'th', 'tool_step', 1, '{}'::jsonb) RETURNING id::text`, runC).Scan(&ckptC)
	_, _ = db.ExecContext(ctx, `
		INSERT INTO events (run_id, seq, event_type, step_name, fencing_token, idempotency_key, tool_capability, payload) VALUES
		($1::uuid, 2, 'tool_call_started', 'tool_step', 1, 'key-B', 'idempotent', '{}'::jsonb),
		($1::uuid, 3, 'tool_call_started', 'tool_step', 2, 'key-A', 'idempotent', '{}'::jsonb),
		($1::uuid, 4, 'tool_call_completed', 'tool_step', 2, 'key-A', 'idempotent', '{"receipt":{"ticket_id":"T-A"}}'::jsonb)
	`, runC)

	if _, err := migrate.Up(ctx, db, migrationsDir, ""); err != nil {
		t.Fatalf("upgrade 0008 -> 0009 failed: %v", err)
	}
	st := postgres.New(db)
	gotC, err := st.GetRun(ctx, runC)
	if err != nil {
		t.Fatal(err)
	}
	if inh := store.ExtractInheritedToolKeys(gotC.ForkOverrides)["tool_step"]; inh != "key-A" {
		t.Fatalf("0009 should align runC _inherited_tool_keys to confirmed key-A, got %q", inh)
	}
	forkD, _, err := st.ForkRun(ctx, store.ForkRunInput{
		ParentRunID: runC, CheckpointID: ckptC, ForkSideEffectMode: domain.ForkSideEffectContinueSameOperation,
	})
	if err != nil {
		t.Fatal(err)
	}
	if inhD := store.ExtractInheritedToolKeys(forkD.ForkOverrides)["tool_step"]; inhD != "key-A" {
		t.Fatalf("forkD should inherit confirmed key-A, got %q", inhD)
	}
	if effD, err := store.ResolveEffectiveToolKey(ctx, st, forkD, "tool_step"); err != nil || effD != "key-A" {
		t.Fatalf("forkD effective key should match inherited key-A, got %q err=%v", effD, err)
	}
}

func TestPostgresIntegration_0010NestedAmbiguityRejectedAcrossGrandchildFork(t *testing.T) {
	// Test both 0009->0010 migration scenarios:
	// (a) root has [started(A), started(B)], 0 completed -> child inherited stale A under 0009
	// (b) root has [completed(A), completed(B)] -> child inherited stale B under 0009
	// After 0010, child._inherited_tool_keys must be stripped AND ForkRun(child, continue_same_operation) must return ErrAmbiguousToolKey!
	db, _, _ := openIsolatedTestDB(t, true, "0009")
	migrationsDir := "../../../migrations"
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var childUnconf, ckUnconf, childTwoComp, ckTwoComp string
	_ = db.QueryRowContext(ctx, `
		WITH r AS (INSERT INTO runs (tenant_id, thread_id, trace_id, task_type, status, last_event_seq, input_payload) VALUES ('pg-10', 'th1', 'tr1', 'demo_echo', 'running', 3, '{}'::jsonb) RETURNING id),
		ev AS (INSERT INTO events (run_id, seq, event_type, step_name, fencing_token, idempotency_key, payload) SELECT r.id, v.seq, 'tool_call_started', 'tool_step', v.ftok, v.k, '{}'::jsonb FROM r CROSS JOIN (VALUES (2,1,'A'),(3,2,'B')) v(seq,ftok,k)),
		ckp AS (INSERT INTO checkpoints (run_id, thread_id, step_name, covered_event_seq, state_snapshot) SELECT id, 'th1', 'tool_step', 1, '{}'::jsonb FROM r RETURNING id, run_id),
		ch AS (INSERT INTO runs (tenant_id, thread_id, trace_id, task_type, status, parent_run_id, forked_from_checkpoint_id, fork_source_step_name, fork_side_effect_mode, fork_overrides, input_payload) SELECT 'pg-10', 'th1', 'tr1c', 'demo_echo', 'completed', ckp.run_id, ckp.id, 'tool_step', 'continue_same_operation', '{"_inherited_tool_keys":{"tool_step":"A"}}'::jsonb, '{}'::jsonb FROM ckp RETURNING id),
		ckc AS (INSERT INTO checkpoints (run_id, thread_id, step_name, covered_event_seq, state_snapshot) SELECT id, 'th1', 'tool_step', 1, '{}'::jsonb FROM ch RETURNING id, run_id)
		SELECT run_id::text || ',' || id::text FROM ckc;
	`).Scan(&childUnconf)
	parts1 := strings.Split(childUnconf, ",")
	childUnconf, ckUnconf = parts1[0], parts1[1]

	_ = db.QueryRowContext(ctx, `
		WITH r AS (INSERT INTO runs (tenant_id, thread_id, trace_id, task_type, status, last_event_seq, input_payload) VALUES ('pg-10', 'th2', 'tr2', 'demo_echo', 'completed', 5, '{}'::jsonb) RETURNING id),
		ev AS (INSERT INTO events (run_id, seq, event_type, step_name, fencing_token, idempotency_key, payload) SELECT r.id, v.seq, v.et, 'tool_step', v.ftok, v.k, '{}'::jsonb FROM r CROSS JOIN (VALUES (2,'tool_call_started',1,'A'),(3,'tool_call_completed',1,'A'),(4,'tool_call_started',2,'B'),(5,'tool_call_completed',2,'B')) v(seq,et,ftok,k)),
		ckp AS (INSERT INTO checkpoints (run_id, thread_id, step_name, covered_event_seq, state_snapshot) SELECT id, 'th2', 'tool_step', 1, '{}'::jsonb FROM r RETURNING id, run_id),
		ch AS (INSERT INTO runs (tenant_id, thread_id, trace_id, task_type, status, parent_run_id, forked_from_checkpoint_id, fork_source_step_name, fork_side_effect_mode, fork_overrides, input_payload) SELECT 'pg-10', 'th2', 'tr2c', 'demo_echo', 'completed', ckp.run_id, ckp.id, 'tool_step', 'continue_same_operation', '{"_inherited_tool_keys":{"tool_step":"B"}}'::jsonb, '{}'::jsonb FROM ckp RETURNING id),
		ckc AS (INSERT INTO checkpoints (run_id, thread_id, step_name, covered_event_seq, state_snapshot) SELECT id, 'th2', 'tool_step', 1, '{}'::jsonb FROM ch RETURNING id, run_id)
		SELECT run_id::text || ',' || id::text FROM ckc;
	`).Scan(&childTwoComp)
	parts2 := strings.Split(childTwoComp, ",")
	childTwoComp, ckTwoComp = parts2[0], parts2[1]

	if _, err := migrate.Up(ctx, db, migrationsDir, ""); err != nil {
		t.Fatalf("upgrade 0009 -> 0010 failed: %v", err)
	}
	st := postgres.New(db)
	for _, tc := range []struct {
		id, ck string
	}{{childUnconf, ckUnconf}, {childTwoComp, ckTwoComp}} {
		got, err := st.GetRun(ctx, tc.id)
		if err != nil {
			t.Fatal(err)
		}
		if len(store.ExtractInheritedToolKeys(got.ForkOverrides)) != 0 {
			t.Fatalf("expected 0010 to strip _inherited_tool_keys on child of ambiguous root, got %s", string(got.ForkOverrides))
		}
		if _, _, fErr := st.ForkRun(ctx, store.ForkRunInput{
			ParentRunID: tc.id, CheckpointID: tc.ck, ForkSideEffectMode: domain.ForkSideEffectContinueSameOperation,
		}); !errors.Is(fErr, domain.ErrAmbiguousToolKey) {
			t.Fatalf("expected nested continue_same_operation fork on %s to fail with ErrAmbiguousToolKey, got %v", tc.id, fErr)
		}
	}

	// Verify intermediate child with its OWN tool_call_started AND ambiguous grandparent ALSO fails with ErrAmbiguousToolKey,
	// AND Postgres RecordSpan ON CONFLICT DO NOTHING deduplicates matching SpanID!
	var midStartedID, ckMidStartedID string
	var tmpRow string
	_ = db.QueryRowContext(ctx, `
		WITH r AS (INSERT INTO runs (tenant_id, thread_id, trace_id, task_type, status, last_event_seq, input_payload) VALUES ('pg-10', 'th3', 'tr3', 'demo_echo', 'running', 3, '{}'::jsonb) RETURNING id),
		ev AS (INSERT INTO events (run_id, seq, event_type, step_name, fencing_token, idempotency_key, payload) SELECT r.id, v.seq, 'tool_call_started', 'tool_step', v.ftok, v.k, '{}'::jsonb FROM r CROSS JOIN (VALUES (2,1,'G1'),(3,2,'G2')) v(seq,ftok,k)),
		ckp AS (INSERT INTO checkpoints (run_id, thread_id, step_name, covered_event_seq, state_snapshot) SELECT id, 'th3', 'tool_step', 1, '{}'::jsonb FROM r RETURNING id, run_id),
		ch AS (INSERT INTO runs (tenant_id, thread_id, trace_id, task_type, status, last_event_seq, parent_run_id, forked_from_checkpoint_id, fork_source_step_name, fork_side_effect_mode, fork_overrides, input_payload) SELECT 'pg-10', 'th3', 'tr3c', 'demo_echo', 'completed', 2, ckp.run_id, ckp.id, 'tool_step', 'continue_same_operation', '{"_ambiguous_tool_keys":true}'::jsonb, '{}'::jsonb FROM ckp RETURNING id),
		cev AS (INSERT INTO events (run_id, seq, event_type, step_name, fencing_token, idempotency_key, payload) SELECT ch.id, 2, 'tool_call_started', 'tool_step', 1, 'mid-k', '{}'::jsonb FROM ch),
		ckc AS (INSERT INTO checkpoints (run_id, thread_id, step_name, covered_event_seq, state_snapshot) SELECT id, 'th3', 'tool_step', 1, '{}'::jsonb FROM ch RETURNING id, run_id)
		SELECT run_id::text || ',' || id::text FROM ckc;
	`).Scan(&tmpRow)
	ps := strings.Split(tmpRow, ",")
	midStartedID, ckMidStartedID = ps[0], ps[1]
	if _, _, fErr := st.ForkRun(ctx, store.ForkRunInput{
		ParentRunID: midStartedID, CheckpointID: ckMidStartedID, ForkSideEffectMode: domain.ForkSideEffectContinueSameOperation,
	}); !errors.Is(fErr, domain.ErrAmbiguousToolKey) {
		t.Fatalf("expected middle run with own tool_call_started + ambiguous grandparent to return ErrAmbiguousToolKey, got %v", fErr)
	}

	dupSpan := domain.Span{
		RunID: midStartedID, TenantID: "pg-10", TraceID: "tr3c", SpanID: "dedupe-span-id",
		Name: "tool.echo", SpanKind: domain.SpanKindTool, StepName: "tool_step", Status: domain.SpanStatusOK,
		CostMicros: 50, StartedAt: time.Now().UTC(), EndedAt: time.Now().UTC(),
	}
	if err := st.RecordSpan(ctx, dupSpan); err != nil {
		t.Fatalf("first RecordSpan failed: %v", err)
	}
	if err := st.RecordSpan(ctx, dupSpan); err != nil {
		t.Fatalf("duplicate RecordSpan should be idempotent (DO NOTHING), got %v", err)
	}
	listed, _ := st.ListSpans(ctx, midStartedID)
	if len(listed) != 1 {
		t.Fatalf("expected exactly 1 deduplicated span row, got %d", len(listed))
	}

	// Simulate P1-A across two PG workers: Worker 1 pauses its original Span insert (with work_key/DeterministicSpanID)
	// while lease expires, Worker 2 backfills & completes the run, then Worker 1's delayed Span lands in PG.
	// Total billed work must stay 570 / 700 (not 874 / 1130).
	lateRun, _, _ := st.CreateRun(ctx, store.CreateRunInput{
		TenantID: "pg-10", ThreadID: "th-late", TraceID: "tr-late", TaskType: "demo_echo",
		ModelID: "gpt-4.1-mini", PromptVersion: "v1", PricingVersion: "2026-12",
	})
	acqW1, err := st.AcquireOrTakeoverLease(ctx, "pg-w1", 20*time.Millisecond, "demo_echo")
	for err == nil && acqW1 != nil && acqW1.Run.ID != lateRun.ID {
		acqW1, err = st.AcquireOrTakeoverLease(ctx, "pg-w1", 20*time.Millisecond, "demo_echo")
	}
	if err != nil || acqW1 == nil {
		t.Fatalf("acquire lateRun failed: %v", err)
	}
	wkPlan := "demo:" + lateRun.ID + ":plan_step:ft1"
	sidPlan := telemetry.DeterministicSpanID(wkPlan)
	_, err = st.CommitTransaction(ctx, store.CommitRequest{
		RunID: lateRun.ID, WorkerID: "pg-w1", FencingToken: acqW1.FencingToken,
		Events: []store.NewEvent{
			{EventType: domain.EventLLMCallCompleted, StepName: "plan_step", Payload: json.RawMessage(`{"input_tokens":320,"output_tokens":110,"cost_micros":304,"cost_status":"priced","latency_ms":25,"work_key":"` + wkPlan + `","span_id":"` + sidPlan + `"}`)},
		},
	})
	if err != nil {
		t.Fatalf("commit w1 plan event failed: %v", err)
	}
	// Let w1 lease expire, then w2 takes over, backfills sidPlan, adds tool+synth, and completes the run!
	time.Sleep(40 * time.Millisecond)
	acqW2, err := st.AcquireOrTakeoverLease(ctx, "pg-w2", 10*time.Second, "demo_echo")
	if err != nil || acqW2 == nil || acqW2.Run.ID != lateRun.ID {
		t.Fatalf("w2 takeover failed: acq=%v err=%v", acqW2, err)
	}
	doneStatus := domain.RunStatusCompleted
	_, _ = st.CommitTransaction(ctx, store.CommitRequest{
		RunID: lateRun.ID, WorkerID: "pg-w2", FencingToken: acqW2.FencingToken, NextStatus: &doneStatus,
		Events: []store.NewEvent{
			{EventType: domain.EventToolCallStarted, StepName: "tool_step", IdempotencyKey: lateRun.ID + ":tool_step"},
			{EventType: domain.EventToolCallCompleted, StepName: "tool_step", IdempotencyKey: lateRun.ID + ":tool_step"},
			{EventType: domain.EventLLMCallCompleted, StepName: "synthesize_step", Payload: json.RawMessage(`{"input_tokens":180,"output_tokens":90,"cost_micros":216,"cost_status":"priced","latency_ms":20}`)},
		},
	})
	recPG := telemetry.NewRecorder(st, time.Now)
	_, _ = recPG.Start(telemetry.SpanInput{RunID: lateRun.ID, TenantID: "pg-10", TraceID: "tr-late", SpanID: sidPlan, Kind: domain.SpanKindLLM, StepName: "plan_step"}).Finish(ctx, 320, 110, 304, nil, map[string]any{"cost_status": "priced", "work_key": wkPlan, "execution_mode": "span_backfill"})
	_, _ = recPG.Start(telemetry.SpanInput{RunID: lateRun.ID, TenantID: "pg-10", TraceID: "tr-late", Kind: domain.SpanKindTool, StepName: "tool_step"}).Finish(ctx, 0, 0, 50, nil, map[string]any{"cost_status": "priced"})
	_, _ = recPG.Start(telemetry.SpanInput{RunID: lateRun.ID, TenantID: "pg-10", TraceID: "tr-late", Kind: domain.SpanKindLLM, StepName: "synthesize_step"}).Finish(ctx, 180, 90, 216, nil, map[string]any{"cost_status": "priced"})

	// Now Worker 1's delayed original RecordSpan lands after completion!
	if err := st.RecordSpan(ctx, domain.Span{
		RunID: lateRun.ID, TenantID: "pg-10", TraceID: "tr-late", SpanID: sidPlan,
		Name: "gen_ai.plan", SpanKind: domain.SpanKindLLM, StepName: "plan_step", Status: domain.SpanStatusOK,
		InputTokens: 320, OutputTokens: 110, CostMicros: 304, StartedAt: time.Now().UTC(), EndedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("late RecordSpan errored: %v", err)
	}
	diffLate, err := store.ComputeRunDiffFromStore(ctx, st, lateRun.ID, lateRun.ID)
	if err != nil {
		t.Fatalf("ComputeRunDiffFromStore failed: %v", err)
	}
	if diffLate.EffectiveTotal.CostMicros != 570 || diffLate.EffectiveTotal.InputTokens+diffLate.EffectiveTotal.OutputTokens != 700 || diffLate.PricingStatus != "complete" {
		t.Fatalf("expected late original span to keep exact 570/700/complete, got %+v", diffLate)
	}
}

func TestPostgresIntegration_Phase4RAGACLsAndSemanticCacheIsolation(t *testing.T) {
	db, _, _ := openIsolatedTestDB(t, true, "")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	sqlRAG := rag.NewSQLStore(db)
	svc := rag.NewService(sqlRAG)

	doc, err := svc.IngestDocument(ctx, rag.IngestRequest{
		TenantID:        "pg-t1",
		KBVersion:       "kb-2026-12",
		DocKey:          "incident-playbook",
		Title:           "Fencing Playbook",
		Content:         "Use Postgres fencing_token for takeover safety",
		AllowedSubjects: []string{"alice"},
	})
	if err != nil {
		t.Fatalf("PG RAG ingest failed: %v", err)
	}

	reqAlice := rag.SearchRequest{
		TenantID: "pg-t1", Subject: "alice", Role: "viewer", KBVersion: "kb-2026-12",
		ModelID: "gpt-4.1-mini", PromptVersion: "v1", Query: "fencing takeover safety", TopK: 5, UseCache: true,
	}
	resAlice, err := svc.Search(ctx, reqAlice)
	if err != nil || len(resAlice.Hits) != 1 || resAlice.Hits[0].Document.ID != doc.ID {
		t.Fatalf("expected Alice authorized on PG RAG, got %+v err=%v", resAlice, err)
	}
	digest, _ := sqlRAG.EffectiveACLDigest(ctx, "pg-t1", []string{"user:alice", "role:viewer"}, "kb-2026-12")
	if err := svc.StoreCache(ctx, reqAlice, digest, "pg-cached-answer"); err != nil {
		t.Fatalf("StoreCache PG failed: %v", err)
	}
	hitAlice, _ := svc.Search(ctx, reqAlice)
	if !hitAlice.CacheHit || hitAlice.CachedAnswer != "pg-cached-answer" {
		t.Fatalf("expected PG semantic cache hit, got %+v", hitAlice)
	}

	// Cross-tenant and unauthorized user are denied.
	resBob, _ := svc.Search(ctx, rag.SearchRequest{TenantID: "pg-t1", Subject: "bob", Role: "viewer", KBVersion: "kb-2026-12", Query: "fencing takeover safety", UseCache: true})
	if len(resBob.Hits) != 0 || resBob.CacheHit || resBob.FilteredDenied != 1 {
		t.Fatalf("expected Bob denied on PG RAG & cache, got %+v", resBob)
	}

	// Revoke Alice and verify immediate denial + cache invalidation.
	if err := svc.RevokeAccess(ctx, rag.RevokeRequest{TenantID: "pg-t1", DocID: doc.ID, Subject: "alice"}); err != nil {
		t.Fatalf("PG revoke failed: %v", err)
	}
	afterRevoke, _ := svc.Search(ctx, reqAlice)
	if len(afterRevoke.Hits) != 0 || afterRevoke.CacheHit || afterRevoke.FilteredDenied != 1 {
		t.Fatalf("expected immediate PG ACL revocation, got %+v", afterRevoke)
	}
}
