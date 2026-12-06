// Command runtime provides the CLI entrypoint for Phase 1 durable agent runtime
// operations: versioned migrations, run enqueueing, scoped worker pool execution, and inspection.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/migrate"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/recovery"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store/postgres"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/worker"
)

const defaultDSN = "postgres://ai_infra:ai_infra_dev@localhost:5432/ai_infra?sslmode=disable"

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = defaultDSN
	}

	cmd := os.Args[1]
	args := os.Args[2:]

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		log.Fatalf("open database: %v", err)
	}
	defer db.Close()

	if err := db.PingContext(ctx); err != nil {
		log.Fatalf("ping database: %v", err)
	}

	switch cmd {
	case "migrate":
		runMigrate(ctx, db, args)
	case "enqueue":
		runEnqueue(ctx, db, args)
	case "worker":
		runWorker(ctx, db, args)
	case "inspect":
		runInspect(ctx, db, args)
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "Usage: runtime <migrate|enqueue|worker|inspect> [flags]")
}

func runMigrate(ctx context.Context, db *sql.DB, args []string) {
	fs := flag.NewFlagSet("migrate", flag.ExitOnError)
	dir := fs.String("dir", "migrations", "path to SQL migrations directory")
	maxVer := fs.String("to", "", "optional max migration prefix/filename to apply")
	_ = fs.Parse(args)

	applied, err := migrate.Up(ctx, db, *dir, *maxVer)
	if err != nil {
		log.Fatalf("migrate failed: %v", err)
	}
	if len(applied) == 0 {
		fmt.Println("migrations up to date")
		return
	}
	for _, name := range applied {
		fmt.Printf("applied %s\n", name)
	}
}

func runEnqueue(ctx context.Context, db *sql.DB, args []string) {
	fs := flag.NewFlagSet("enqueue", flag.ExitOnError)
	tenant := fs.String("tenant", "default-tenant", "tenant ID")
	thread := fs.String("thread", "default-thread", "thread ID")
	trace := fs.String("trace", fmt.Sprintf("trace-%d", time.Now().UnixNano()), "trace ID")
	taskType := fs.String("task-type", "default", "task type for worker routing (e.g. demo_echo)")
	idem := fs.String("idempotency-key", "", "optional run idempotency key")
	input := fs.String("input", `{"task":"demo"}`, "JSON input payload")
	_ = fs.Parse(args)

	st := postgres.New(db)
	run, created, err := st.CreateRun(ctx, store.CreateRunInput{
		TenantID:       *tenant,
		ThreadID:       *thread,
		TraceID:        *trace,
		TaskType:       *taskType,
		IdempotencyKey: *idem,
		InputPayload:   json.RawMessage(*input),
	})
	if err != nil {
		log.Fatalf("enqueue run: %v", err)
	}

	out, _ := json.MarshalIndent(map[string]any{
		"created":   created,
		"run_id":    run.ID,
		"task_type": run.TaskType,
		"status":    run.Status,
		"trace":     run.TraceID,
	}, "", "  ")
	fmt.Println(string(out))
}

func runWorker(ctx context.Context, db *sql.DB, args []string) {
	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	prefix := fs.String("prefix", "worker", "worker ID prefix")
	concurrency := fs.Int("concurrency", 2, "concurrent worker goroutines")
	leaseTTL := fs.Duration("lease-ttl", 15*time.Second, "run lease TTL")
	once := fs.Bool("once", false, "process at most one run and exit")
	taskTypesRaw := fs.String("task-types", "demo_echo", "comma-separated task_type values handled by this worker")
	_ = fs.Parse(args)

	var taskTypes []string
	for _, part := range strings.Split(*taskTypesRaw, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			taskTypes = append(taskTypes, trimmed)
		}
	}
	if len(taskTypes) == 0 {
		log.Fatal("--task-types must specify at least one task_type")
	}

	st := postgres.New(db)
	exec := recovery.NewExecutor(st, recovery.Config{
		LeaseTTL: *leaseTTL,
	})
	driver := &cliEchoDriver{}

	pool := worker.NewPool(st, func(execCtx context.Context, workerID string, acq *store.LeaseAcquisition, s store.RunStore) error {
		if acq.Run.TaskType != "demo_echo" {
			return fmt.Errorf("no handler registered for task_type %q", acq.Run.TaskType)
		}
		receipt, err := exec.ExecuteOrRecover(execCtx, recovery.ToolRequest{
			RunID:          acq.Run.ID,
			WorkerID:       workerID,
			FencingToken:   acq.FencingToken,
			StepName:       "default_step",
			ToolName:       "echo_tool",
			Capability:     domain.ToolCapabilityIdempotent,
			IdempotencyKey: fmt.Sprintf("%s:default_step", acq.Run.ID),
			Args:           map[string]any{"worker": workerID},
		}, driver)
		if err != nil {
			return err
		}

		done := domain.RunStatusCompleted
		outBytes, _ := json.Marshal(receipt)
		_, commitErr := s.CommitTransaction(execCtx, store.CommitRequest{
			RunID:         acq.Run.ID,
			WorkerID:      workerID,
			FencingToken:  acq.FencingToken,
			NextStatus:    &done,
			OutputPayload: outBytes,
			Events: []store.NewEvent{
				{
					EventType: domain.EventRunCompleted,
					StepName:  "finish",
					Payload:   domain.RedactPayload(map[string]any{"summary": "completed"}),
				},
			},
		})
		return commitErr
	}, worker.Config{
		WorkerPrefix:  *prefix,
		Concurrency:   *concurrency,
		LeaseTTL:      *leaseTTL,
		RenewInterval: *leaseTTL / 3,
		PollInterval:  200 * time.Millisecond,
		TaskTypes:     taskTypes,
	})

	if *once {
		worked, err := pool.StepOnce(ctx, fmt.Sprintf("%s-1", *prefix))
		if err != nil {
			log.Fatalf("worker step failed: %v", err)
		}
		log.Printf("worker step completed worked=%v task_types=%v", worked, taskTypes)
		return
	}

	log.Printf("starting worker pool prefix=%s concurrency=%d lease_ttl=%s task_types=%v", *prefix, *concurrency, *leaseTTL, taskTypes)
	if err := pool.Run(ctx); err != nil {
		log.Fatalf("worker pool exited with error: %v", err)
	}
	log.Println("worker pool shut down gracefully")
}

func runInspect(ctx context.Context, db *sql.DB, args []string) {
	fs := flag.NewFlagSet("inspect", flag.ExitOnError)
	runID := fs.String("run-id", "", "run ID to inspect")
	_ = fs.Parse(args)
	if *runID == "" {
		log.Fatal("--run-id is required")
	}

	st := postgres.New(db)
	run, err := st.GetRun(ctx, *runID)
	if err != nil {
		log.Fatalf("get run: %v", err)
	}
	events, err := st.ListEvents(ctx, *runID)
	if err != nil {
		log.Fatalf("list events: %v", err)
	}
	ckpts, err := st.ListCheckpoints(ctx, *runID)
	if err != nil {
		log.Fatalf("list checkpoints: %v", err)
	}

	out, _ := json.MarshalIndent(map[string]any{
		"run":         run,
		"events":      events,
		"checkpoints": ckpts,
	}, "", "  ")
	fmt.Println(string(out))
}

type cliEchoDriver struct{}

func (d *cliEchoDriver) Execute(_ context.Context, req recovery.ToolRequest) recovery.ToolOutcome {
	return recovery.ToolOutcome{
		Receipt: map[string]any{
			"tool":            req.ToolName,
			"idempotency_key": req.IdempotencyKey,
			"executed_at":     time.Now().UTC().Format(time.RFC3339),
		},
	}
}

func (d *cliEchoDriver) Lookup(_ context.Context, _ recovery.ToolRequest) recovery.LookupOutcome {
	return recovery.LookupOutcome{Status: recovery.LookupStatusConfirmedAbsent}
}
