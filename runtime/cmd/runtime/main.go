// Command runtime provides the CLI and Phase 2/3 HTTP control plane entrypoint:
// versioned migrations, run enqueueing, validated worker pool execution, inspection, and serve.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/api"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/auth"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/llm"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/migrate"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/recovery"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/retry"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store/postgres"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/telemetry"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/worker"
)

const defaultDSN = "postgres://ai_infra:ai_infra_dev@localhost:5432/ai_infra?sslmode=disable"

var supportedTaskTypes = map[string]bool{
	"demo_echo":    true,
	"ticket_agent": true,
}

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
	case "serve":
		runServe(ctx, db, args)
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "Usage: runtime <migrate|enqueue|worker|inspect|serve> [flags]")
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
	taskType := fs.String("task-type", "default", "task type for worker routing (demo_echo | ticket_agent)")
	modelID := fs.String("model", "gpt-4.1-mini", "model ID")
	promptVer := fs.String("prompt-version", "v1", "prompt version")
	pricingVer := fs.String("pricing-version", "2026-12", "pricing version")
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
		ModelID:        *modelID,
		PromptVersion:  *promptVer,
		PricingVersion: *pricingVer,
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

func newRuntimePool(
	st store.RunStore,
	prefix string,
	concurrency int,
	leaseTTL time.Duration,
	taskTypes []string,
	gatewayURL string,
) *worker.Pool {
	exec := recovery.NewExecutor(st, recovery.Config{LeaseTTL: leaseTTL})
	rec := telemetry.NewRecorder(st, nil)
	driver := &cliEchoDriver{}
	var gw *llm.GatewayClient
	if gatewayURL != "" {
		gw = &llm.GatewayClient{
			BaseURL:      strings.TrimRight(gatewayURL, "/"),
			APIKey:       os.Getenv("LLM_GATEWAY_API_KEY"),
			PricingTable: llm.DefaultPricingTable(),
			Policy:       retry.DefaultPolicy(),
			Store:        st,
			Recorder:     rec,
			LeaseTTL:     leaseTTL,
		}
	}

	return worker.NewPool(st, func(execCtx context.Context, workerID string, acq *store.LeaseAcquisition, s store.RunStore) error {
		if !supportedTaskTypes[acq.Run.TaskType] {
			return fmt.Errorf("no handler registered for task_type %q", acq.Run.TaskType)
		}

		rootSpan := rec.Start(telemetry.SpanInput{
			RunID:          acq.Run.ID,
			TenantID:       acq.Run.TenantID,
			TraceID:        acq.Run.TraceID,
			Name:           "agent.run",
			Kind:           domain.SpanKindRun,
			ModelID:        acq.Run.ModelID,
			PromptVersion:  acq.Run.PromptVersion,
			PricingVersion: acq.Run.PricingVersion,
		})

		sourceStep := acq.Run.ForkSourceStepName
		shouldRunPlan := acq.Run.ForkedFromCheckpointID == "" || sourceStep == "" || sourceStep == "plan_step"
		shouldRunTool := shouldRunPlan || sourceStep == "tool_step"

		if shouldRunPlan {
			// Save pre-step checkpoint strictly BEFORE executing plan_step.
			if _, err := s.CommitTransaction(execCtx, store.CommitRequest{
				RunID:        acq.Run.ID,
				WorkerID:     workerID,
				FencingToken: acq.FencingToken,
				Checkpoint: &store.NewCheckpoint{
					StepName:      "plan_step",
					StateSnapshot: acq.Run.InputPayload,
				},
			}); err != nil {
				_, _ = rootSpan.Finish(execCtx, 0, 0, 0, err, nil)
				return err
			}

			if err := runPlanStep(execCtx, s, rec, gw, rootSpan.SpanID(), workerID, acq); err != nil {
				_, _ = rootSpan.Finish(execCtx, 0, 0, 0, err, nil)
				return err
			}
		}

		var receipt map[string]any
		if shouldRunTool {
			// Save pre-step checkpoint strictly BEFORE executing tool_step.
			if _, err := s.CommitTransaction(execCtx, store.CommitRequest{
				RunID:        acq.Run.ID,
				WorkerID:     workerID,
				FencingToken: acq.FencingToken,
				Checkpoint: &store.NewCheckpoint{
					StepName:      "tool_step",
					StateSnapshot: acq.Run.InputPayload,
				},
				Events: []store.NewEvent{
					{EventType: domain.EventStepStarted, StepName: "tool_step", Payload: domain.RedactPayload(map[string]any{"step": "tool_step", "attempt": 1})},
				},
			}); err != nil {
				_, _ = rootSpan.Finish(execCtx, 0, 0, 0, err, nil)
				return err
			}

			toolIdemKey := store.ResolveToolIdempotencyKey(acq.Run, "tool_step")
			toolSpan := rec.Start(telemetry.SpanInput{
				RunID: acq.Run.ID, TenantID: acq.Run.TenantID, TraceID: acq.Run.TraceID,
				ParentSpanID: rootSpan.SpanID(), Name: "tool.echo", Kind: domain.SpanKindTool,
				StepName: "tool_step", ModelID: acq.Run.ModelID, PromptVersion: acq.Run.PromptVersion, PricingVersion: acq.Run.PricingVersion,
			})
			var err error
			receipt, err = exec.ExecuteOrRecover(execCtx, recovery.ToolRequest{
				RunID:          acq.Run.ID,
				WorkerID:       workerID,
				FencingToken:   acq.FencingToken,
				StepName:       "tool_step",
				ToolName:       "echo_tool",
				Capability:     domain.ToolCapabilityIdempotent,
				IdempotencyKey: toolIdemKey,
				Args:           map[string]any{"worker": workerID, "fork_mode": string(acq.Run.ForkSideEffectMode)},
			}, driver)
			_, _ = toolSpan.Finish(execCtx, 0, 0, 50, err, nil)
			if err != nil {
				_, _ = rootSpan.Finish(execCtx, 0, 0, 0, err, nil)
				return err
			}
		}

		if err := runSynthesizeStep(execCtx, rec, gw, rootSpan.SpanID(), workerID, acq); err != nil {
			_, _ = rootSpan.Finish(execCtx, 0, 0, 0, err, nil)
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
		_, _ = rootSpan.Finish(execCtx, 0, 0, 0, commitErr, nil)
		return commitErr
	}, worker.Config{
		WorkerPrefix:  prefix,
		Concurrency:   concurrency,
		LeaseTTL:      leaseTTL,
		RenewInterval: leaseTTL / 3,
		PollInterval:  200 * time.Millisecond,
		TaskTypes:     taskTypes,
	})
}

func runPlanStep(
	ctx context.Context,
	s store.RunStore,
	rec *telemetry.Recorder,
	gw *llm.GatewayClient,
	parentSpanID, workerID string,
	acq *store.LeaseAcquisition,
) error {
	if acq.Run.TaskType == "ticket_agent" && gw != nil {
		_, err := gw.ChatCompletions(ctx, llm.ChatRequest{
			RunID: acq.Run.ID, TenantID: acq.Run.TenantID, TraceID: acq.Run.TraceID,
			WorkerID: workerID, FencingToken: acq.FencingToken, StepName: "plan_step",
			ParentSpanID: parentSpanID, ModelID: acq.Run.ModelID,
			PromptVersion: acq.Run.PromptVersion, PricingVersion: acq.Run.PricingVersion,
			Messages: []llm.ChatMessage{{Role: "user", Content: string(acq.Run.InputPayload)}},
		})
		return err
	}

	if _, err := s.CommitTransaction(ctx, store.CommitRequest{
		RunID: acq.Run.ID, WorkerID: workerID, FencingToken: acq.FencingToken,
		Events: []store.NewEvent{
			{EventType: domain.EventStepStarted, StepName: "plan_step", Payload: domain.RedactPayload(map[string]any{"step": "plan_step", "attempt": 1})},
			{EventType: domain.EventLLMCallStarted, StepName: "plan_step", Payload: domain.RedactPayload(map[string]any{"model_id": acq.Run.ModelID, "prompt_version": acq.Run.PromptVersion, "attempt": 1})},
			{EventType: domain.EventLLMCallCompleted, StepName: "plan_step", Payload: domain.RedactPayload(map[string]any{"model_id": acq.Run.ModelID, "prompt_version": acq.Run.PromptVersion, "input_tokens": 320, "output_tokens": 110, "latency_ms": 25})},
		},
	}); err != nil {
		return err
	}
	costMicros, known := llm.ComputeCostMicros(llm.DefaultPricingTable(), acq.Run.ModelID, acq.Run.PricingVersion, 320, 110)
	costStatus := "unknown_pricing"
	if known {
		costStatus = "priced"
	}
	llmSpan := rec.Start(telemetry.SpanInput{
		RunID: acq.Run.ID, TenantID: acq.Run.TenantID, TraceID: acq.Run.TraceID,
		ParentSpanID: parentSpanID, Name: "gen_ai.plan", Kind: domain.SpanKindLLM,
		StepName: "plan_step", GenAISystem: "demo_sim",
		ModelID: acq.Run.ModelID, PromptVersion: acq.Run.PromptVersion, PricingVersion: acq.Run.PricingVersion,
	})
	_, err := llmSpan.Finish(ctx, 320, 110, costMicros, nil, map[string]any{"cost_status": costStatus})
	return err
}

func runSynthesizeStep(
	ctx context.Context,
	rec *telemetry.Recorder,
	gw *llm.GatewayClient,
	parentSpanID, workerID string,
	acq *store.LeaseAcquisition,
) error {
	if acq.Run.TaskType == "ticket_agent" && gw != nil {
		_, err := gw.ChatCompletions(ctx, llm.ChatRequest{
			RunID: acq.Run.ID, TenantID: acq.Run.TenantID, TraceID: acq.Run.TraceID,
			WorkerID: workerID, FencingToken: acq.FencingToken, StepName: "synthesize_step",
			ParentSpanID: parentSpanID, ModelID: acq.Run.ModelID,
			PromptVersion: acq.Run.PromptVersion, PricingVersion: acq.Run.PricingVersion,
			Messages: []llm.ChatMessage{{Role: "user", Content: "summarize result"}},
		})
		return err
	}
	costMicros, known := llm.ComputeCostMicros(llm.DefaultPricingTable(), acq.Run.ModelID, acq.Run.PricingVersion, 180, 90)
	costStatus := "unknown_pricing"
	if known {
		costStatus = "priced"
	}
	synthSpan := rec.Start(telemetry.SpanInput{
		RunID: acq.Run.ID, TenantID: acq.Run.TenantID, TraceID: acq.Run.TraceID,
		ParentSpanID: parentSpanID, Name: "gen_ai.synthesize", Kind: domain.SpanKindLLM,
		StepName: "synthesize_step", GenAISystem: "demo_sim",
		ModelID: acq.Run.ModelID, PromptVersion: acq.Run.PromptVersion, PricingVersion: acq.Run.PricingVersion,
	})
	_, err := synthSpan.Finish(ctx, 180, 90, costMicros, nil, map[string]any{"cost_status": costStatus})
	return err
}

func runWorker(ctx context.Context, db *sql.DB, args []string) {
	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	prefix := fs.String("prefix", "worker", "worker ID prefix")
	concurrency := fs.Int("concurrency", 2, "concurrent worker goroutines")
	leaseTTL := fs.Duration("lease-ttl", 15*time.Second, "run lease TTL")
	once := fs.Bool("once", false, "process at most one run and exit")
	taskTypesRaw := fs.String("task-types", "demo_echo", "comma-separated task_type values handled by this worker")
	gatewayURL := fs.String("gateway-url", os.Getenv("LLM_GATEWAY_URL"), "optional OpenAI-compatible gateway URL for ticket_agent")
	_ = fs.Parse(args)

	taskTypes, err := parseAndValidateTaskTypes(*taskTypesRaw)
	if err != nil {
		log.Fatal(err)
	}
	pool := newRuntimePool(postgres.New(db), *prefix, *concurrency, *leaseTTL, taskTypes, *gatewayURL)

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

func runServe(ctx context.Context, db *sql.DB, args []string) {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:8080", "HTTP listen address (defaults to loopback)")
	authModeRaw := fs.String("auth-mode", "dev_headers", "authentication mode: dev_headers | hmac_bearer")
	hmacSecret := fs.String("hmac-secret", os.Getenv("AUTH_HMAC_SECRET"), "HMAC-SHA256 secret for hmac_bearer mode")
	allowInsecure := fs.Bool("allow-insecure-dev-headers", false, "allow dev_headers on non-loopback address")
	withDemoWorker := fs.Bool("with-demo-worker", true, "run embedded demo_echo worker pool")
	taskTypesRaw := fs.String("task-types", "demo_echo", "comma-separated task_type values for embedded worker")
	gatewayURL := fs.String("gateway-url", os.Getenv("LLM_GATEWAY_URL"), "optional OpenAI-compatible gateway URL")
	_ = fs.Parse(args)

	authMode := auth.AuthMode(*authModeRaw)
	if authMode == auth.AuthModeDevHeaders && !isLoopbackAddr(*addr) && !*allowInsecure {
		log.Fatalf("refusing dev_headers auth on non-loopback address %q without --allow-insecure-dev-headers (use --auth-mode hmac_bearer)", *addr)
	}
	if authMode == auth.AuthModeHMACBearer && *hmacSecret == "" {
		log.Fatal("hmac_bearer mode requires --hmac-secret or AUTH_HMAC_SECRET")
	}

	taskTypes, err := parseAndValidateTaskTypes(*taskTypesRaw)
	if err != nil {
		log.Fatal(err)
	}

	st := postgres.New(db)
	srv := api.NewServerWithAuth(st, auth.Config{
		Mode:       authMode,
		HMACSecret: []byte(*hmacSecret),
	})
	httpSrv := &http.Server{
		Addr:              *addr,
		Handler:           srv,
		ReadHeaderTimeout: 5 * time.Second,
	}

	if *withDemoWorker {
		pool := newRuntimePool(st, "srv-worker", 2, 15*time.Second, taskTypes, *gatewayURL)
		go func() {
			if err := pool.Run(ctx); err != nil {
				log.Printf("embedded worker exited: %v", err)
			}
		}()
	}

	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutCtx)
	}()

	log.Printf("control plane listening on %s (auth_mode=%s)", *addr, authMode)
	if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("http server error: %v", err)
	}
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
	spans, err := st.ListSpans(ctx, *runID)
	if err != nil {
		log.Fatalf("list spans: %v", err)
	}

	out, _ := json.MarshalIndent(map[string]any{
		"run":         run,
		"events":      events,
		"checkpoints": ckpts,
		"spans":       spans,
	}, "", "  ")
	fmt.Println(string(out))
}

func parseAndValidateTaskTypes(raw string) ([]string, error) {
	var taskTypes []string
	for _, part := range strings.Split(raw, ",") {
		trimmed := strings.TrimSpace(part)
		if trimmed == "" {
			continue
		}
		if !supportedTaskTypes[trimmed] {
			return nil, fmt.Errorf("unknown task_type %q: no registered handler", trimmed)
		}
		taskTypes = append(taskTypes, trimmed)
	}
	if len(taskTypes) == 0 {
		return nil, fmt.Errorf("--task-types must specify at least one registered task_type")
	}
	return taskTypes, nil
}

func isLoopbackAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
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
