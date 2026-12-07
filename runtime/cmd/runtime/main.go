// Command runtime provides the CLI and Phase 2/3 HTTP control plane entrypoint:
// versioned migrations, run enqueueing, validated worker pool execution, inspection, and serve.
package main

import (
	"bytes"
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
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/api"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/auth"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/llm"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/migrate"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/rag"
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
	taskType := fs.String("task-type", "demo_echo", "task type for worker routing (demo_echo | ticket_agent)")
	modelID := fs.String("model", "gpt-4.1-mini", "model ID")
	promptVer := fs.String("prompt-version", "v1", "prompt version")
	pricingVer := fs.String("pricing-version", "2026-12", "pricing version")
	idem := fs.String("idempotency-key", "", "optional run idempotency key")
	input := fs.String("input", `{"task":"demo"}`, "JSON input payload")
	_ = fs.Parse(args)

	if !domain.IsSupportedTaskType(*taskType) {
		log.Fatalf("unsupported --task-type %q (expected demo_echo or ticket_agent)", *taskType)
	}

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

type runtimeOptions struct {
	Prefix       string
	Concurrency  int
	LeaseTTL     time.Duration
	TaskTypes    []string
	GatewayURL   string
	PricingFile  string
	ToolEndpoint string
	ToolProtocol string
	OTLPEndpoint string
	RAGService   *rag.Service
}

func buildRuntimeRAG(db *sql.DB) *rag.Service {
	if db == nil {
		return nil
	}
	sqlSt := rag.NewSQLStore(db)
	var opts []rag.ServiceOption
	if qURL := strings.TrimSpace(os.Getenv("QDRANT_URL")); qURL != "" {
		col := strings.TrimSpace(os.Getenv("QDRANT_COLLECTION"))
		if col == "" {
			col = "ai_infra_kb"
		}
		opts = append(opts, rag.WithQdrant(&rag.QdrantClient{
			BaseURL:    qURL,
			Collection: col,
			APIKey:     strings.TrimSpace(os.Getenv("QDRANT_API_KEY")),
		}))
	}
	if fgaURL := strings.TrimSpace(os.Getenv("OPENFGA_URL")); fgaURL != "" {
		if storeID := strings.TrimSpace(os.Getenv("OPENFGA_STORE_ID")); storeID != "" {
			opts = append(opts, rag.WithAuthorizer(&rag.OpenFGAAuthorizer{
				BaseURL:  fgaURL,
				StoreID:  storeID,
				Fallback: sqlSt,
			}))
		}
	}
	return rag.NewService(sqlSt, opts...)
}

func newRuntimePool(
	st store.RunStore,
	prefix string,
	concurrency int,
	leaseTTL time.Duration,
	taskTypes []string,
	gatewayURL string,
) *worker.Pool {
	pool, _ := newRuntimePoolWithOptions(st, runtimeOptions{
		Prefix:       prefix,
		Concurrency:  concurrency,
		LeaseTTL:     leaseTTL,
		TaskTypes:    taskTypes,
		GatewayURL:   gatewayURL,
		PricingFile:  os.Getenv("LLM_PRICING_FILE"),
		ToolEndpoint: os.Getenv("TOOL_ENDPOINT"),
		ToolProtocol: os.Getenv("TOOL_PROTOCOL"),
		OTLPEndpoint: os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"),
	})
	return pool
}

func newRuntimePoolWithOptions(st store.RunStore, opts runtimeOptions) (*worker.Pool, telemetry.SpanExporter) {
	exec := recovery.NewExecutor(st, recovery.Config{LeaseTTL: opts.LeaseTTL})
	rec := telemetry.NewRecorder(st, nil)
	var otlpExp telemetry.SpanExporter
	if ep := strings.TrimSpace(opts.OTLPEndpoint); ep != "" {
		exp := telemetry.NewOTLPExporter(telemetry.OTLPConfig{
			Endpoint:    ep,
			ServiceName: "ai-infra-runtime",
			Headers:     telemetry.ParseOTLPHeaders(os.Getenv("OTEL_EXPORTER_OTLP_HEADERS")),
		})
		rec.SetExporter(exp)
		otlpExp = exp
	}

	var driver recovery.ToolDriver = &cliEchoDriver{}
	if ep := strings.TrimSpace(opts.ToolEndpoint); ep != "" {
		proto := recovery.ToolProtocol(strings.TrimSpace(opts.ToolProtocol))
		if proto == "" {
			proto = recovery.ToolProtocolREST
		}
		driver = recovery.NewHTTPMCPToolDriver(recovery.HTTPMCPConfig{
			Endpoint: ep,
			Protocol: proto,
			APIKey:   os.Getenv("TOOL_API_KEY"),
		})
	}

	pricingTable, pErr := llm.LoadPricingTable(opts.PricingFile)
	if pErr != nil {
		log.Printf("warning: failed to load custom pricing table (%v); falling back to defaults", pErr)
		pricingTable = llm.DefaultPricingTable()
	}

	var gw *llm.GatewayClient
	if opts.GatewayURL != "" {
		gw = &llm.GatewayClient{
			BaseURL:      strings.TrimRight(opts.GatewayURL, "/"),
			APIKey:       os.Getenv("LLM_GATEWAY_API_KEY"),
			PricingTable: pricingTable,
			Policy:       retry.DefaultPolicy(),
			Store:        st,
			Recorder:     rec,
			LeaseTTL:     opts.LeaseTTL,
		}
	}

	pool := worker.NewPool(st, func(execCtx context.Context, workerID string, acq *store.LeaseAcquisition, s store.RunStore) error {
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

		existingEvents := acq.Events
		if len(existingEvents) == 0 {
			existingEvents, _ = s.ListEvents(execCtx, acq.Run.ID)
		}

		sourceStep := acq.Run.ForkSourceStepName
		if sourceStep == "" && acq.Run.ForkedFromCheckpointID != "" && acq.Run.ParentRunID != "" {
			if ck, ckErr := s.GetCheckpoint(execCtx, acq.Run.ParentRunID, acq.Run.ForkedFromCheckpointID); ckErr == nil {
				sourceStep = ck.StepName
			}
		}

		shouldRunPlan := acq.Run.ForkedFromCheckpointID == "" || sourceStep == "" || sourceStep == "plan_step"
		shouldRunTool := shouldRunPlan || sourceStep == "tool_step"

		planDone, planHasContent, planRespContent, planEv := findCompletedLLMStep(existingEvents, "plan_step")
		if planDone {
			if !planHasContent {
				err := fmt.Errorf("%w: legacy plan_step event missing persisted content", domain.ErrNeedsReconciliation)
				_, _ = rootSpan.Finish(execCtx, 0, 0, 0, err, nil)
				return err
			}
			if err := ensureLLMSpanForStep(execCtx, s, rec, rootSpan.SpanID(), acq.Run, "plan_step", planEv); err != nil {
				_, _ = rootSpan.Finish(execCtx, 0, 0, 0, err, nil)
				return err
			}
		} else if shouldRunPlan {
			// Save pre-step checkpoint strictly BEFORE plan_step events.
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

			resp, err := runPlanStep(execCtx, s, rec, gw, opts.RAGService, rootSpan.SpanID(), workerID, acq)
			if err != nil {
				_, _ = rootSpan.Finish(execCtx, 0, 0, 0, err, nil)
				return err
			}
			planRespContent = resp.Content
		} else {
			var err error
			planRespContent, err = resolveAncestorPlanContent(execCtx, s, acq.Run)
			if err != nil {
				_, _ = rootSpan.Finish(execCtx, 0, 0, 0, err, nil)
				return err
			}
		}

		// Approval gate for high-risk ticket_agent operations (before executing side-effect tool_step).
		approvalDecision := extractApprovalDecision(existingEvents)
		if acq.Run.TaskType == "ticket_agent" && shouldRequireApproval(acq.Run.InputPayload) && approvalDecision == "" {
			waiting := domain.RunStatusWaitingApproval
			if _, err := s.CommitTransaction(execCtx, store.CommitRequest{
				RunID:        acq.Run.ID,
				WorkerID:     workerID,
				FencingToken: acq.FencingToken,
				NextStatus:   &waiting,
				Checkpoint: &store.NewCheckpoint{
					StepName:      "tool_step",
					StateSnapshot: acq.Run.InputPayload,
				},
				Events: []store.NewEvent{
					{
						EventType: domain.EventApprovalRequested,
						StepName:  "approval_gate",
						Payload: domain.RedactPayload(map[string]any{
							"approver_role": "admin",
							"reason":        "ticket_agent policy requires admin approval",
						}),
					},
				},
			}); err != nil {
				_, _ = rootSpan.Finish(execCtx, 0, 0, 0, err, nil)
				return err
			}
			_, _ = rootSpan.Finish(execCtx, 0, 0, 0, nil, map[string]any{"waiting_approval": true})
			return nil
		}

		receipt := findCompletedToolReceipt(existingEvents, "tool_step")
		if receipt != nil {
			if err := ensureToolSpanForStep(execCtx, s, rec, rootSpan.SpanID(), acq.Run, "tool_step", existingEvents); err != nil {
				_, _ = rootSpan.Finish(execCtx, 0, 0, 0, err, nil)
				return err
			}
		}
		toolIdemKey, keyErr := store.ResolveEffectiveToolKey(execCtx, s, acq.Run, "tool_step")
		if keyErr != nil {
			_, _ = rootSpan.Finish(execCtx, 0, 0, 0, keyErr, nil)
			return keyErr
		}
		if shouldRunTool && receipt == nil {
			// Save pre-step checkpoint in its own transaction strictly BEFORE step_started.
			if _, err := s.CommitTransaction(execCtx, store.CommitRequest{
				RunID:        acq.Run.ID,
				WorkerID:     workerID,
				FencingToken: acq.FencingToken,
				Checkpoint: &store.NewCheckpoint{
					StepName:      "tool_step",
					StateSnapshot: acq.Run.InputPayload,
				},
			}); err != nil {
				_, _ = rootSpan.Finish(execCtx, 0, 0, 0, err, nil)
				return err
			}
			if _, err := s.CommitTransaction(execCtx, store.CommitRequest{
				RunID:        acq.Run.ID,
				WorkerID:     workerID,
				FencingToken: acq.FencingToken,
				Events: []store.NewEvent{
					{EventType: domain.EventStepStarted, StepName: "tool_step", Payload: domain.RedactPayload(map[string]any{"step": "tool_step", "attempt": 1})},
				},
			}); err != nil {
				_, _ = rootSpan.Finish(execCtx, 0, 0, 0, err, nil)
				return err
			}

			toolStart := time.Now().UTC()
			execRes, err := exec.ExecuteOrRecoverDetailed(execCtx, recovery.ToolRequest{
				RunID:          acq.Run.ID,
				WorkerID:       workerID,
				FencingToken:   acq.FencingToken,
				StepName:       "tool_step",
				ToolName:       "echo_tool",
				Capability:     domain.ToolCapabilityIdempotent,
				IdempotencyKey: toolIdemKey,
				Args:           map[string]any{"worker": workerID, "fork_mode": string(acq.Run.ForkSideEffectMode)},
			}, driver)
			if !execRes.ReusedReceipt && execRes.DidExecuteDriver {
				toolAttrs := map[string]any{"cost_status": "priced"}
				toolSpanID := ""
				if err == nil {
					wk := fmt.Sprintf("tool:%s:%s:%s", acq.Run.ID, "tool_step", toolIdemKey)
					toolSpanID = telemetry.DeterministicSpanID(wk)
					toolAttrs["work_key"] = wk
				}
				toolSpan := rec.Start(telemetry.SpanInput{
					RunID: acq.Run.ID, TenantID: acq.Run.TenantID, TraceID: acq.Run.TraceID,
					SpanID: toolSpanID, ParentSpanID: rootSpan.SpanID(), Name: "tool.echo", Kind: domain.SpanKindTool,
					StepName: "tool_step", ModelID: acq.Run.ModelID, PromptVersion: acq.Run.PromptVersion, PricingVersion: acq.Run.PricingVersion,
					StartedAt: toolStart,
				})
				if _, spanErr := toolSpan.Finish(execCtx, 0, 0, 50, err, toolAttrs); spanErr != nil {
					_, _ = rootSpan.Finish(execCtx, 0, 0, 0, spanErr, nil)
					return spanErr
				}
			} else if err != nil && !execRes.ReusedReceipt {
				toolSpan := rec.Start(telemetry.SpanInput{
					RunID: acq.Run.ID, TenantID: acq.Run.TenantID, TraceID: acq.Run.TraceID,
					ParentSpanID: rootSpan.SpanID(), Name: "tool.echo", Kind: domain.SpanKindTool,
					StepName: "tool_step", ModelID: acq.Run.ModelID, PromptVersion: acq.Run.PromptVersion, PricingVersion: acq.Run.PricingVersion,
					StartedAt: toolStart,
				})
				if _, spanErr := toolSpan.Finish(execCtx, 0, 0, 0, err, map[string]any{"cost_status": "not_executed"}); spanErr != nil {
					_, _ = rootSpan.Finish(execCtx, 0, 0, 0, spanErr, nil)
					return spanErr
				}
			}
			if err != nil {
				_, _ = rootSpan.Finish(execCtx, 0, 0, 0, err, nil)
				return err
			}
			receipt = execRes.Receipt
		}

		synthDone, synthHasContent, synthContent, synthEv := findCompletedLLMStep(existingEvents, "synthesize_step")
		if synthDone {
			if !synthHasContent {
				err := fmt.Errorf("%w: legacy synthesize_step event missing persisted content", domain.ErrNeedsReconciliation)
				_, _ = rootSpan.Finish(execCtx, 0, 0, 0, err, nil)
				return err
			}
			if err := ensureLLMSpanForStep(execCtx, s, rec, rootSpan.SpanID(), acq.Run, "synthesize_step", synthEv); err != nil {
				_, _ = rootSpan.Finish(execCtx, 0, 0, 0, err, nil)
				return err
			}
		} else {
			alreadyBilledSynthSpan := false
			if acq.Run.TaskType != "ticket_agent" {
				existingSpans, spErr := s.ListSpans(execCtx, acq.Run.ID)
				if spErr != nil {
					_, _ = rootSpan.Finish(execCtx, 0, 0, 0, spErr, nil)
					return spErr
				}
				for _, sp := range existingSpans {
					if sp.SpanKind == domain.SpanKindLLM && sp.StepName == "synthesize_step" && sp.Status == domain.SpanStatusOK {
						alreadyBilledSynthSpan = true
						break
					}
				}
			}
			if alreadyBilledSynthSpan {
				synthContent = "completed"
			} else {
				synthResp, err := runSynthesizeStep(execCtx, s, rec, gw, rootSpan.SpanID(), workerID, acq, planRespContent, receipt)
				if err != nil {
					_, _ = rootSpan.Finish(execCtx, 0, 0, 0, err, nil)
					return err
				}
				synthContent = synthResp.Content
			}
		}

		done := domain.RunStatusCompleted
		finalOut := buildFinalRunOutput(acq.Run, receipt, planRespContent, synthContent, approvalDecision)
		_, commitErr := s.CommitTransaction(execCtx, store.CommitRequest{
			RunID:         acq.Run.ID,
			WorkerID:      workerID,
			FencingToken:  acq.FencingToken,
			NextStatus:    &done,
			OutputPayload: finalOut,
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
		WorkerPrefix:  opts.Prefix,
		Concurrency:   opts.Concurrency,
		LeaseTTL:      opts.LeaseTTL,
		RenewInterval: opts.LeaseTTL / 3,
		PollInterval:  200 * time.Millisecond,
		TaskTypes:     opts.TaskTypes,
	})
	return pool, otlpExp
}

func runPlanStep(
	ctx context.Context,
	s store.RunStore,
	rec *telemetry.Recorder,
	gw *llm.GatewayClient,
	ragSvc *rag.Service,
	parentSpanID, workerID string,
	acq *store.LeaseAcquisition,
) (llm.ChatResponse, error) {
	if acq.Run.TaskType == "ticket_agent" && gw != nil {
		userContent := string(acq.Run.InputPayload)
		if ragSvc != nil {
			if obj := decodeObjectUseNumber(acq.Run.InputPayload); obj != nil {
				if q, ok := obj["kb_query"].(string); ok && strings.TrimSpace(q) != "" {
					kbVer, _ := obj["kb_version"].(string)
					subj, _ := obj["subject"].(string)
					role, _ := obj["role"].(string)
					if role == "" {
						role = string(domain.RoleOperator)
					}
					if hits, rErr := ragSvc.Search(ctx, rag.SearchRequest{
						TenantID:      acq.Run.TenantID,
						Subject:       subj,
						Role:          role,
						KBVersion:     kbVer,
						ModelID:       acq.Run.ModelID,
						PromptVersion: acq.Run.PromptVersion,
						Query:         q,
						TopK:          3,
					}); rErr == nil && len(hits.Hits) > 0 {
						var snippets []string
						for _, h := range hits.Hits {
							snippets = append(snippets, h.Document.Title+": "+h.Document.Content)
						}
						userContent = fmt.Sprintf("%s\nauthorized_kb_context=%s", userContent, strings.Join(snippets, " | "))
					}
				}
			}
		}
		return gw.ChatCompletions(ctx, llm.ChatRequest{
			RunID: acq.Run.ID, TenantID: acq.Run.TenantID, TraceID: acq.Run.TraceID,
			WorkerID: workerID, FencingToken: acq.FencingToken, StepName: "plan_step",
			ParentSpanID: parentSpanID, ModelID: acq.Run.ModelID,
			PromptVersion: acq.Run.PromptVersion, PricingVersion: acq.Run.PricingVersion,
			Messages: []llm.ChatMessage{
				{Role: "system", Content: fmt.Sprintf("plan ticket triage prompt_version=%s", acq.Run.PromptVersion)},
				{Role: "user", Content: userContent},
			},
		})
	}

	costMicros, known := llm.ComputeCostMicros(llm.DefaultPricingTable(), acq.Run.ModelID, acq.Run.PricingVersion, 320, 110)
	costStatus := "unknown_pricing"
	if known {
		costStatus = "priced"
	}
	workKey := fmt.Sprintf("demo:%s:plan_step:ft%d", acq.Run.ID, acq.FencingToken)
	spanID := telemetry.DeterministicSpanID(workKey)
	if _, err := s.CommitTransaction(ctx, store.CommitRequest{
		RunID: acq.Run.ID, WorkerID: workerID, FencingToken: acq.FencingToken,
		Events: []store.NewEvent{
			{EventType: domain.EventStepStarted, StepName: "plan_step", Payload: domain.RedactPayload(map[string]any{"step": "plan_step", "attempt": 1})},
			{EventType: domain.EventLLMCallStarted, StepName: "plan_step", Payload: domain.RedactPayload(map[string]any{"model_id": acq.Run.ModelID, "prompt_version": acq.Run.PromptVersion, "attempt": 1, "work_key": workKey, "span_id": spanID})},
			{EventType: domain.EventLLMCallCompleted, StepName: "plan_step", Payload: domain.RedactPayload(map[string]any{"model_id": acq.Run.ModelID, "prompt_version": acq.Run.PromptVersion, "input_tokens": 320, "output_tokens": 110, "cost_micros": costMicros, "cost_status": costStatus, "latency_ms": 25, "content": `{"plan":"completed"}`, "work_key": workKey, "span_id": spanID})},
		},
	}); err != nil {
		return llm.ChatResponse{}, err
	}
	llmSpan := rec.Start(telemetry.SpanInput{
		RunID: acq.Run.ID, TenantID: acq.Run.TenantID, TraceID: acq.Run.TraceID,
		SpanID: spanID, ParentSpanID: parentSpanID, Name: "gen_ai.plan", Kind: domain.SpanKindLLM,
		StepName: "plan_step", GenAISystem: "demo_sim",
		ModelID: acq.Run.ModelID, PromptVersion: acq.Run.PromptVersion, PricingVersion: acq.Run.PricingVersion,
	})
	_, err := llmSpan.Finish(ctx, 320, 110, costMicros, nil, map[string]any{
		"cost_status":    costStatus,
		"execution_mode": "simulated",
		"work_key":       workKey,
	})
	return llm.ChatResponse{Content: `{"plan":"completed"}`}, err
}

func runSynthesizeStep(
	ctx context.Context,
	s store.RunStore,
	rec *telemetry.Recorder,
	gw *llm.GatewayClient,
	parentSpanID, workerID string,
	acq *store.LeaseAcquisition,
	planContent string,
	receipt map[string]any,
) (llm.ChatResponse, error) {
	if acq.Run.TaskType == "ticket_agent" && gw != nil {
		receiptJSON, _ := json.Marshal(receipt)
		return gw.ChatCompletions(ctx, llm.ChatRequest{
			RunID: acq.Run.ID, TenantID: acq.Run.TenantID, TraceID: acq.Run.TraceID,
			WorkerID: workerID, FencingToken: acq.FencingToken, StepName: "synthesize_step",
			ParentSpanID: parentSpanID, ModelID: acq.Run.ModelID,
			PromptVersion: acq.Run.PromptVersion, PricingVersion: acq.Run.PricingVersion,
			Messages: []llm.ChatMessage{
				{Role: "system", Content: fmt.Sprintf("synthesize final ticket receipt JSON prompt_version=%s", acq.Run.PromptVersion)},
				{Role: "user", Content: fmt.Sprintf("input=%s\nplan=%s\ntool_receipt=%s", string(acq.Run.InputPayload), planContent, string(receiptJSON))},
			},
		})
	}
	costMicros, known := llm.ComputeCostMicros(llm.DefaultPricingTable(), acq.Run.ModelID, acq.Run.PricingVersion, 180, 90)
	costStatus := "unknown_pricing"
	if known {
		costStatus = "priced"
	}
	workKey := fmt.Sprintf("demo:%s:synthesize_step:ft%d", acq.Run.ID, acq.FencingToken)
	spanID := telemetry.DeterministicSpanID(workKey)
	if _, err := s.CommitTransaction(ctx, store.CommitRequest{
		RunID: acq.Run.ID, WorkerID: workerID, FencingToken: acq.FencingToken,
		Events: []store.NewEvent{
			{EventType: domain.EventStepStarted, StepName: "synthesize_step", Payload: domain.RedactPayload(map[string]any{"step": "synthesize_step", "attempt": 1})},
			{EventType: domain.EventLLMCallStarted, StepName: "synthesize_step", Payload: domain.RedactPayload(map[string]any{"model_id": acq.Run.ModelID, "prompt_version": acq.Run.PromptVersion, "attempt": 1, "work_key": workKey, "span_id": spanID})},
			{EventType: domain.EventLLMCallCompleted, StepName: "synthesize_step", Payload: domain.RedactPayload(map[string]any{"model_id": acq.Run.ModelID, "prompt_version": acq.Run.PromptVersion, "input_tokens": 180, "output_tokens": 90, "cost_micros": costMicros, "cost_status": costStatus, "latency_ms": 20, "content": "completed", "work_key": workKey, "span_id": spanID})},
		},
	}); err != nil {
		return llm.ChatResponse{}, err
	}
	synthSpan := rec.Start(telemetry.SpanInput{
		RunID: acq.Run.ID, TenantID: acq.Run.TenantID, TraceID: acq.Run.TraceID,
		SpanID: spanID, ParentSpanID: parentSpanID, Name: "gen_ai.synthesize", Kind: domain.SpanKindLLM,
		StepName: "synthesize_step", GenAISystem: "demo_sim",
		ModelID: acq.Run.ModelID, PromptVersion: acq.Run.PromptVersion, PricingVersion: acq.Run.PricingVersion,
	})
	_, err := synthSpan.Finish(ctx, 180, 90, costMicros, nil, map[string]any{
		"cost_status":    costStatus,
		"execution_mode": "simulated",
		"work_key":       workKey,
	})
	return llm.ChatResponse{Content: "completed"}, err
}

func runWorker(ctx context.Context, db *sql.DB, args []string) {
	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	prefix := fs.String("prefix", "worker", "worker ID prefix")
	concurrency := fs.Int("concurrency", 2, "concurrent worker goroutines")
	leaseTTL := fs.Duration("lease-ttl", 15*time.Second, "run lease TTL")
	once := fs.Bool("once", false, "process at most one run and exit")
	taskTypesRaw := fs.String("task-types", "demo_echo", "comma-separated task_type values handled by this worker")
	gatewayURL := fs.String("gateway-url", os.Getenv("LLM_GATEWAY_URL"), "optional OpenAI-compatible gateway URL for ticket_agent")
	pricingFile := fs.String("pricing-file", os.Getenv("LLM_PRICING_FILE"), "optional JSON pricing override file")
	toolEndpoint := fs.String("tool-endpoint", os.Getenv("TOOL_ENDPOINT"), "optional HTTP/MCP tool executor endpoint")
	toolProtocol := fs.String("tool-protocol", os.Getenv("TOOL_PROTOCOL"), "tool transport protocol: rest | mcp_jsonrpc")
	otlpEndpoint := fs.String("otlp-endpoint", os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"), "optional OTLP/HTTP collector endpoint")
	_ = fs.Parse(args)

	taskTypes, err := parseAndValidateTaskTypes(*taskTypesRaw)
	if err != nil {
		log.Fatal(err)
	}
	pool, otlpExp := newRuntimePoolWithOptions(postgres.New(db), runtimeOptions{
		Prefix:       *prefix,
		Concurrency:  *concurrency,
		LeaseTTL:     *leaseTTL,
		TaskTypes:    taskTypes,
		GatewayURL:   *gatewayURL,
		PricingFile:  *pricingFile,
		ToolEndpoint: *toolEndpoint,
		ToolProtocol: *toolProtocol,
		OTLPEndpoint: *otlpEndpoint,
		RAGService:   buildRuntimeRAG(db),
	})
	if otlpExp != nil {
		defer func() {
			sCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = otlpExp.Shutdown(sCtx)
		}()
	}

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
	pricingFile := fs.String("pricing-file", os.Getenv("LLM_PRICING_FILE"), "optional JSON pricing override file")
	toolEndpoint := fs.String("tool-endpoint", os.Getenv("TOOL_ENDPOINT"), "optional HTTP/MCP tool executor endpoint")
	toolProtocol := fs.String("tool-protocol", os.Getenv("TOOL_PROTOCOL"), "tool transport protocol: rest | mcp_jsonrpc")
	otlpEndpoint := fs.String("otlp-endpoint", os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"), "optional OTLP/HTTP collector endpoint")
	_ = fs.Parse(args)

	authMode, err := auth.ParseAuthMode(*authModeRaw)
	if err != nil {
		log.Fatal(err)
	}
	authCfg := auth.Config{
		Mode:       authMode,
		HMACSecret: []byte(*hmacSecret),
	}
	if err := auth.ValidateConfig(authCfg); err != nil {
		log.Fatal(err)
	}
	if authMode == auth.AuthModeDevHeaders && !isLoopbackAddr(*addr) && !*allowInsecure {
		log.Fatalf("refusing dev_headers auth on non-loopback address %q without --allow-insecure-dev-headers (use --auth-mode hmac_bearer)", *addr)
	}

	taskTypes, err := parseAndValidateTaskTypes(*taskTypesRaw)
	if err != nil {
		log.Fatal(err)
	}

	st := postgres.New(db)
	ragSvc := buildRuntimeRAG(db)
	srv := api.NewServerWithAuth(st, authCfg)
	srv.SetRAGService(ragSvc)
	httpSrv := &http.Server{
		Addr:              *addr,
		Handler:           srv,
		ReadHeaderTimeout: 5 * time.Second,
	}

	var workerWG sync.WaitGroup
	var otlpExp telemetry.SpanExporter
	if *withDemoWorker {
		pool, exp := newRuntimePoolWithOptions(st, runtimeOptions{
			Prefix:       "srv-worker",
			Concurrency:  2,
			LeaseTTL:     15 * time.Second,
			TaskTypes:    taskTypes,
			GatewayURL:   *gatewayURL,
			PricingFile:  *pricingFile,
			ToolEndpoint: *toolEndpoint,
			ToolProtocol: *toolProtocol,
			OTLPEndpoint: *otlpEndpoint,
			RAGService:   ragSvc,
		})
		otlpExp = exp
		workerWG.Add(1)
		go func() {
			defer workerWG.Done()
			if err := pool.Run(ctx); err != nil {
				log.Printf("embedded worker exited: %v", err)
			}
		}()
	}

	shutDone := make(chan struct{})
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutCtx)
		close(shutDone)
	}()

	log.Printf("control plane listening on %s (auth_mode=%s)", *addr, authMode)
	if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("http server error: %v", err)
	}
	<-shutDone
	workerWG.Wait()
	if otlpExp != nil {
		sCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = otlpExp.Shutdown(sCtx)
		cancel()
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

func findCompletedLLMStep(events []domain.Event, stepName string) (found bool, hasContentField bool, content string, ev domain.Event) {
	for i := len(events) - 1; i >= 0; i-- {
		if events[i].EventType == domain.EventLLMCallCompleted && events[i].StepName == stepName {
			if obj := decodeObjectUseNumber(events[i].Payload); obj != nil {
				if c, ok := obj["content"].(string); ok {
					return true, true, c, events[i]
				}
			}
			return true, false, "", events[i]
		}
	}
	return false, false, "", domain.Event{}
}

func resolveAncestorPlanContent(ctx context.Context, st store.RunStore, run domain.Run) (string, error) {
	cur := run
	visited := map[string]bool{cur.ID: true}
	for cur.ParentRunID != "" && !visited[cur.ParentRunID] {
		visited[cur.ParentRunID] = true
		parent, err := st.GetRun(ctx, cur.ParentRunID)
		if err != nil {
			return "", err
		}
		evs, err := st.ListEvents(ctx, parent.ID)
		if err != nil {
			return "", err
		}
		if found, hasContent, content, _ := findCompletedLLMStep(evs, "plan_step"); found {
			if !hasContent {
				return "", fmt.Errorf("%w: legacy ancestor plan_step event missing persisted content on %s", domain.ErrNeedsReconciliation, parent.ID)
			}
			return content, nil
		}
		cur = parent
	}
	return "", nil
}

func jsonNumberInt64(v any) int64 {
	switch x := v.(type) {
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return i
		}
	case int64:
		return x
	case float64:
		return int64(x)
	}
	return 0
}

func ensureLLMSpanForStep(
	ctx context.Context,
	st store.RunStore,
	rec *telemetry.Recorder,
	parentSpanID string,
	run domain.Run,
	stepName string,
	ev domain.Event,
) error {
	obj := decodeObjectUseNumber(ev.Payload)
	workKey, _ := obj["work_key"].(string)
	targetSpanID, _ := obj["span_id"].(string)
	if targetSpanID == "" && workKey != "" {
		targetSpanID = telemetry.DeterministicSpanID(workKey)
	}

	spans, err := st.ListSpans(ctx, run.ID)
	if err != nil {
		return err
	}
	for _, sp := range spans {
		if sp.SpanKind != domain.SpanKindLLM || sp.StepName != stepName || sp.Status != domain.SpanStatusOK {
			continue
		}
		if targetSpanID != "" || workKey != "" {
			spAttrs := decodeObjectUseNumber(sp.Attributes)
			spWK, _ := spAttrs["work_key"].(string)
			if (targetSpanID != "" && sp.SpanID == targetSpanID) || (workKey != "" && spWK == workKey) {
				return nil
			}
			continue
		}
		return nil
	}
	if targetSpanID == "" {
		workKey = fmt.Sprintf("legacy:%s:%s:ev:%d", run.ID, stepName, ev.Seq)
		targetSpanID = telemetry.DeterministicSpanID(workKey)
	}
	inTok := jsonNumberInt64(obj["input_tokens"])
	outTok := jsonNumberInt64(obj["output_tokens"])
	costMicros := jsonNumberInt64(obj["cost_micros"])
	costStatus, _ := obj["cost_status"].(string)
	if costStatus == "" {
		if inTok == 0 && outTok == 0 {
			costStatus = "unknown_usage"
			costMicros = 0
		} else {
			computed, known := llm.ComputeCostMicros(llm.DefaultPricingTable(), run.ModelID, run.PricingVersion, inTok, outTok)
			costMicros = computed
			if inTok == 0 || outTok == 0 {
				costStatus = "unknown_usage"
			} else if known {
				costStatus = "priced"
			} else {
				costStatus = "unknown_pricing"
			}
		}
	}
	latencyMs := jsonNumberInt64(obj["latency_ms"])
	attrs := map[string]any{
		"cost_status":    costStatus,
		"execution_mode": "span_backfill",
	}
	if workKey != "" {
		attrs["work_key"] = workKey
	}
	span := rec.Start(telemetry.SpanInput{
		RunID: run.ID, TenantID: run.TenantID, TraceID: run.TraceID,
		SpanID: targetSpanID, ParentSpanID: parentSpanID, Name: "gen_ai.chat", Kind: domain.SpanKindLLM,
		StepName: stepName, GenAISystem: "recovered_from_event",
		ModelID: run.ModelID, PromptVersion: run.PromptVersion, PricingVersion: run.PricingVersion,
		StartedAt:        ev.CreatedAt,
		DurationOverride: &latencyMs,
	})
	_, finishErr := span.Finish(ctx, inTok, outTok, costMicros, nil, attrs)
	return finishErr
}

func ensureToolSpanForStep(
	ctx context.Context,
	st store.RunStore,
	rec *telemetry.Recorder,
	parentSpanID string,
	run domain.Run,
	stepName string,
	events []domain.Event,
) error {
	hasOwnStart := false
	var startEv *domain.Event
	var compEv *domain.Event
	leaseAcquired := make(map[int64]time.Time)
	for i := range events {
		if events[i].EventType == domain.EventLeaseAcquired {
			leaseAcquired[events[i].FencingToken] = events[i].CreatedAt
		}
		if events[i].StepName != stepName {
			continue
		}
		if events[i].EventType == domain.EventToolCallStarted {
			hasOwnStart = true
			if startEv == nil {
				startEv = &events[i]
			}
		} else if events[i].EventType == domain.EventToolCallCompleted {
			compEv = &events[i]
		}
	}
	if !hasOwnStart || compEv == nil {
		return nil
	}
	compObj := decodeObjectUseNumber(compEv.Payload)
	workKey, _ := compObj["work_key"].(string)
	if workKey == "" {
		if compEv.IdempotencyKey != "" {
			workKey = fmt.Sprintf("tool:%s:%s:%s", run.ID, stepName, compEv.IdempotencyKey)
		} else {
			workKey = fmt.Sprintf("tool:%s:%s:ev:%d", run.ID, stepName, compEv.Seq)
		}
	}
	targetSpanID := telemetry.DeterministicSpanID(workKey)

	spans, err := st.ListSpans(ctx, run.ID)
	if err != nil {
		return err
	}
	for _, sp := range spans {
		if sp.SpanKind != domain.SpanKindTool || sp.StepName != stepName || sp.Status != domain.SpanStatusOK {
			continue
		}
		if sp.SpanID == targetSpanID {
			return nil
		}
		spAttrs := decodeObjectUseNumber(sp.Attributes)
		if spWK, _ := spAttrs["work_key"].(string); spWK == workKey || (spWK == "" && compEv.IdempotencyKey != "") {
			return nil
		}
	}
	var durMs int64
	if rawLat, hasLat := compObj["latency_ms"]; hasLat {
		if v := jsonNumberInt64(rawLat); v > 0 {
			durMs = v
		}
	} else if startEv != nil && startEv.FencingToken == compEv.FencingToken {
		if d := compEv.CreatedAt.Sub(startEv.CreatedAt).Milliseconds(); d > 0 {
			durMs = d
		}
	} else if acqAt, ok := leaseAcquired[compEv.FencingToken]; ok {
		if d := compEv.CreatedAt.Sub(acqAt).Milliseconds(); d > 0 && d < 60_000 {
			durMs = d
		}
	}
	toolSpan := rec.Start(telemetry.SpanInput{
		RunID: run.ID, TenantID: run.TenantID, TraceID: run.TraceID,
		SpanID: targetSpanID, ParentSpanID: parentSpanID, Name: "tool.echo", Kind: domain.SpanKindTool,
		StepName: stepName, ModelID: run.ModelID, PromptVersion: run.PromptVersion, PricingVersion: run.PricingVersion,
		StartedAt:        compEv.CreatedAt,
		DurationOverride: &durMs,
	})
	_, finishErr := toolSpan.Finish(ctx, 0, 0, 50, nil, map[string]any{
		"cost_status":    "priced",
		"execution_mode": "span_backfill",
		"work_key":       workKey,
	})
	return finishErr
}

func findCompletedToolReceipt(events []domain.Event, stepName string) map[string]any {
	for i := len(events) - 1; i >= 0; i-- {
		if events[i].EventType == domain.EventToolCallCompleted && events[i].StepName == stepName {
			if rec := domain.ExtractReceipt(events[i].Payload); rec != nil {
				return rec
			}
		}
	}
	return nil
}

func extractApprovalDecision(events []domain.Event) string {
	for i := len(events) - 1; i >= 0; i-- {
		if events[i].EventType != domain.EventApprovalResolved {
			continue
		}
		var meta struct {
			Decision string `json:"decision"`
		}
		if err := json.Unmarshal(events[i].Payload, &meta); err == nil && meta.Decision != "" {
			return meta.Decision
		}
	}
	return ""
}

func decodeObjectUseNumber(raw json.RawMessage) map[string]any {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	var out map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&out); err != nil {
		return nil
	}
	return out
}

func isReadOnlyAction(action string) bool {
	lower := strings.ToLower(strings.TrimSpace(action))
	for _, prefix := range []string{"get_", "list_", "read_", "check_", "view_", "describe_"} {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	return false
}

func shouldRequireApproval(inputPayload json.RawMessage) bool {
	obj := decodeObjectUseNumber(inputPayload)
	if obj == nil {
		return false
	}
	if req, ok := obj["requires_approval"].(bool); ok {
		return req
	}
	if num, ok := obj["cost_usd"].(json.Number); ok {
		if v, err := strconv.ParseFloat(num.String(), 64); err == nil && v >= 50 {
			return true
		}
	}
	if action, ok := obj["action"].(string); ok && strings.TrimSpace(action) != "" && !isReadOnlyAction(action) {
		return true
	}
	return false
}

func buildFinalRunOutput(
	run domain.Run,
	receipt map[string]any,
	planContent string,
	synthContent string,
	approvalDecision string,
) json.RawMessage {
	out := make(map[string]any)
	protected := map[string]bool{
		"tool":              true,
		"ticket_id":         true,
		"idempotency_key":   true,
		"executed_at":       true,
		"approval_decision": true,
	}
	for k, v := range receipt {
		out[k] = v
	}
	if inputObj := decodeObjectUseNumber(run.InputPayload); inputObj != nil {
		if orderID, ok := inputObj["order_id"]; ok {
			out["order_id"] = orderID
			protected["order_id"] = true
		}
	}
	for _, content := range []string{planContent, synthContent} {
		trimmed := strings.TrimSpace(content)
		if strings.HasPrefix(trimmed, "{") {
			if parsed := decodeObjectUseNumber(json.RawMessage(trimmed)); parsed != nil {
				for k, v := range parsed {
					if protected[k] {
						continue
					}
					out[k] = v
				}
			}
		}
	}
	if synthContent != "" {
		if _, exists := out["content"]; !exists {
			out["content"] = synthContent
		}
		if _, exists := out["summary"]; !exists {
			out["summary"] = synthContent
		}
	} else if _, exists := out["summary"]; !exists {
		out["summary"] = "completed"
	}
	if approvalDecision != "" {
		out["approval_decision"] = approvalDecision
	}
	return domain.RedactPayload(out)
}
