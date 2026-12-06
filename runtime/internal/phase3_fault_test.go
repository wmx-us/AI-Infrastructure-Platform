package internal_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/api"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/llm"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/recovery"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/retry"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store/memory"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/telemetry"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/worker"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestPhase3Fault2_HTTP429BackoffDoesNotBlockOtherWorkers(t *testing.T) {
	var run1Attempts atomic.Int32
	httpClient := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			var reqBody struct {
				Messages []llm.ChatMessage `json:"messages"`
			}
			_ = json.NewDecoder(r.Body).Decode(&reqBody)
			if len(reqBody.Messages) > 0 && reqBody.Messages[0].Content == "slow-429" {
				n := run1Attempts.Add(1)
				if n <= 2 {
					return &http.Response{
						StatusCode: http.StatusTooManyRequests,
						Header:     http.Header{"Content-Type": []string{"application/json"}},
						Body:       io.NopCloser(bytes.NewBufferString(`{"error":"rate limited"}`)),
					}, nil
				}
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(bytes.NewBufferString(`{"choices":[{"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":42,"completion_tokens":18}}`)),
			}, nil
		}),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	st := memory.New(nil)
	rec := telemetry.NewRecorder(st, nil)
	gw := &llm.GatewayClient{
		BaseURL:    "http://gateway.local",
		HTTPClient: httpClient,
		Store:      st,
		Recorder:   rec,
		Policy:     retry.Policy{BaseDelay: 40 * time.Millisecond, MaxDelay: 80 * time.Millisecond, MaxAttempts: 4},
		LeaseTTL:   5 * time.Second,
	}

	r1, _, _ := st.CreateRun(ctx, store.CreateRunInput{
		TenantID: "t1", ThreadID: "th1", TraceID: "tr-429",
		InputPayload: json.RawMessage(`{"prompt":"slow-429"}`),
	})
	r2, _, _ := st.CreateRun(ctx, store.CreateRunInput{
		TenantID: "t1", ThreadID: "th2", TraceID: "tr-fast",
		InputPayload: json.RawMessage(`{"prompt":"fast-ok"}`),
	})

	var mu sync.Mutex
	var completionOrder []string

	pool := worker.NewPool(st, func(execCtx context.Context, workerID string, acq *store.LeaseAcquisition, s store.RunStore) error {
		var in struct {
			Prompt string `json:"prompt"`
		}
		_ = json.Unmarshal(acq.Run.InputPayload, &in)

		resp, err := gw.ChatCompletions(execCtx, llm.ChatRequest{
			RunID:          acq.Run.ID,
			TenantID:       acq.Run.TenantID,
			TraceID:        acq.Run.TraceID,
			WorkerID:       workerID,
			FencingToken:   acq.FencingToken,
			StepName:       "chat_step",
			ModelID:        "gpt-4.1-mini",
			PromptVersion:  "v1",
			PricingVersion: "2026-12",
			Messages:       []llm.ChatMessage{{Role: "user", Content: in.Prompt}},
		})
		if err != nil {
			return err
		}

		done := domain.RunStatusCompleted
		if _, err := s.CommitTransaction(execCtx, store.CommitRequest{
			RunID:         acq.Run.ID,
			WorkerID:      workerID,
			FencingToken:  acq.FencingToken,
			NextStatus:    &done,
			OutputPayload: domain.RedactPayload(map[string]any{"content": resp.Content}),
			Events:        []store.NewEvent{{EventType: domain.EventRunCompleted, StepName: "finish"}},
		}); err != nil {
			return err
		}

		mu.Lock()
		completionOrder = append(completionOrder, acq.Run.ID)
		if len(completionOrder) == 2 {
			cancel()
		}
		mu.Unlock()
		return nil
	}, worker.Config{
		Concurrency:   2,
		LeaseTTL:      5 * time.Second,
		RenewInterval: time.Second,
		PollInterval:  5 * time.Millisecond,
	})

	_ = pool.Run(ctx)

	if len(completionOrder) != 2 {
		t.Fatalf("expected both runs to complete, got %v", completionOrder)
	}
	if completionOrder[0] != r2.ID {
		t.Fatalf("expected fast run %s to finish before 429-backed-off run %s; order=%v", r2.ID, r1.ID, completionOrder)
	}
	evs1, _ := st.ListEvents(context.Background(), r1.ID)
	if countEventType(evs1, domain.EventLLMCallRetrying) != 2 {
		t.Fatalf("expected 2 llm_call_retrying events, got %d", countEventType(evs1, domain.EventLLMCallRetrying))
	}
	spans1, _ := st.ListSpans(context.Background(), r1.ID)
	if len(spans1) != 1 || spans1[0].InputTokens != 42 {
		t.Fatalf("expected 1 LLM span with tokens=42, got %+v", spans1)
	}
}

type hangingToolDriver struct {
	cancelled atomic.Bool
}

func (d *hangingToolDriver) Execute(ctx context.Context, _ recovery.ToolRequest) recovery.ToolOutcome {
	<-ctx.Done()
	d.cancelled.Store(true)
	return recovery.ToolOutcome{Ambiguous: false, Err: ctx.Err()}
}

func (d *hangingToolDriver) Lookup(_ context.Context, _ recovery.ToolRequest) recovery.LookupOutcome {
	return recovery.LookupOutcome{Status: recovery.LookupStatusPendingOrUnknown}
}

func TestPhase3Fault3_ToolTimeoutCancellationPersistsAndReleasesWorker(t *testing.T) {
	ctx := context.Background()
	st := memory.New(nil)
	run, _, _ := st.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th1", TraceID: "tr1"})
	acq, _ := st.AcquireOrTakeoverLease(ctx, "worker-1", 10*time.Second)

	driver := &hangingToolDriver{}
	exec := recovery.NewExecutor(st, recovery.DefaultConfig())

	_, err := exec.ExecuteOrRecover(ctx, recovery.ToolRequest{
		RunID:          run.ID,
		WorkerID:       "worker-1",
		FencingToken:   acq.FencingToken,
		StepName:       "mcp_slow_tool",
		ToolName:       "slow_mcp",
		Capability:     domain.ToolCapabilityIdempotent,
		IdempotencyKey: "timeout-op-1",
		CallTimeout:    25 * time.Millisecond,
	}, driver)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
	if !driver.cancelled.Load() {
		t.Fatal("expected cancellation signal propagated to downstream tool driver")
	}

	got, _ := st.GetRun(ctx, run.ID)
	if got.Status != domain.RunStatusFailed || got.LeaseOwner != "" || got.LeaseExpiresAt != nil {
		t.Fatalf("expected failed status and released lease, got %+v", got)
	}
	evs, _ := st.ListEvents(ctx, run.ID)
	if countEventType(evs, domain.EventToolCallFailed) != 1 || countEventType(evs, domain.EventRunFailed) != 1 {
		t.Fatalf("expected tool_call_failed and run_failed events persisted, got %+v", evs)
	}
}

func TestPhase3Fault4_ApprovalSuspension24hReleasesWorkerAndResumes(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	st := memory.New(clk.Now)
	srv := api.NewServer(st)

	run1, _, _ := st.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th1", TraceID: "tr1"})
	run2, _, _ := st.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th2", TraceID: "tr2"})

	pool := worker.NewPool(st, func(execCtx context.Context, workerID string, acq *store.LeaseAcquisition, s store.RunStore) error {
		if acq.Run.ID == run1.ID && countEventType(acq.Events, domain.EventApprovalResolved) == 0 {
			waiting := domain.RunStatusWaitingApproval
			_, commitErr := s.CommitTransaction(execCtx, store.CommitRequest{
				RunID:        acq.Run.ID,
				WorkerID:     workerID,
				FencingToken: acq.FencingToken,
				NextStatus:   &waiting,
				Checkpoint: &store.NewCheckpoint{
					StepName:      "human_approval",
					StateSnapshot: json.RawMessage(`{"pending_approval":true}`),
				},
				Events: []store.NewEvent{
					{
						EventType: domain.EventApprovalRequested,
						StepName:  "human_approval",
						Payload:   domain.RedactPayload(map[string]any{"approver_role": "admin", "reason": "high cost"}),
					},
				},
			})
			return commitErr
		}
		done := domain.RunStatusCompleted
		_, commitErr := s.CommitTransaction(execCtx, store.CommitRequest{
			RunID:        acq.Run.ID,
			WorkerID:     workerID,
			FencingToken: acq.FencingToken,
			NextStatus:   &done,
			Events:       []store.NewEvent{{EventType: domain.EventRunCompleted, StepName: "finish"}},
		})
		return commitErr
	}, worker.Config{LeaseTTL: 10 * time.Second})

	// Step 1: single worker processes run1 -> suspends to waiting_approval and releases lease immediately.
	if worked, err := pool.StepOnce(ctx, "single-worker"); err != nil || !worked {
		t.Fatalf("step run1 failed: worked=%v err=%v", worked, err)
	}
	got1, _ := st.GetRun(ctx, run1.ID)
	if got1.Status != domain.RunStatusWaitingApproval || got1.LeaseOwner != "" || got1.LeaseExpiresAt != nil {
		t.Fatalf("expected run1 waiting_approval with released worker slot, got %+v", got1)
	}

	// Step 2: same single worker is free to complete run2 immediately.
	if worked, err := pool.StepOnce(ctx, "single-worker"); err != nil || !worked {
		t.Fatalf("step run2 failed: worked=%v err=%v", worked, err)
	}
	got2, _ := st.GetRun(ctx, run2.ID)
	if got2.Status != domain.RunStatusCompleted {
		t.Fatalf("expected run2 completed, got %s", got2.Status)
	}

	// Step 3: advance 24 hours; waiting_approval run must NOT be picked up or expire.
	clk.Advance(24 * time.Hour)
	if worked, err := pool.StepOnce(ctx, "single-worker"); err != nil || worked {
		t.Fatalf("expected no runnable work during 24h approval suspension: worked=%v err=%v", worked, err)
	}

	// Step 4: non-matching role (operator) is rejected with 403; matching admin succeeds -> run1 resumes and completes.
	denied := doAPIReq(t, srv, "POST", "/v1/runs/"+run1.ID+"/approve", "t1", "operator", map[string]any{
		"idempotency_key": "appr-cb-denied",
		"decision":        "approved",
		"reason":          "operator should be denied",
	})
	if denied.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for non-admin approver, got %d %s", denied.Code, denied.Body.String())
	}
	resp := doAPIReq(t, srv, "POST", "/v1/runs/"+run1.ID+"/approve", "t1", "admin", map[string]any{
		"idempotency_key": "appr-cb-1",
		"decision":        "approved",
		"reason":          "verified by admin",
	})
	if resp.Code != http.StatusOK {
		t.Fatalf("approve failed: %d %s", resp.Code, resp.Body.String())
	}
	if worked, err := pool.StepOnce(ctx, "single-worker"); err != nil || !worked {
		t.Fatalf("resume run1 failed: worked=%v err=%v", worked, err)
	}
	resumed, _ := st.GetRun(ctx, run1.ID)
	if resumed.Status != domain.RunStatusCompleted {
		t.Fatalf("expected resumed run1 completed, got %s", resumed.Status)
	}
}

func TestPhase3Fault5_DuplicateSubmitAndDuplicateApprovalCallbackIdempotent(t *testing.T) {
	ctx := context.Background()
	st := memory.New(nil)
	srv := api.NewServer(st)

	// 1. Duplicate POST /v1/runs with same idempotency_key creates only 1 run.
	r1 := doAPIReq(t, srv, "POST", "/v1/runs", "t1", "operator", map[string]any{
		"idempotency_key": "submit-dup-1",
		"input_payload":   map[string]any{"task": "dedup"},
	})
	r2 := doAPIReq(t, srv, "POST", "/v1/runs", "t1", "operator", map[string]any{
		"idempotency_key": "submit-dup-1",
		"input_payload":   map[string]any{"task": "dedup"},
	})
	if r1.Code != http.StatusCreated || r2.Code != http.StatusOK {
		t.Fatalf("expected 201 then 200 on duplicate run submission, got %d and %d", r1.Code, r2.Code)
	}
	var p1, p2 struct {
		Created bool       `json:"created"`
		Run     domain.Run `json:"run"`
	}
	_ = json.NewDecoder(r1.Body).Decode(&p1)
	_ = json.NewDecoder(r2.Body).Decode(&p2)
	if !p1.Created || p2.Created || p1.Run.ID != p2.Run.ID {
		t.Fatalf("duplicate submit did not deduplicate cleanly: p1=%+v p2=%+v", p1, p2)
	}

	// 2. Suspend run for approval, then send duplicate approval callback with same idempotency_key.
	acq, _ := st.AcquireOrTakeoverLease(ctx, "w1", 10*time.Second)
	waiting := domain.RunStatusWaitingApproval
	_, _ = st.CommitTransaction(ctx, store.CommitRequest{
		RunID:        p1.Run.ID,
		WorkerID:     "w1",
		FencingToken: acq.FencingToken,
		NextStatus:   &waiting,
	})

	a1 := doAPIReq(t, srv, "POST", "/v1/runs/"+p1.Run.ID+"/approve", "t1", "operator", map[string]any{
		"idempotency_key": "cb-key-1",
		"decision":        "approved",
	})
	a2 := doAPIReq(t, srv, "POST", "/v1/runs/"+p1.Run.ID+"/approve", "t1", "operator", map[string]any{
		"idempotency_key": "cb-key-1",
		"decision":        "approved",
	})
	if a1.Code != http.StatusOK || a2.Code != http.StatusOK {
		t.Fatalf("expected 200 on approval callbacks, got %d and %d", a1.Code, a2.Code)
	}
	var ar1, ar2 struct {
		Applied bool       `json:"applied"`
		Run     domain.Run `json:"run"`
	}
	_ = json.NewDecoder(a1.Body).Decode(&ar1)
	_ = json.NewDecoder(a2.Body).Decode(&ar2)
	if !ar1.Applied || ar2.Applied {
		t.Fatalf("expected applied=true then applied=false on duplicate callback, got ar1=%v ar2=%v", ar1.Applied, ar2.Applied)
	}
	evs, _ := st.ListEvents(ctx, p1.Run.ID)
	if countEventType(evs, domain.EventApprovalResolved) != 1 {
		t.Fatalf("expected exactly 1 approval_resolved event, got %d", countEventType(evs, domain.EventApprovalResolved))
	}
}
