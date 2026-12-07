package internal_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/api"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/auth"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/llm"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/recovery"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/retry"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store/memory"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/telemetry"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/worker"
)

func TestHardening_ConcurrentTakeoverSingleRecoveryClaim(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	st := memory.New(clk.Now)

	run, _, _ := st.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th1", TraceID: "tr1"})
	acq1, _ := st.AcquireOrTakeoverLease(ctx, "worker-1", 10*time.Second)

	// Worker 1 starts queryable tool, downstream succeeds, Worker 1 crashes before saving receipt.
	if _, err := st.ClaimOrLoadToolCall(ctx, store.ClaimToolCallRequest{
		RunID: run.ID, WorkerID: "worker-1", FencingToken: acq1.FencingToken,
		StepName: "create_ticket", ToolName: "ticket_api", Capability: domain.ToolCapabilityQueryable,
		IdempotencyKey: "takeover-op-1", Payload: json.RawMessage(`{"tool_name":"ticket_api"}`),
	}); err != nil {
		t.Fatal(err)
	}

	svc := &simulatedTicketService{ticketsByIdem: map[string]string{"takeover-op-1": "TKT-EXISTING"}}

	// Lease expires -> Worker 2 takes over (fencing_token = 2).
	clk.Advance(15 * time.Second)
	acq2, err := st.AcquireOrTakeoverLease(ctx, "worker-2", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	// Two separate Executor instances on Worker 2 concurrently attempt recovery of the SAME operation!
	lookupStarted := make(chan struct{})
	releaseLookup := make(chan struct{})
	blockingSvc := &blockingLookupDriver{
		inner: svc,
		onLookup: func() {
			close(lookupStarted)
			<-releaseLookup
		},
	}

	execA := recovery.NewExecutor(st, recovery.Config{
		ReconcileMaxChecks:  3,
		ReconcilePollPolicy: retry.Policy{BaseDelay: 5 * time.Millisecond, MaxDelay: 10 * time.Millisecond, MaxAttempts: 3, DisableJitter: true},
		InFlightWaitTimeout: 2 * time.Second,
		LeaseTTL:            30 * time.Second,
	})
	execB := recovery.NewExecutor(st, recovery.Config{
		ReconcileMaxChecks:  3,
		ReconcilePollPolicy: retry.Policy{BaseDelay: 5 * time.Millisecond, MaxDelay: 10 * time.Millisecond, MaxAttempts: 3, DisableJitter: true},
		InFlightWaitTimeout: 2 * time.Second,
		LeaseTTL:            30 * time.Second,
	})

	req := recovery.ToolRequest{
		RunID: run.ID, WorkerID: "worker-2", FencingToken: acq2.FencingToken,
		StepName: "create_ticket", ToolName: "ticket_api",
		Capability: domain.ToolCapabilityQueryable, IdempotencyKey: "takeover-op-1",
	}

	type res struct {
		receipt map[string]any
		err     error
	}
	chA := make(chan res, 1)
	chB := make(chan res, 1)

	go func() {
		r, err := execA.ExecuteOrRecover(ctx, req, blockingSvc)
		chA <- res{r, err}
	}()
	<-lookupStarted

	go func() {
		r, err := execB.ExecuteOrRecover(ctx, req, blockingSvc)
		chB <- res{r, err}
	}()
	time.Sleep(25 * time.Millisecond)
	close(releaseLookup)

	rA := <-chA
	rB := <-chB
	if rA.err != nil || rB.err != nil {
		t.Fatalf("concurrent takeover recovery failed: rA=%v rB=%v", rA.err, rB.err)
	}
	if rA.receipt["ticket_id"] != "TKT-EXISTING" || rB.receipt["ticket_id"] != "TKT-EXISTING" {
		t.Fatalf("mismatched receipts: rA=%v rB=%v", rA.receipt, rB.receipt)
	}
	if svc.lookupCalls != 1 {
		t.Fatalf("expected exactly 1 lookup across concurrent takeover callers, got %d", svc.lookupCalls)
	}
	evs, _ := st.ListEvents(ctx, run.ID)
	if countEventType(evs, domain.EventToolTakeoverClaimed) != 1 || countEventType(evs, domain.EventToolCallCompleted) != 1 {
		t.Fatalf("expected 1 takeover claim & 1 completion event, got %+v", evs)
	}
}

type blockingLookupDriver struct {
	inner    recovery.ToolDriver
	onLookup func()
	once     sync.Once
}

func (d *blockingLookupDriver) Execute(ctx context.Context, req recovery.ToolRequest) recovery.ToolOutcome {
	return d.inner.Execute(ctx, req)
}

func (d *blockingLookupDriver) Lookup(ctx context.Context, req recovery.ToolRequest) recovery.LookupOutcome {
	if d.onLookup != nil {
		d.once.Do(d.onLookup)
	}
	return d.inner.Lookup(ctx, req)
}

func TestHardening_InFlightChannelWaitHonorsTimeout(t *testing.T) {
	ctx := context.Background()
	st := memory.New(nil)
	run, _, _ := st.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th1", TraceID: "tr1"})
	acq, _ := st.AcquireOrTakeoverLease(ctx, "worker-1", 30*time.Second)

	execStarted := make(chan struct{})
	releaseExec := make(chan struct{})
	defer close(releaseExec)

	svc := &simulatedTicketService{
		ticketsByIdem: make(map[string]string),
		onExecute: func() {
			close(execStarted)
			<-releaseExec
		},
	}

	exec := recovery.NewExecutor(st, recovery.Config{
		InFlightWaitTimeout: 30 * time.Millisecond,
		LeaseTTL:            30 * time.Second,
	})
	req := recovery.ToolRequest{
		RunID: run.ID, WorkerID: "worker-1", FencingToken: acq.FencingToken,
		StepName: "step", ToolName: "opaque_api", Capability: domain.ToolCapabilityOpaque,
		IdempotencyKey: "inflight-timeout-key",
	}

	go func() { _, _ = exec.ExecuteOrRecover(ctx, req, svc) }()
	<-execStarted

	_, err := exec.ExecuteOrRecover(ctx, req, svc)
	if !errors.Is(err, domain.ErrToolInFlight) {
		t.Fatalf("expected ErrToolInFlight when in-flight channel wait times out, got %v", err)
	}
}

func TestHardening_HMACAuthAndFieldLevelRBAC(t *testing.T) {
	ctx := context.Background()
	st := memory.New(nil)
	secret := []byte("super-secret-hmac-key-for-tests")
	srv := api.NewServerWithAuth(st, auth.Config{
		Mode:       auth.AuthModeHMACBearer,
		HMACSecret: secret,
	})

	parent, _, _ := st.CreateRun(ctx, store.CreateRunInput{
		TenantID: "t-sec", ThreadID: "th1", TraceID: "tr1",
		InputPayload: json.RawMessage(`{"customer_email":"alice@example.com","order_id":9007199254740993}`),
	})
	acq, _ := st.AcquireOrTakeoverLease(ctx, "w1", 30*time.Second)
	ckptRes, _ := st.CommitTransaction(ctx, store.CommitRequest{
		RunID: parent.ID, WorkerID: "w1", FencingToken: acq.FencingToken,
		Checkpoint: &store.NewCheckpoint{StepName: "tool_step", StateSnapshot: json.RawMessage(`{"secret_snapshot":"sensitive-state"}`)},
		Events: []store.NewEvent{
			{EventType: domain.EventToolCallStarted, StepName: "tool_step", IdempotencyKey: "k1", ToolCapability: domain.ToolCapabilityIdempotent, Payload: json.RawMessage(`{"tool_name":"t","args":{"secret_arg":"abc"}}`)},
		},
	})
	forked, _, err := st.ForkRun(ctx, store.ForkRunInput{
		ParentRunID: parent.ID, CheckpointID: ckptRes.Checkpoint.ID,
		InputOverrides: json.RawMessage(`{"override_field":"only-for-operators"}`),
	})
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now()
	viewerTok, _ := auth.SignBearerToken(domain.Principal{TenantID: "t-sec", Role: domain.RoleViewer, Subject: "v1"}, secret, time.Hour, now)
	operatorTok, _ := auth.SignBearerToken(domain.Principal{TenantID: "t-sec", Role: domain.RoleOperator, Subject: "op1"}, secret, time.Hour, now)
	expiredTok, _ := auth.SignBearerToken(domain.Principal{TenantID: "t-sec", Role: domain.RoleAdmin, Subject: "a1"}, secret, -time.Minute, now)

	doBearer := func(method, path, tok string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, nil)
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		return rec
	}

	// Dev headers must be rejected under hmac_bearer mode; expired token rejected.
	devReq := httptest.NewRequest("GET", "/v1/runs", nil)
	devReq.Header.Set("X-Tenant-ID", "t-sec")
	devReq.Header.Set("X-Role", "admin")
	devRec := httptest.NewRecorder()
	srv.ServeHTTP(devRec, devReq)
	if devRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for dev headers under hmac_bearer mode, got %d", devRec.Code)
	}
	if rec := doBearer("GET", "/v1/runs", expiredTok); rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for expired bearer token, got %d", rec.Code)
	}

	// Viewer on list/parent/fork MUST NOT see snapshot-derived InputPayload, ForkOverrides, or tool event args.
	for _, path := range []string{"/v1/runs", "/v1/runs/" + parent.ID, "/v1/runs/" + forked.ID} {
		rec := doBearer("GET", path, viewerTok)
		if rec.Code != http.StatusOK {
			t.Fatalf("viewer %s failed: %d %s", path, rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		if strings.Contains(body, "sensitive-state") || strings.Contains(body, "only-for-operators") || strings.Contains(body, "alice@example.com") || strings.Contains(body, "secret_arg") {
			t.Fatalf("viewer %s leaked restricted checkpoint/run fields: %s", path, body)
		}
	}

	// Operator DOES see full payload and checkpoints.
	opRec := doBearer("GET", "/v1/runs/"+forked.ID, operatorTok)
	if opRec.Code != http.StatusOK || !strings.Contains(opRec.Body.String(), "only-for-operators") {
		t.Fatalf("operator expected checkpoint-derived fork input: code=%d body=%s", opRec.Code, opRec.Body.String())
	}
}

func TestHardening_MultiGenerationForkToolKeyAndIdempotency(t *testing.T) {
	ctx := context.Background()
	st := memory.New(nil)
	srv := api.NewServer(st)

	// Gen 1 executes tool_step and saves checkpoint before tool_step.
	gen1, _, _ := st.CreateRun(ctx, store.CreateRunInput{
		TenantID: "t1", ThreadID: "th1", TraceID: "tr1", TaskType: "demo_echo",
	})
	acq1, _ := st.AcquireOrTakeoverLease(ctx, "w1", 30*time.Second)
	ckpt1, _ := st.CommitTransaction(ctx, store.CommitRequest{
		RunID: gen1.ID, WorkerID: "w1", FencingToken: acq1.FencingToken,
		Checkpoint: &store.NewCheckpoint{StepName: "tool_step", StateSnapshot: json.RawMessage(`{"step":"pre_tool"}`)},
	})
	gen1Key := store.ResolveToolIdempotencyKey(gen1, "tool_step")
	_, _ = st.ClaimOrLoadToolCall(ctx, store.ClaimToolCallRequest{
		RunID: gen1.ID, WorkerID: "w1", FencingToken: acq1.FencingToken,
		StepName: "tool_step", ToolName: "echo_tool", Capability: domain.ToolCapabilityIdempotent,
		IdempotencyKey: gen1Key, Payload: json.RawMessage(`{"tool_name":"echo_tool"}`),
	})

	// Gen 2 forks with continue_same_operation (plus duplicate fork idempotency check).
	f2a := doAPIReq(t, srv, "POST", "/v1/runs/"+gen1.ID+"/fork", "t1", "operator", map[string]any{
		"checkpoint_id":         ckpt1.Checkpoint.ID,
		"idempotency_key":       "fork-dedup-1",
		"fork_side_effect_mode": "continue_same_operation",
	})
	f2b := doAPIReq(t, srv, "POST", "/v1/runs/"+gen1.ID+"/fork", "t1", "operator", map[string]any{
		"checkpoint_id":         ckpt1.Checkpoint.ID,
		"idempotency_key":       "fork-dedup-1",
		"fork_side_effect_mode": "continue_same_operation",
	})
	if f2a.Code != http.StatusCreated || f2b.Code != http.StatusOK {
		t.Fatalf("expected 201 then 200 on duplicate fork request, got %d and %d", f2a.Code, f2b.Code)
	}
	var gen2Wrap struct {
		Created bool       `json:"created"`
		Run     domain.Run `json:"run"`
	}
	_ = json.NewDecoder(f2a.Body).Decode(&gen2Wrap)
	gen2 := gen2Wrap.Run
	if gen2.ForkSourceStepName != "tool_step" {
		t.Fatalf("expected ForkSourceStepName=tool_step, got %q", gen2.ForkSourceStepName)
	}
	if gotKey2 := store.ResolveToolIdempotencyKey(gen2, "tool_step"); gotKey2 != gen1Key {
		t.Fatalf("Gen 2 key mismatch: expected %s, got %s", gen1Key, gotKey2)
	}

	// Gen 2 saves its own pre-step checkpoint and completes with inherited key.
	acq2, _ := st.AcquireOrTakeoverLease(ctx, "w2", 30*time.Second)
	ckpt2, _ := st.CommitTransaction(ctx, store.CommitRequest{
		RunID: gen2.ID, WorkerID: "w2", FencingToken: acq2.FencingToken,
		Checkpoint: &store.NewCheckpoint{StepName: "tool_step", StateSnapshot: json.RawMessage(`{"step":"gen2_pre_tool"}`)},
	})

	// Gen 3 forks from Gen 2 BEFORE Gen 2 even runs tool_step -> MUST STILL inherit Gen 1's key!
	gen3, _, err := st.ForkRun(ctx, store.ForkRunInput{
		ParentRunID: gen2.ID, CheckpointID: ckpt2.Checkpoint.ID,
		ForkSideEffectMode: domain.ForkSideEffectContinueSameOperation,
	})
	if err != nil {
		t.Fatal(err)
	}
	if gotKey3 := store.ResolveToolIdempotencyKey(gen3, "tool_step"); gotKey3 != gen1Key {
		t.Fatalf("Gen 3 continue_same_operation drifted! expected %s, got %s", gen1Key, gotKey3)
	}

	// Gen 3b forks with new_operation -> MUST derive fresh key scoped to gen3b.ID!
	gen3b, _, err := st.ForkRun(ctx, store.ForkRunInput{
		ParentRunID: gen2.ID, CheckpointID: ckpt2.Checkpoint.ID,
		ForkSideEffectMode: domain.ForkSideEffectNewOperation,
	})
	if err != nil {
		t.Fatal(err)
	}
	if gotKey3b := store.ResolveToolIdempotencyKey(gen3b, "tool_step"); gotKey3b == gen1Key || !strings.HasPrefix(gotKey3b, gen3b.ID) {
		t.Fatalf("Gen 3b new_operation must derive new key, got %s", gotKey3b)
	}
}

func TestHardening_SiblingForkDiffIncludesAncestorPrefix(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	st := memory.New(clk.Now)
	rec := telemetry.NewRecorder(st, clk.Now)

	parent, _, _ := st.CreateRun(ctx, store.CreateRunInput{
		TenantID: "t1", ThreadID: "th1", TraceID: "tr-p", ModelID: "gpt-4.1-mini", PromptVersion: "v1",
	})
	acq, _ := st.AcquireOrTakeoverLease(ctx, "w1", 30*time.Second)

	// Shared pre-fork prefix on parent: 100ms, 200+100=300 tokens, 420 micros.
	spPlan := rec.Start(telemetry.SpanInput{
		RunID: parent.ID, TenantID: "t1", TraceID: parent.TraceID,
		Name: "gen_ai.plan", Kind: domain.SpanKindLLM, StepName: "plan_step",
	})
	clk.Advance(100 * time.Millisecond)
	_, _ = spPlan.Finish(ctx, 200, 100, 420, nil, nil)

	ckptRes, _ := st.CommitTransaction(ctx, store.CommitRequest{
		RunID: parent.ID, WorkerID: "w1", FencingToken: acq.FencingToken,
		Checkpoint: &store.NewCheckpoint{StepName: "tool_step", StateSnapshot: json.RawMessage(`{"ok":true}`)},
	})

	sibA, _, _ := st.ForkRun(ctx, store.ForkRunInput{ParentRunID: parent.ID, CheckpointID: ckptRes.Checkpoint.ID, ModelID: "gpt-4.1-mini", PromptVersion: "v1"})
	sibB, _, _ := st.ForkRun(ctx, store.ForkRunInput{ParentRunID: parent.ID, CheckpointID: ckptRes.Checkpoint.ID, ModelID: "gpt-4.1", PromptVersion: "v2"})

	spA := rec.Start(telemetry.SpanInput{RunID: sibA.ID, TenantID: "t1", TraceID: sibA.TraceID, Name: "gen_ai.synth", Kind: domain.SpanKindLLM})
	clk.Advance(400 * time.Millisecond)
	_, _ = spA.Finish(ctx, 400, 200, 800, nil, nil)

	spB := rec.Start(telemetry.SpanInput{RunID: sibB.ID, TenantID: "t1", TraceID: sibB.TraceID, Name: "gen_ai.synth", Kind: domain.SpanKindLLM})
	clk.Advance(150 * time.Millisecond)
	_, _ = spB.Finish(ctx, 200, 100, 350, nil, nil)

	diff, err := st.DiffRuns(ctx, sibA.ID, sibB.ID)
	if err != nil {
		t.Fatal(err)
	}
	if diff.Mode != "fork_aligned" {
		t.Fatalf("expected fork_aligned for sibling forks, got %s", diff.Mode)
	}
	if diff.BasePrefix.CostMicros != 420 || diff.BasePrefix.DurationMs != 100 {
		t.Fatalf("sibling diff missing ancestor prefix: %+v", diff.BasePrefix)
	}
	if diff.EffectiveTotal.CostMicros != 770 || diff.DeltaPostFork.CostMicros != -450 {
		t.Fatalf("unexpected sibling effective/delta cost: eff=%d delta=%d", diff.EffectiveTotal.CostMicros, diff.DeltaPostFork.CostMicros)
	}
}

func TestHardening_ApprovalRequiresMatchingRoleAndRecordsSubject(t *testing.T) {
	ctx := context.Background()
	st := memory.New(nil)
	srv := api.NewServer(st)

	run, _, _ := st.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th1", TraceID: "tr1"})
	acq, _ := st.AcquireOrTakeoverLease(ctx, "w1", 30*time.Second)
	waiting := domain.RunStatusWaitingApproval
	_, _ = st.CommitTransaction(ctx, store.CommitRequest{
		RunID: run.ID, WorkerID: "w1", FencingToken: acq.FencingToken, NextStatus: &waiting,
		Events: []store.NewEvent{
			{EventType: domain.EventApprovalRequested, StepName: "approve", Payload: domain.RedactPayload(map[string]any{"approver_role": "admin", "reason": "prod deploy"})},
		},
	})

	// Operator MUST be rejected with 403 when pending approval requires admin!
	opResp := doAPIReq(t, srv, "POST", "/v1/runs/"+run.ID+"/approve", "t1", "operator", map[string]any{
		"idempotency_key": "appr-op-attempt",
		"decision":        "approved",
	})
	if opResp.Code != http.StatusForbidden {
		t.Fatalf("expected 403 when operator tries admin-only approval, got %d: %s", opResp.Code, opResp.Body.String())
	}

	// Admin succeeds and records actual_role + actual_approver.
	req := httptest.NewRequest("POST", "/v1/runs/"+run.ID+"/approve", bytes.NewBufferString(`{"idempotency_key":"appr-admin-1","decision":"approved","reason":"lgtm"}`))
	req.Header.Set("X-Tenant-ID", "t1")
	req.Header.Set("X-Role", "admin")
	req.Header.Set("X-Subject", "alice-admin")
	req.Header.Set("Content-Type", "application/json")
	admResp := httptest.NewRecorder()
	srv.ServeHTTP(admResp, req)
	if admResp.Code != http.StatusOK {
		t.Fatalf("admin approval failed: %d %s", admResp.Code, admResp.Body.String())
	}

	evs, _ := st.ListEvents(ctx, run.ID)
	lastEv := evs[len(evs)-1]
	if !strings.Contains(string(lastEv.Payload), `"actual_approver":"alice-admin"`) || !strings.Contains(string(lastEv.Payload), `"required_role":"admin"`) {
		t.Fatalf("approval_resolved missing approver provenance: %s", lastEv.Payload)
	}

	// Stale callback with new key after run is no longer waiting_approval -> 400 ErrInvalidApprovalState.
	staleResp := doAPIReq(t, srv, "POST", "/v1/runs/"+run.ID+"/approve", "t1", "admin", map[string]any{
		"idempotency_key": "appr-stale-new-key",
		"decision":        "rejected",
	})
	if staleResp.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for stale approval callback on non-waiting run, got %d", staleResp.Code)
	}
}

func TestHardening_EvalReportPreservesNumericTokensAndGatewayPricing(t *testing.T) {
	ctx := context.Background()
	st := memory.New(nil)
	srv := api.NewServer(st)

	// 1. Eval report preserves numeric *_tokens while redacting api_key.
	postRec := doAPIReq(t, srv, "POST", "/v1/eval-reports", "t1", "eval_exporter", map[string]any{
		"dataset_version":   "2026-12-v1",
		"comparison_mode":   "full_run_paired",
		"base_label":        "v1",
		"compare_label":     "v2",
		"base_model_id":     "gpt-4.1-mini",
		"compare_model_id":  "gpt-4.1",
		"base_prompt_ver":   "v1",
		"compare_prompt_ver": "v2",
		"pricing_version":   "2026-12",
		"case_count":        35,
		"base_accuracy":     0.85,
		"compare_accuracy":  0.97,
		"summary_payload": map[string]any{
			"delta_total_tokens": -150,
			"total_input_tokens": 7000,
			"api_key":            "secret-leak",
		},
	})
	if postRec.Code != http.StatusCreated {
		t.Fatalf("save eval report failed: %d %s", postRec.Code, postRec.Body.String())
	}
	getRec := doAPIReq(t, srv, "GET", "/v1/eval-reports", "t1", "viewer", nil)
	if getRec.Code != http.StatusOK {
		t.Fatalf("list eval reports failed: %d %s", getRec.Code, getRec.Body.String())
	}
	body := getRec.Body.String()
	if !strings.Contains(body, `"delta_total_tokens":-150`) || !strings.Contains(body, `"total_input_tokens":7000`) {
		t.Fatalf("numeric token metrics corrupted or redacted: %s", body)
	}
	if strings.Contains(body, "secret-leak") || !strings.Contains(body, `"[REDACTED]"`) {
		t.Fatalf("api_key secret not redacted in eval report: %s", body)
	}

	// 2. Gateway pricing table computes cost_micros when known and flags unknown_pricing when missing.
	rec := telemetry.NewRecorder(st, nil)
	run, _, _ := st.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th-gw", TraceID: "tr-gw"})
	gw := &llm.GatewayClient{
		BaseURL:      "http://gw.local",
		PricingTable: llm.DefaultPricingTable(),
		Recorder:     rec,
		HTTPClient: &http.Client{
			Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(strings.NewReader(`{"choices":[{"message":{"role":"assistant","content":"hi"}}],"usage":{"prompt_tokens":1000,"completion_tokens":500}}`)),
				}, nil
			}),
		},
	}

	pricedResp, err := gw.ChatCompletions(ctx, llm.ChatRequest{
		RunID: run.ID, TenantID: "t1", TraceID: "tr-gw", StepName: "s1",
		ModelID: "gpt-4.1", PricingVersion: "2026-12",
	})
	if err != nil || !pricedResp.CostKnown || pricedResp.CostMicros != 6000 {
		t.Fatalf("expected priced cost_micros=6000, got resp=%+v err=%v", pricedResp, err)
	}
	unknownResp, err := gw.ChatCompletions(ctx, llm.ChatRequest{
		RunID: run.ID, TenantID: "t1", TraceID: "tr-gw", StepName: "s2",
		ModelID: "unpriced-model", PricingVersion: "2026-12",
	})
	if err != nil || unknownResp.CostKnown || unknownResp.CostMicros != 0 {
		t.Fatalf("expected CostKnown=false for unknown pricing, got resp=%+v err=%v", unknownResp, err)
	}
	spans, _ := st.ListSpans(ctx, run.ID)
	if !strings.Contains(string(spans[0].Attributes), `"cost_status":"priced"`) || !strings.Contains(string(spans[1].Attributes), `"cost_status":"unknown_pricing"`) {
		t.Fatalf("span cost_status attributes missing: s0=%s s1=%s", spans[0].Attributes, spans[1].Attributes)
	}
}

func TestHardening2_PreIntentForkKeys_GenMixIsolation_AndPreviewPrediction(t *testing.T) {
	ctx := context.Background()
	st := memory.New(nil)

	// Gen 1 pauses with tool_step pre-step checkpoint BEFORE writing tool_call_started.
	gen1, _, _ := st.CreateRun(ctx, store.CreateRunInput{
		TenantID: "t1", ThreadID: "th1", TraceID: "tr1", TaskType: "demo_echo",
	})
	acq, _ := st.AcquireOrTakeoverLease(ctx, "w1", 30*time.Second, "demo_echo")
	resCkpt, _ := st.CommitTransaction(ctx, store.CommitRequest{
		RunID: gen1.ID, WorkerID: "w1", FencingToken: acq.FencingToken,
		Checkpoint: &store.NewCheckpoint{StepName: "tool_step", StateSnapshot: json.RawMessage(`{"x":1}`)},
	})

	// Preview on active parent before tool_call_started MUST report predicted tool_step side effect.
	preview, err := st.ForkPreview(ctx, gen1.ID, resCkpt.Checkpoint.ID)
	if err != nil || len(preview.ReexecutedSideEffectSteps) != 1 || !preview.ReexecutedSideEffectSteps[0].Predicted {
		t.Fatalf("expected predicted tool_step preview on active parent, got %+v err=%v", preview, err)
	}

	// Fork from pre-intent boundary with continue_same_operation MUST inherit gen1's key!
	forkContinue, _, err := st.ForkRun(ctx, store.ForkRunInput{
		ParentRunID: gen1.ID, CheckpointID: resCkpt.Checkpoint.ID,
		ForkSideEffectMode: domain.ForkSideEffectContinueSameOperation,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, kErr := store.ResolveEffectiveToolKey(ctx, st, forkContinue, "tool_step"); kErr != nil || got != gen1.ID+":tool_step" {
		t.Fatalf("expected pre-intent continue_same_operation key %q, got %q err=%v", gen1.ID+":tool_step", got, kErr)
	}

	// Gen 1 -> Gen 2 (new_operation) -> Gen 3 (continue_same_operation before Gen 2 writes tool_call_started):
	// Gen 3 MUST inherit Gen 2's key (<gen2.ID>:tool_step), NOT Gen 1's key!
	gen2, _, err := st.ForkRun(ctx, store.ForkRunInput{
		ParentRunID: gen1.ID, CheckpointID: resCkpt.Checkpoint.ID,
		ForkSideEffectMode: domain.ForkSideEffectNewOperation,
	})
	if err != nil {
		t.Fatal(err)
	}
	acq2, _ := st.AcquireOrTakeoverLease(ctx, "w2", 30*time.Second, "demo_echo")
	if acq2.Run.ID != gen2.ID {
		// Drain if forkContinue was queued earlier in FIFO
		for acq2.Run.ID != gen2.ID {
			acq2, _ = st.AcquireOrTakeoverLease(ctx, "w2", 30*time.Second, "demo_echo")
		}
	}
	ckpt2, _ := st.CommitTransaction(ctx, store.CommitRequest{
		RunID: gen2.ID, WorkerID: "w2", FencingToken: acq2.FencingToken,
		Checkpoint: &store.NewCheckpoint{StepName: "tool_step", StateSnapshot: json.RawMessage(`{"x":2}`)},
	})
	gen3, _, err := st.ForkRun(ctx, store.ForkRunInput{
		ParentRunID: gen2.ID, CheckpointID: ckpt2.Checkpoint.ID,
		ForkSideEffectMode: domain.ForkSideEffectContinueSameOperation,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, kErr := store.ResolveEffectiveToolKey(ctx, st, gen3, "tool_step"); kErr != nil || got != gen2.ID+":tool_step" {
		t.Fatalf("gen3 should inherit gen2 key %q (not gen1), got %q err=%v", gen2.ID+":tool_step", got, kErr)
	}
}

func TestHardening2_GrandchildAncestorDiff_ConflictAndAuthValidation(t *testing.T) {
	ctx := context.Background()
	st := memory.New(nil)
	clk := newFakeClock()
	rec := telemetry.NewRecorder(st, clk.Now)

	// Root A: plan_step (430 tok, 304 micros) -> ckpt_tool -> tool_step (50 micros) + synth (270 tok, 216 micros).
	rootA, _, _ := st.CreateRun(ctx, store.CreateRunInput{
		TenantID: "t1", ThreadID: "th", TraceID: "tr-root", TaskType: "demo_echo", IdempotencyKey: "root-idem-1",
	})
	acqA, _ := st.AcquireOrTakeoverLease(ctx, "w1", 30*time.Second, "demo_echo")
	spPlan := rec.Start(telemetry.SpanInput{RunID: rootA.ID, TenantID: "t1", TraceID: "tr-root", Kind: domain.SpanKindLLM, StepName: "plan_step"})
	clk.Advance(10 * time.Millisecond)
	_, _ = spPlan.Finish(ctx, 320, 110, 304, nil, map[string]any{"cost_status": "priced"})
	ckptATool, _ := st.CommitTransaction(ctx, store.CommitRequest{
		RunID: rootA.ID, WorkerID: "w1", FencingToken: acqA.FencingToken,
		Checkpoint: &store.NewCheckpoint{StepName: "tool_step", StateSnapshot: json.RawMessage(`{}`)},
	})

	// Child B forked from rootA at tool_step: runs only tool (50) + synth (270 tok, 216 micros) = 266 micros.
	childB, _, _ := st.ForkRun(ctx, store.ForkRunInput{
		ParentRunID: rootA.ID, CheckpointID: ckptATool.Checkpoint.ID, ForkSideEffectMode: domain.ForkSideEffectNewOperation,
	})
	acqB, _ := st.AcquireOrTakeoverLease(ctx, "w2", 30*time.Second, "demo_echo")
	ckptBTool, _ := st.CommitTransaction(ctx, store.CommitRequest{
		RunID: childB.ID, WorkerID: "w2", FencingToken: acqB.FencingToken,
		Checkpoint: &store.NewCheckpoint{StepName: "tool_step", StateSnapshot: json.RawMessage(`{}`)},
	})
	spBTool := rec.Start(telemetry.SpanInput{RunID: childB.ID, TenantID: "t1", TraceID: "tr-b", Kind: domain.SpanKindTool, StepName: "tool_step"})
	_, _ = spBTool.Finish(ctx, 0, 0, 50, nil, map[string]any{"cost_status": "priced"})
	spBSynth := rec.Start(telemetry.SpanInput{RunID: childB.ID, TenantID: "t1", TraceID: "tr-b", Kind: domain.SpanKindLLM, StepName: "synthesize_step"})
	_, _ = spBSynth.Finish(ctx, 180, 90, 216, nil, map[string]any{"cost_status": "priced"})

	// Grandchild C forked from childB at tool_step: same 266 micros, 270 tokens.
	grandC, _, _ := st.ForkRun(ctx, store.ForkRunInput{
		ParentRunID: childB.ID, CheckpointID: ckptBTool.Checkpoint.ID, ForkSideEffectMode: domain.ForkSideEffectNewOperation,
	})
	spCTool := rec.Start(telemetry.SpanInput{RunID: grandC.ID, TenantID: "t1", TraceID: "tr-c", Kind: domain.SpanKindTool, StepName: "tool_step"})
	_, _ = spCTool.Finish(ctx, 0, 0, 50, nil, map[string]any{"cost_status": "priced"})
	spCSynth := rec.Start(telemetry.SpanInput{RunID: grandC.ID, TenantID: "t1", TraceID: "tr-c", Kind: domain.SpanKindLLM, StepName: "synthesize_step"})
	_, _ = spCSynth.Finish(ctx, 180, 90, 216, nil, map[string]any{"cost_status": "priced"})

	// Diff childB -> grandC MUST carry rootA's 304/430 plan prefix in AncestorPrefix/BasePrefix -> EffectiveTotal 570/700, Delta 0!
	diff, err := st.DiffRuns(ctx, childB.ID, grandC.ID)
	if err != nil {
		t.Fatal(err)
	}
	if diff.Mode != "fork_aligned" || diff.DeltaPostFork.CostMicros != 0 || diff.EffectiveTotal.CostMicros != 570 || (diff.EffectiveTotal.InputTokens+diff.EffectiveTotal.OutputTokens) != 700 {
		t.Fatalf("expected 570 micros / 700 tokens effective with 0 delta on grandchild diff, got %+v", diff)
	}

	// API checks: empty auth mode rejected, colliding fork idempotency_key returns 409, eval_exporter strips input_payload, TraceID filter works.
	if _, err := auth.ParseAuthMode(""); err == nil {
		t.Fatalf("expected empty auth mode to be rejected")
	}
	srv := api.NewServer(st)

	// Invalid task_type rejected with 400.
	badType := doAPIReq(t, srv, "POST", "/v1/runs", "t1", "operator", map[string]any{
		"task_type": "typo_task", "input_payload": map[string]any{"k": 1},
	})
	if badType.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid task_type, got %d %s", badType.Code, badType.Body.String())
	}

	// Reusing rootA's idempotency_key on ForkRun returns 409 Conflict instead of returning rootA as 200!
	clashFork := doAPIReq(t, srv, "POST", "/v1/runs/"+rootA.ID+"/fork", "t1", "operator", map[string]any{
		"checkpoint_id": ckptATool.Checkpoint.ID, "idempotency_key": "root-idem-1", "fork_side_effect_mode": "new_operation",
	})
	if clashFork.Code != http.StatusConflict {
		t.Fatalf("expected 409 on fork idempotency_key collision with root run, got %d %s", clashFork.Code, clashFork.Body.String())
	}

	// eval-export omits InputPayload for eval_exporter while keeping OutputPayload & ancestor_prefix.
	expResp := doAPIReq(t, srv, "GET", "/v1/runs/"+childB.ID+"/eval-export", "t1", "eval_exporter", nil)
	if expResp.Code != http.StatusOK {
		t.Fatalf("eval-export failed: %d %s", expResp.Code, expResp.Body.String())
	}
	if strings.Contains(expResp.Body.String(), `"InputPayload":{"`) {
		t.Fatalf("eval-export leaked InputPayload to eval_exporter: %s", expResp.Body.String())
	}
	if !strings.Contains(expResp.Body.String(), `"ancestor_prefix"`) {
		t.Fatalf("eval-export missing ancestor_prefix: %s", expResp.Body.String())
	}

	// ListRunsByTrace locates rootA even after >50 newer runs exist.
	for i := 0; i < 52; i++ {
		_, _, _ = st.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "fill", TraceID: "tr-fill", TaskType: "demo_echo"})
	}
	traceRes := doAPIReq(t, srv, "GET", "/v1/runs?trace_id=tr-root", "t1", "viewer", nil)
	if traceRes.Code != http.StatusOK || !strings.Contains(traceRes.Body.String(), rootA.ID) {
		t.Fatalf("expected trace_id query to return %s, got %d %s", rootA.ID, traceRes.Code, traceRes.Body.String())
	}
}

func TestHardening2_PermanentGateway400TransitionsRunToFailedAndSanitizesBearer(t *testing.T) {
	ctx := context.Background()
	st := memory.New(nil)
	run, _, _ := st.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th", TraceID: "tr", TaskType: "ticket_agent"})
	gw := &llm.GatewayClient{
		BaseURL: "http://gw.local",
		HTTPClient: &http.Client{
			Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusBadRequest,
					Body:       io.NopCloser(strings.NewReader(`{"error":"bad request Bearer leaked-jwt"}`)),
				}, nil
			}),
		},
	}

	pool := worker.NewPool(st, func(execCtx context.Context, workerID string, acq *store.LeaseAcquisition, _ store.RunStore) error {
		_, err := gw.ChatCompletions(execCtx, llm.ChatRequest{
			RunID: acq.Run.ID, WorkerID: workerID, FencingToken: acq.FencingToken, ModelID: "gpt-4.1",
		})
		return err
	}, worker.Config{LeaseTTL: 10 * time.Second, TaskTypes: []string{"ticket_agent"}})

	worked, err := pool.StepOnce(ctx, "w-400")
	if !worked || !errors.Is(err, domain.ErrPermanentFailure) {
		t.Fatalf("expected ErrPermanentFailure, got worked=%v err=%v", worked, err)
	}
	got, _ := st.GetRun(ctx, run.ID)
	if got.Status != domain.RunStatusFailed {
		t.Fatalf("expected permanent 400 error to transition run to failed, got %s", got.Status)
	}
	if strings.Contains(got.ErrorMessage, "Bearer ") || strings.Contains(got.ErrorMessage, "leaked-jwt") {
		t.Fatalf("bearer placeholder/secret leaked in error message: %q", got.ErrorMessage)
	}
}

func TestHardening3_InFlightKeyPreserved_CrossBoundarySiblings_FailedPreview_UsageAndExport(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	st := memory.New(clk.Now)
	rec := telemetry.NewRecorder(st, clk.Now)

	// 1. Pre-existing tool_call_started on grandchild C MUST be honored by ResolveEffectiveToolKey
	//    even if parent B / root A had different keys.
	rootA, _, err := st.CreateRun(ctx, store.CreateRunInput{
		TenantID: "t1", ThreadID: "th", TraceID: "tr-a", TaskType: "demo_echo",
	})
	if err != nil {
		t.Fatal(err)
	}
	acqA, err := st.AcquireOrTakeoverLease(ctx, "w-a", 30*time.Second, "demo_echo")
	if err != nil {
		t.Fatal(err)
	}
	ckptAPlan, err := st.CommitTransaction(ctx, store.CommitRequest{
		RunID: rootA.ID, WorkerID: "w-a", FencingToken: acqA.FencingToken,
		Checkpoint: &store.NewCheckpoint{StepName: "plan_step", StateSnapshot: json.RawMessage(`{"x":1}`)},
	})
	if err != nil {
		t.Fatal(err)
	}
	spAPlan := rec.Start(telemetry.SpanInput{RunID: rootA.ID, TenantID: "t1", TraceID: "tr-a", Kind: domain.SpanKindLLM, StepName: "plan_step"})
	_, _ = spAPlan.Finish(ctx, 320, 110, 304, nil, map[string]any{"cost_status": "priced"})
	_, _ = st.CommitTransaction(ctx, store.CommitRequest{
		RunID: rootA.ID, WorkerID: "w-a", FencingToken: acqA.FencingToken,
		Events: []store.NewEvent{{EventType: domain.EventLLMCallCompleted, StepName: "plan_step", Payload: json.RawMessage(`{"input_tokens":320,"output_tokens":110}`)}},
	})
	ckptATool, err := st.CommitTransaction(ctx, store.CommitRequest{
		RunID: rootA.ID, WorkerID: "w-a", FencingToken: acqA.FencingToken,
		Checkpoint: &store.NewCheckpoint{StepName: "tool_step", StateSnapshot: json.RawMessage(`{"x":1}`)},
	})
	if err != nil {
		t.Fatal(err)
	}

	childB, _, err := st.ForkRun(ctx, store.ForkRunInput{
		ParentRunID: rootA.ID, CheckpointID: ckptATool.Checkpoint.ID, ForkSideEffectMode: domain.ForkSideEffectNewOperation,
	})
	if err != nil {
		t.Fatal(err)
	}
	acqB, err := st.AcquireOrTakeoverLease(ctx, "w-b", 30*time.Second, "demo_echo")
	if err != nil {
		t.Fatal(err)
	}
	ckptBTool, err := st.CommitTransaction(ctx, store.CommitRequest{
		RunID: childB.ID, WorkerID: "w-b", FencingToken: acqB.FencingToken,
		Checkpoint: &store.NewCheckpoint{StepName: "tool_step", StateSnapshot: json.RawMessage(`{"x":1}`)},
	})
	if err != nil {
		t.Fatal(err)
	}

	grandC, _, _ := st.ForkRun(ctx, store.ForkRunInput{
		ParentRunID: childB.ID, CheckpointID: ckptBTool.Checkpoint.ID, ForkSideEffectMode: domain.ForkSideEffectContinueSameOperation,
	})
	acqC, _ := st.AcquireOrTakeoverLease(ctx, "w-c", 30*time.Second, "demo_echo")
	if _, err := st.ClaimOrLoadToolCall(ctx, store.ClaimToolCallRequest{
		RunID: grandC.ID, WorkerID: "w-c", FencingToken: acqC.FencingToken,
		StepName: "tool_step", ToolName: "echo_tool", Capability: domain.ToolCapabilityIdempotent,
		IdempotencyKey: "persisted-in-flight-b-key", Payload: json.RawMessage(`{}`),
	}); err != nil {
		t.Fatal(err)
	}
	if key, kErr := store.ResolveEffectiveToolKey(ctx, st, grandC, "tool_step"); kErr != nil || key != "persisted-in-flight-b-key" {
		t.Fatalf("expected persisted in-flight tool key, got %q err=%v", key, kErr)
	}

	// 2. Cross-boundary siblings: sibPlan forked at plan_step (570/700) vs sibTool forked at tool_step (266/270 + 304/430 ancestor).
	sibPlan, _, _ := st.ForkRun(ctx, store.ForkRunInput{
		ParentRunID: rootA.ID, CheckpointID: ckptAPlan.Checkpoint.ID, ForkSideEffectMode: domain.ForkSideEffectNewOperation,
		ModelID: "gpt-4.1-mini", PromptVersion: "v1",
	})
	_, _ = rec.Start(telemetry.SpanInput{RunID: sibPlan.ID, TenantID: "t1", TraceID: "tr-sp", Kind: domain.SpanKindLLM, StepName: "plan_step"}).Finish(ctx, 320, 110, 304, nil, map[string]any{"cost_status": "priced"})
	_, _ = rec.Start(telemetry.SpanInput{RunID: sibPlan.ID, TenantID: "t1", TraceID: "tr-sp", Kind: domain.SpanKindTool, StepName: "tool_step"}).Finish(ctx, 0, 0, 50, nil, map[string]any{"cost_status": "priced"})
	_, _ = rec.Start(telemetry.SpanInput{RunID: sibPlan.ID, TenantID: "t1", TraceID: "tr-sp", Kind: domain.SpanKindLLM, StepName: "synthesize_step"}).Finish(ctx, 180, 90, 216, nil, map[string]any{"cost_status": "priced"})

	sibTool, _, _ := st.ForkRun(ctx, store.ForkRunInput{
		ParentRunID: rootA.ID, CheckpointID: ckptATool.Checkpoint.ID, ForkSideEffectMode: domain.ForkSideEffectNewOperation,
		ModelID: "gpt-4.1-mini", PromptVersion: "v1",
	})
	_, _ = rec.Start(telemetry.SpanInput{RunID: sibTool.ID, TenantID: "t1", TraceID: "tr-st", Kind: domain.SpanKindTool, StepName: "tool_step"}).Finish(ctx, 0, 0, 50, nil, map[string]any{"cost_status": "priced"})
	_, _ = rec.Start(telemetry.SpanInput{RunID: sibTool.ID, TenantID: "t1", TraceID: "tr-st", Kind: domain.SpanKindLLM, StepName: "synthesize_step"}).Finish(ctx, 180, 90, 216, nil, map[string]any{"cost_status": "priced"})

	dFwd, err := st.DiffRuns(ctx, sibPlan.ID, sibTool.ID)
	if err != nil {
		t.Fatal(err)
	}
	dRev, err := st.DiffRuns(ctx, sibTool.ID, sibPlan.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range []store.RunDiffResult{dFwd, dRev} {
		if d.Mode != "fork_aligned" || d.DeltaPostFork.CostMicros != 0 || d.EffectiveTotal.CostMicros != 570 || (d.EffectiveTotal.InputTokens+d.EffectiveTotal.OutputTokens) != 700 {
			t.Fatalf("cross-boundary sibling diff mismatch: %+v", d)
		}
	}

	// 3. ForkRun with same idempotency_key across different parent or mutated model_id returns 409 Conflict.
	_, _, err = st.ForkRun(ctx, store.ForkRunInput{
		ParentRunID: rootA.ID, CheckpointID: ckptATool.Checkpoint.ID, IdempotencyKey: "fork-conflict-1", ModelID: "gpt-4.1-mini",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.ForkRun(ctx, store.ForkRunInput{
		ParentRunID: childB.ID, CheckpointID: ckptBTool.Checkpoint.ID, IdempotencyKey: "fork-conflict-1", ModelID: "gpt-4.1-mini",
	}); !errors.Is(err, domain.ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict on cross-parent key reuse, got %v", err)
	}
	if _, _, err := st.ForkRun(ctx, store.ForkRunInput{
		ParentRunID: rootA.ID, CheckpointID: ckptATool.Checkpoint.ID, IdempotencyKey: "fork-conflict-1", ModelID: "gpt-4.1",
	}); !errors.Is(err, domain.ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict on mutated model_id, got %v", err)
	}

	// 4. Failed parent fork preview from plan_step predicts upcoming tool_step execution.
	failedStatus := domain.RunStatusFailed
	_, _ = st.CommitTransaction(ctx, store.CommitRequest{
		RunID: rootA.ID, WorkerID: "w-a", FencingToken: acqA.FencingToken, NextStatus: &failedStatus, ErrorMessage: "boom",
	})
	prev, err := st.ForkPreview(ctx, rootA.ID, ckptAPlan.Checkpoint.ID)
	if err != nil || len(prev.ReexecutedSideEffectSteps) != 1 || !prev.ReexecutedSideEffectSteps[0].Predicted {
		t.Fatalf("expected failed parent fork preview to predict tool_step, got %+v err=%v", prev, err)
	}

	// 5. Missing gateway usage sets cost_status="unknown_usage" and persists content in EventLLMCallCompleted.
	runUsage, _, _ := st.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th-u", TraceID: "tr-u"})
	gwNoUsage := &llm.GatewayClient{
		BaseURL: "http://gw.local", PricingTable: llm.DefaultPricingTable(), Recorder: rec, Store: st,
		HTTPClient: &http.Client{
			Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(strings.NewReader(`{"choices":[{"message":{"role":"assistant","content":"{\"ticket_id\":\"VENDOR-99\"}"}}]}`)),
				}, nil
			}),
		},
	}
	acqU, _ := st.AcquireOrTakeoverLease(ctx, "w-u", 30*time.Second)
	for acqU.Run.ID != runUsage.ID {
		acqU, _ = st.AcquireOrTakeoverLease(ctx, "w-u", 30*time.Second)
	}
	respU, err := gwNoUsage.ChatCompletions(ctx, llm.ChatRequest{
		RunID: runUsage.ID, TenantID: "t1", TraceID: "tr-u", WorkerID: "w-u", FencingToken: acqU.FencingToken,
		StepName: "synthesize_step", ModelID: "gpt-4.1-mini", PricingVersion: "2026-12",
	})
	if err != nil || respU.CostKnown {
		t.Fatalf("expected CostKnown=false when usage omitted, got %+v err=%v", respU, err)
	}
	uSpans, _ := st.ListSpans(ctx, runUsage.ID)
	if len(uSpans) != 1 || !strings.Contains(string(uSpans[0].Attributes), `"cost_status":"unknown_usage"`) {
		t.Fatalf("expected unknown_usage span attribute, got %+v", uSpans)
	}
	uEvs, _ := st.ListEvents(ctx, runUsage.ID)
	if len(uEvs) < 2 || !strings.Contains(string(uEvs[len(uEvs)-1].Payload), "VENDOR-99") {
		t.Fatalf("expected llm_call_completed to persist content for recovery, got %+v", uEvs)
	}
}

type failingListEventsStore struct {
	store.RunStore
	failRunID string
}

func (f failingListEventsStore) ListEvents(ctx context.Context, runID string) ([]domain.Event, error) {
	if runID == f.failRunID {
		return nil, errors.New("injected list events failure")
	}
	return f.RunStore.ListEvents(ctx, runID)
}

func TestHardening4_ConflictingKeysAmbiguity_MultiHopLCA_MissingSpans_IdemPayloadAndViewerContent(t *testing.T) {
	ctx := context.Background()
	st := memory.New(nil)

	// 1. Run with conflicting started(B), started(A), completed(A) must resolve to confirmed A
	//    across BOTH ForkRun (_inherited_tool_keys) and ResolveEffectiveToolKey.
	parentC, _, _ := st.CreateRun(ctx, store.CreateRunInput{
		TenantID: "t1", ThreadID: "th", TraceID: "tr-c", TaskType: "demo_echo",
		IdempotencyKey: "c-root-idem", InputPayload: json.RawMessage(`{"order_id":301}`), PricingVersion: "2026-12",
	})
	acqC, _ := st.AcquireOrTakeoverLease(ctx, "w-c", 30*time.Second, "demo_echo")
	ckptC, _ := st.CommitTransaction(ctx, store.CommitRequest{
		RunID: parentC.ID, WorkerID: "w-c", FencingToken: acqC.FencingToken,
		Checkpoint: &store.NewCheckpoint{StepName: "tool_step", StateSnapshot: parentC.InputPayload},
	})
	_, _ = st.CommitTransaction(ctx, store.CommitRequest{
		RunID: parentC.ID, WorkerID: "w-c", FencingToken: acqC.FencingToken,
		Events: []store.NewEvent{
			{EventType: domain.EventToolCallStarted, StepName: "tool_step", IdempotencyKey: "key-B", Payload: json.RawMessage(`{"tool_name":"echo_tool"}`)},
			{EventType: domain.EventToolCallStarted, StepName: "tool_step", IdempotencyKey: "key-A", Payload: json.RawMessage(`{"tool_name":"echo_tool"}`)},
			{EventType: domain.EventToolCallCompleted, StepName: "tool_step", IdempotencyKey: "key-A", Payload: json.RawMessage(`{"receipt":{"ticket_id":"T-A"}}`)},
		},
	})
	forkD, _, err := st.ForkRun(ctx, store.ForkRunInput{
		ParentRunID: parentC.ID, CheckpointID: ckptC.Checkpoint.ID, ForkSideEffectMode: domain.ForkSideEffectContinueSameOperation,
	})
	if err != nil {
		t.Fatal(err)
	}
	if inh := store.ExtractInheritedToolKeys(forkD.ForkOverrides)["tool_step"]; inh != "key-A" {
		t.Fatalf("expected forkD inherited key key-A, got %q", inh)
	}
	if eff, err := store.ResolveEffectiveToolKey(ctx, st, forkD, "tool_step"); err != nil || eff != "key-A" {
		t.Fatalf("expected forkD effective key key-A, got %q err=%v", eff, err)
	}

	// 2. Unconfirmed ambiguous started keys (started(B), started(C), 0 completed) fail loudly with ErrAmbiguousToolKey.
	ambigRun, _, _ := st.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th", TraceID: "tr-amb", TaskType: "demo_echo"})
	acqAmb, _ := st.AcquireOrTakeoverLease(ctx, "w-amb", 30*time.Second, "demo_echo")
	for acqAmb.Run.ID != ambigRun.ID {
		acqAmb, _ = st.AcquireOrTakeoverLease(ctx, "w-amb", 30*time.Second, "demo_echo")
	}
	ckAmb, _ := st.CommitTransaction(ctx, store.CommitRequest{
		RunID: ambigRun.ID, WorkerID: "w-amb", FencingToken: acqAmb.FencingToken,
		Checkpoint: &store.NewCheckpoint{StepName: "tool_step", StateSnapshot: json.RawMessage(`{}`)},
	})
	_, _ = st.CommitTransaction(ctx, store.CommitRequest{
		RunID: ambigRun.ID, WorkerID: "w-amb", FencingToken: acqAmb.FencingToken,
		Events: []store.NewEvent{
			{EventType: domain.EventToolCallStarted, StepName: "tool_step", IdempotencyKey: "amb-B", Payload: json.RawMessage(`{}`)},
			{EventType: domain.EventToolCallStarted, StepName: "tool_step", IdempotencyKey: "amb-C", Payload: json.RawMessage(`{}`)},
		},
	})
	if _, err := store.ResolveEffectiveToolKey(ctx, st, ambigRun, "tool_step"); !errors.Is(err, domain.ErrAmbiguousToolKey) {
		t.Fatalf("expected ErrAmbiguousToolKey on ambiguous run, got %v", err)
	}
	if _, _, err := st.ForkRun(ctx, store.ForkRunInput{
		ParentRunID: ambigRun.ID, CheckpointID: ckAmb.Checkpoint.ID, ForkSideEffectMode: domain.ForkSideEffectContinueSameOperation,
	}); !errors.Is(err, domain.ErrAmbiguousToolKey) {
		t.Fatalf("expected ForkRun(continue_same_operation) on ambiguous parent to return ErrAmbiguousToolKey, got %v", err)
	}

	// 3. Transient ListEvents error on ResolveEffectiveToolKey does NOT fall back to parent key.
	if _, err := store.ResolveEffectiveToolKey(ctx, failingListEventsStore{RunStore: st, failRunID: forkD.ID}, forkD, "tool_step"); err == nil {
		t.Fatal("expected ResolveEffectiveToolKey to propagate ListEvents error instead of falling back")
	}

	// 4. CreateRun with same idempotency_key + mutated InputPayload or PricingVersion fails with ErrIdempotencyConflict.
	if _, _, err := st.CreateRun(ctx, store.CreateRunInput{
		TenantID: "t1", ThreadID: "th", TraceID: "tr-c2", TaskType: "demo_echo",
		IdempotencyKey: "c-root-idem", InputPayload: json.RawMessage(`{"order_id":302}`), PricingVersion: "2026-12",
	}); !errors.Is(err, domain.ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict when input_payload mutates, got %v", err)
	}
	if _, _, err := st.CreateRun(ctx, store.CreateRunInput{
		TenantID: "t1", ThreadID: "th", TraceID: "tr-c3", TaskType: "demo_echo",
		IdempotencyKey: "c-root-idem", InputPayload: json.RawMessage(`{"order_id":301}`), PricingVersion: "2026-11",
	}); !errors.Is(err, domain.ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict when pricing_version mutates, got %v", err)
	}

	// 5. Multi-hop root -> grandchild AND grandchild -> root AND cross-parent LCA cousins all align at 570/700 delta 0.
	stLineage := memory.New(nil)
	recLineage := telemetry.NewRecorder(stLineage, newFakeClock().Now)
	mustAcquireID := func(targetID, wid string) *store.LeaseAcquisition {
		t.Helper()
		for i := 0; i < 16; i++ {
			acq, err := stLineage.AcquireOrTakeoverLease(ctx, wid, 30*time.Second, "demo_echo")
			if err != nil {
				t.Fatalf("acquire failed waiting for %s: %v", targetID, err)
			}
			if acq.Run.ID == targetID {
				return acq
			}
		}
		t.Fatalf("did not acquire target run %s", targetID)
		return nil
	}

	rootA, _, _ := stLineage.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th", TraceID: "tr-ga", TaskType: "demo_echo"})
	acqA := mustAcquireID(rootA.ID, "w-ga")
	_, _ = recLineage.Start(telemetry.SpanInput{RunID: rootA.ID, TenantID: "t1", TraceID: "tr-ga", Kind: domain.SpanKindLLM, StepName: "plan_step"}).Finish(ctx, 320, 110, 304, nil, map[string]any{"cost_status": "priced"})
	ckATool, _ := stLineage.CommitTransaction(ctx, store.CommitRequest{
		RunID: rootA.ID, WorkerID: "w-ga", FencingToken: acqA.FencingToken,
		Checkpoint: &store.NewCheckpoint{StepName: "tool_step", StateSnapshot: json.RawMessage(`{}`)},
	})
	_, _ = recLineage.Start(telemetry.SpanInput{RunID: rootA.ID, TenantID: "t1", TraceID: "tr-ga", Kind: domain.SpanKindTool, StepName: "tool_step"}).Finish(ctx, 0, 0, 50, nil, map[string]any{"cost_status": "priced"})
	_, _ = recLineage.Start(telemetry.SpanInput{RunID: rootA.ID, TenantID: "t1", TraceID: "tr-ga", Kind: domain.SpanKindLLM, StepName: "synthesize_step"}).Finish(ctx, 180, 90, 216, nil, map[string]any{"cost_status": "priced"})

	b1, _, _ := stLineage.ForkRun(ctx, store.ForkRunInput{ParentRunID: rootA.ID, CheckpointID: ckATool.Checkpoint.ID})
	acqB1 := mustAcquireID(b1.ID, "w-b1")
	ckB1Tool, _ := stLineage.CommitTransaction(ctx, store.CommitRequest{
		RunID: b1.ID, WorkerID: "w-b1", FencingToken: acqB1.FencingToken,
		Checkpoint: &store.NewCheckpoint{StepName: "tool_step", StateSnapshot: json.RawMessage(`{}`)},
	})
	c1, _, _ := stLineage.ForkRun(ctx, store.ForkRunInput{ParentRunID: b1.ID, CheckpointID: ckB1Tool.Checkpoint.ID})
	acqC1 := mustAcquireID(c1.ID, "w-c1")
	_, _ = recLineage.Start(telemetry.SpanInput{RunID: c1.ID, TenantID: "t1", TraceID: "tr-c1", Kind: domain.SpanKindTool, StepName: "tool_step"}).Finish(ctx, 0, 0, 50, nil, map[string]any{"cost_status": "priced"})
	_, _ = recLineage.Start(telemetry.SpanInput{RunID: c1.ID, TenantID: "t1", TraceID: "tr-c1", Kind: domain.SpanKindLLM, StepName: "synthesize_step"}).Finish(ctx, 180, 90, 216, nil, map[string]any{"cost_status": "priced"})

	b2, _, _ := stLineage.ForkRun(ctx, store.ForkRunInput{ParentRunID: rootA.ID, CheckpointID: ckATool.Checkpoint.ID})
	acqB2 := mustAcquireID(b2.ID, "w-b2")
	ckB2Tool, _ := stLineage.CommitTransaction(ctx, store.CommitRequest{
		RunID: b2.ID, WorkerID: "w-b2", FencingToken: acqB2.FencingToken,
		Checkpoint: &store.NewCheckpoint{StepName: "tool_step", StateSnapshot: json.RawMessage(`{}`)},
	})
	c2, _, _ := stLineage.ForkRun(ctx, store.ForkRunInput{ParentRunID: b2.ID, CheckpointID: ckB2Tool.Checkpoint.ID})
	_ = mustAcquireID(c2.ID, "w-c2")
	_, _ = recLineage.Start(telemetry.SpanInput{RunID: c2.ID, TenantID: "t1", TraceID: "tr-c2", Kind: domain.SpanKindTool, StepName: "tool_step"}).Finish(ctx, 0, 0, 50, nil, map[string]any{"cost_status": "priced"})
	_, _ = recLineage.Start(telemetry.SpanInput{RunID: c2.ID, TenantID: "t1", TraceID: "tr-c2", Kind: domain.SpanKindLLM, StepName: "synthesize_step"}).Finish(ctx, 180, 90, 216, nil, map[string]any{"cost_status": "priced"})

	for _, pair := range [][2]string{{rootA.ID, c1.ID}, {c1.ID, rootA.ID}, {c1.ID, c2.ID}} {
		d, dErr := stLineage.DiffRuns(ctx, pair[0], pair[1])
		if dErr != nil {
			t.Fatal(dErr)
		}
		if d.Mode != "fork_aligned" || d.DeltaPostFork.CostMicros != 0 || d.EffectiveTotal.CostMicros != 570 || (d.EffectiveTotal.InputTokens+d.EffectiveTotal.OutputTokens) != 700 {
			t.Fatalf("multi-hop/LCA diff failed for %v: %+v", pair, d)
		}
	}

	// 6. Missing LLM span when llm_call_completed event exists sets PricingStatus="incomplete_spans".
	_, _ = stLineage.CommitTransaction(ctx, store.CommitRequest{
		RunID: c1.ID, WorkerID: "w-c1", FencingToken: acqC1.FencingToken,
		Events: []store.NewEvent{
			{EventType: domain.EventLLMCallCompleted, StepName: "plan_step", Payload: json.RawMessage(`{"content":"secret-plan"}`)},
			{EventType: domain.EventLLMCallCompleted, StepName: "synthesize_step", Payload: json.RawMessage(`{"content":"ok"}`)},
		},
	})
	dInc, err := stLineage.DiffRuns(ctx, rootA.ID, c1.ID)
	if err != nil {
		t.Fatal(err)
	}
	if dInc.PricingStatus != "incomplete_spans" {
		t.Fatalf("expected incomplete_spans when llm_call_completed exceeds llm spans, got %q", dInc.PricingStatus)
	}

	// 7. ProjectEventsForRole hides EventLLMCallCompleted content from viewer without ActionViewCheckpoints.
	c1Evs, _ := stLineage.ListEvents(ctx, c1.ID)
	viewerEvs := auth.ProjectEventsForRole(c1Evs, domain.Principal{TenantID: "t1", Role: domain.RoleViewer, Subject: "v"}, "t1")
	for _, ev := range viewerEvs {
		if ev.EventType == domain.EventLLMCallCompleted && strings.Contains(string(ev.Payload), "secret-plan") {
			t.Fatalf("expected viewer event projection to strip LLM content, got %s", string(ev.Payload))
		}
	}
}

func TestHardening5_ADR0015_ErrorSpanMasking_StepBoundary_AndNestedAmbiguityFork(t *testing.T) {
	ctx := context.Background()
	st := memory.New(nil)
	rec := telemetry.NewRecorder(st, newFakeClock().Now)

	// 1. P1: Error Span on plan_step + ok Span missing for EventLLMCallCompleted(plan_step) -> incomplete_spans!
	rErr, _, _ := st.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th", TraceID: "tr-e", TaskType: "ticket_agent"})
	acqE, _ := st.AcquireOrTakeoverLease(ctx, "w-e", 30*time.Second, "ticket_agent")
	_ = st.RecordSpan(ctx, domain.Span{
		RunID: rErr.ID, TenantID: "t1", TraceID: "tr-e", SpanID: "sp-err", Name: "gen_ai.chat",
		SpanKind: domain.SpanKindLLM, StepName: "plan_step", Status: domain.SpanStatusError, CostMicros: 0,
	})
	_, _ = st.CommitTransaction(ctx, store.CommitRequest{
		RunID: rErr.ID, WorkerID: "w-e", FencingToken: acqE.FencingToken,
		Events: []store.NewEvent{
			{EventType: domain.EventLLMCallCompleted, StepName: "plan_step", Payload: json.RawMessage(`{"input_tokens":320,"output_tokens":110,"cost_micros":304,"content":"plan"}`)},
			{EventType: domain.EventLLMCallCompleted, StepName: "synthesize_step", Payload: json.RawMessage(`{"input_tokens":180,"output_tokens":90,"cost_micros":216,"content":"synth"}`)},
		},
	})
	_, _ = rec.Start(telemetry.SpanInput{RunID: rErr.ID, TenantID: "t1", TraceID: "tr-e", Kind: domain.SpanKindLLM, StepName: "synthesize_step"}).Finish(ctx, 180, 90, 216, nil, map[string]any{"cost_status": "priced"})

	dSelf, err := st.DiffRuns(ctx, rErr.ID, rErr.ID)
	if err != nil {
		t.Fatal(err)
	}
	if dSelf.PricingStatus != "incomplete_spans" {
		t.Fatalf("expected error Span not to mask missing ok plan_step Span -> incomplete_spans, got %q", dSelf.PricingStatus)
	}

	// 2. P2-D case 1: Child forked BEFORE plan_step (seq 1) from rErr (which lacks plan/synth ok spans after fork) -> complete!
	ckBeforePlan, _ := st.CommitTransaction(ctx, store.CommitRequest{
		RunID: rErr.ID, WorkerID: "w-e", FencingToken: acqE.FencingToken,
		Checkpoint: &store.NewCheckpoint{StepName: "plan_step", StateSnapshot: json.RawMessage(`{}`)},
	})
	// Force CoveredEventSeq to 1 (pre-plan boundary) to mirror real checkpoint taken before plan_step events.
	_ = ckBeforePlan
	stBoundary := memory.New(nil)
	recB := telemetry.NewRecorder(stBoundary, newFakeClock().Now)
	pRun, _, _ := stBoundary.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th", TraceID: "tr-b", TaskType: "demo_echo"})
	acqP, _ := stBoundary.AcquireOrTakeoverLease(ctx, "w-p", 30*time.Second, "demo_echo")
	ckPPlan, _ := stBoundary.CommitTransaction(ctx, store.CommitRequest{
		RunID: pRun.ID, WorkerID: "w-p", FencingToken: acqP.FencingToken,
		Checkpoint: &store.NewCheckpoint{StepName: "plan_step", StateSnapshot: json.RawMessage(`{}`)},
	})
	_, _ = stBoundary.CommitTransaction(ctx, store.CommitRequest{
		RunID: pRun.ID, WorkerID: "w-p", FencingToken: acqP.FencingToken,
		Events: []store.NewEvent{
			{EventType: domain.EventLLMCallCompleted, StepName: "plan_step", Payload: json.RawMessage(`{"content":"p"}`)},
			{EventType: domain.EventLLMCallCompleted, StepName: "synthesize_step", Payload: json.RawMessage(`{"content":"s"}`)},
		},
	})
	_, _ = recB.Start(telemetry.SpanInput{RunID: pRun.ID, TenantID: "t1", TraceID: "tr-b", Kind: domain.SpanKindLLM, StepName: "plan_step"}).Finish(ctx, 320, 110, 304, nil, map[string]any{"cost_status": "priced"})
	// Notice pRun is missing synthesize_step ok Span! Now fork child BEFORE plan_step and give child complete 570/700 spans!
	cClean, _, _ := stBoundary.ForkRun(ctx, store.ForkRunInput{ParentRunID: pRun.ID, CheckpointID: ckPPlan.Checkpoint.ID})
	acqCClean, _ := stBoundary.AcquireOrTakeoverLease(ctx, "w-cc", 30*time.Second, "demo_echo")
	for acqCClean.Run.ID != cClean.ID {
		acqCClean, _ = stBoundary.AcquireOrTakeoverLease(ctx, "w-cc", 30*time.Second, "demo_echo")
	}
	_, _ = stBoundary.CommitTransaction(ctx, store.CommitRequest{
		RunID: cClean.ID, WorkerID: "w-cc", FencingToken: acqCClean.FencingToken,
		Events: []store.NewEvent{
			{EventType: domain.EventLLMCallCompleted, StepName: "plan_step", Payload: json.RawMessage(`{"content":"p"}`)},
			{EventType: domain.EventToolCallStarted, StepName: "tool_step", IdempotencyKey: "k-clean"},
			{EventType: domain.EventToolCallCompleted, StepName: "tool_step", IdempotencyKey: "k-clean"},
			{EventType: domain.EventLLMCallCompleted, StepName: "synthesize_step", Payload: json.RawMessage(`{"content":"s"}`)},
		},
	})
	_, _ = recB.Start(telemetry.SpanInput{RunID: cClean.ID, TenantID: "t1", TraceID: "tr-c", Kind: domain.SpanKindLLM, StepName: "plan_step"}).Finish(ctx, 320, 110, 304, nil, map[string]any{"cost_status": "priced"})
	_, _ = recB.Start(telemetry.SpanInput{RunID: cClean.ID, TenantID: "t1", TraceID: "tr-c", Kind: domain.SpanKindTool, StepName: "tool_step"}).Finish(ctx, 0, 0, 50, nil, map[string]any{"cost_status": "priced"})
	_, _ = recB.Start(telemetry.SpanInput{RunID: cClean.ID, TenantID: "t1", TraceID: "tr-c", Kind: domain.SpanKindLLM, StepName: "synthesize_step"}).Finish(ctx, 180, 90, 216, nil, map[string]any{"cost_status": "priced"})
	cCleanSpans, _ := stBoundary.ListSpans(ctx, cClean.ID)
	_, cCleanInc, lErr := store.ComputeExportLineageChain(ctx, stBoundary, cClean, cCleanSpans)
	if lErr != nil || cCleanInc {
		t.Fatalf("expected child with 0 reused spans from pRun to report complete (inc=false), got inc=%v err=%v", cCleanInc, lErr)
	}

	// 3. P2: Nested child of ambiguous ancestor must ALSO fail ForkRun(continue_same_operation) with ErrAmbiguousToolKey!
	ambRoot, _, _ := st.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th-a", TraceID: "tr-a", TaskType: "demo_echo"})
	acqAmb, _ := st.AcquireOrTakeoverLease(ctx, "w-a", 30*time.Second, "demo_echo")
	for acqAmb.Run.ID != ambRoot.ID {
		acqAmb, _ = st.AcquireOrTakeoverLease(ctx, "w-a", 30*time.Second, "demo_echo")
	}
	ckAmbTool, _ := st.CommitTransaction(ctx, store.CommitRequest{
		RunID: ambRoot.ID, WorkerID: "w-a", FencingToken: acqAmb.FencingToken,
		Checkpoint: &store.NewCheckpoint{StepName: "tool_step", StateSnapshot: json.RawMessage(`{}`)},
	})
	// Child created with new_operation before root emitted ambiguous keys, or legacy child without own tools:
	legacyChild, _, _ := st.ForkRun(ctx, store.ForkRunInput{
		ParentRunID: ambRoot.ID, CheckpointID: ckAmbTool.Checkpoint.ID, ForkSideEffectMode: domain.ForkSideEffectContinueSameOperation,
	})
	acqLC, _ := st.AcquireOrTakeoverLease(ctx, "w-lc", 30*time.Second, "demo_echo")
	for acqLC.Run.ID != legacyChild.ID {
		acqLC, _ = st.AcquireOrTakeoverLease(ctx, "w-lc", 30*time.Second, "demo_echo")
	}
	ckChildTool, _ := st.CommitTransaction(ctx, store.CommitRequest{
		RunID: legacyChild.ID, WorkerID: "w-lc", FencingToken: acqLC.FencingToken,
		Checkpoint: &store.NewCheckpoint{StepName: "tool_step", StateSnapshot: json.RawMessage(`{}`)},
	})
	// Now root acquires conflicting keys [A, B]!
	_, _ = st.CommitTransaction(ctx, store.CommitRequest{
		RunID: ambRoot.ID, WorkerID: "w-a", FencingToken: acqAmb.FencingToken,
		Events: []store.NewEvent{
			{EventType: domain.EventToolCallCompleted, StepName: "tool_step", IdempotencyKey: "k-A"},
			{EventType: domain.EventToolCallCompleted, StepName: "tool_step", IdempotencyKey: "k-B"},
		},
	})
	if _, _, fErr := st.ForkRun(ctx, store.ForkRunInput{
		ParentRunID: legacyChild.ID, CheckpointID: ckChildTool.Checkpoint.ID, ForkSideEffectMode: domain.ForkSideEffectContinueSameOperation,
	}); !errors.Is(fErr, domain.ErrAmbiguousToolKey) {
		t.Fatalf("expected nested continue_same_operation fork on ambiguous ancestor to fail with ErrAmbiguousToolKey, got %v", fErr)
	}
}

type failOnEventTypeStore struct {
	store.RunStore
	failEventType domain.EventType
	failOnce      bool
	mu            sync.Mutex
}

func (f *failOnEventTypeStore) CommitTransaction(ctx context.Context, req store.CommitRequest) (*store.CommitResult, error) {
	for _, ev := range req.Events {
		if ev.EventType == f.failEventType {
			f.mu.Lock()
			shouldFail := !f.failOnce
			f.failOnce = true
			f.mu.Unlock()
			if shouldFail {
				return nil, errors.New("injected event commit failure")
			}
		}
	}
	return f.RunStore.CommitTransaction(ctx, req)
}

func TestHardening6_ADR0016_WorkUnitIdempotency_LostEvent_AndChainAmbiguity(t *testing.T) {
	ctx := context.Background()
	st := memory.New(newFakeClock().Now)
	rec := telemetry.NewRecorder(st, newFakeClock().Now)

	// 1. P1-A: Deterministic SpanID deduplicates delayed original vs recovery backfill.
	runA, _, _ := st.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th1", TraceID: "tr1"})
	sid := telemetry.DeterministicSpanID("tool:" + runA.ID + ":tool_step:k1")
	_, _ = rec.Start(telemetry.SpanInput{RunID: runA.ID, TenantID: "t1", TraceID: "tr1", SpanID: sid, Kind: domain.SpanKindTool, StepName: "tool_step"}).Finish(ctx, 0, 0, 50, nil, map[string]any{"work_key": "wk1"})
	_, _ = rec.Start(telemetry.SpanInput{RunID: runA.ID, TenantID: "t1", TraceID: "tr1", SpanID: sid, Kind: domain.SpanKindTool, StepName: "tool_step"}).Finish(ctx, 0, 0, 50, nil, map[string]any{"work_key": "wk1"})
	spansA, _ := st.ListSpans(ctx, runA.ID)
	if len(spansA) != 1 {
		t.Fatalf("expected deterministic span_id dedupe to keep 1 span, got %d", len(spansA))
	}

	// 2. P1-B: When EventLLMCallCompleted commit fails after gateway HTTP 200 (even with cancelled ctx),
	// GatewayClient still records the incurred usage span; second attempt records its own distinct span.
	rt := roundTripFunc(func(_ *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"choices":[{"message":{"role":"assistant","content":"PLAN_OK"}}],"usage":{"prompt_tokens":320,"completion_tokens":110}}`)),
		}, nil
	})

	runB, _, _ := st.CreateRun(ctx, store.CreateRunInput{
		TenantID: "t1", ThreadID: "th2", TraceID: "tr2", TaskType: "ticket_agent",
		ModelID: "gpt-4.1-mini", PromptVersion: "v1", PricingVersion: "2026-12",
	})
	acqB1, _ := st.AcquireOrTakeoverLease(ctx, "w-b1", 10*time.Second, "ticket_agent")
	for acqB1.Run.ID != runB.ID {
		acqB1, _ = st.AcquireOrTakeoverLease(ctx, "w-b1", 10*time.Second, "ticket_agent")
	}
	failOnceSt := &failOnEventTypeStore{RunStore: st, failEventType: domain.EventLLMCallCompleted}
	gwClient := &llm.GatewayClient{
		BaseURL: "http://gateway.local", PricingTable: llm.DefaultPricingTable(),
		HTTPClient: &http.Client{Transport: rt},
		Store:      failOnceSt, Recorder: telemetry.NewRecorder(st, newFakeClock().Now), LeaseTTL: 10 * time.Second,
	}
	if _, err := gwClient.ChatCompletions(ctx, llm.ChatRequest{
		RunID: runB.ID, TenantID: "t1", TraceID: "tr2", WorkerID: "w-b1", FencingToken: acqB1.FencingToken,
		StepName: "plan_step", ModelID: "gpt-4.1-mini", PromptVersion: "v1", PricingVersion: "2026-12",
		Messages: []llm.ChatMessage{{Role: "user", Content: "hi"}},
	}); err == nil {
		t.Fatal("expected injected llm_call_completed commit error")
	}
	if _, err := gwClient.ChatCompletions(ctx, llm.ChatRequest{
		RunID: runB.ID, TenantID: "t1", TraceID: "tr2", WorkerID: "w-b1", FencingToken: acqB1.FencingToken,
		StepName: "plan_step", ModelID: "gpt-4.1-mini", PromptVersion: "v1", PricingVersion: "2026-12",
		Messages: []llm.ChatMessage{{Role: "user", Content: "hi"}},
	}); err != nil {
		t.Fatalf("second attempt failed: %v", err)
	}
	diffB, diffErr := store.ComputeRunDiffFromStore(ctx, st, runB.ID, runB.ID)
	if diffErr != nil {
		t.Fatalf("ComputeRunDiffFromStore failed: %v", diffErr)
	}
	if diffB.EffectiveTotal.CostMicros != 608 || diffB.EffectiveTotal.InputTokens != 640 || diffB.EffectiveTotal.OutputTokens != 220 {
		t.Fatalf("expected 2x HTTP 200 calls (608 micros, 640/220 tokens), got %+v", diffB.EffectiveTotal)
	}

	// 3. P2: Middle child with local tool_call_started/completed STILL gets 409 when grandparent is ambiguous!
	ambG, _, _ := st.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th3", TraceID: "tr3", TaskType: "demo_echo"})
	acqG, _ := st.AcquireOrTakeoverLease(ctx, "w-g", 10*time.Second, "demo_echo")
	for acqG.Run.ID != ambG.ID {
		acqG, _ = st.AcquireOrTakeoverLease(ctx, "w-g", 10*time.Second, "demo_echo")
	}
	ckG, _ := st.CommitTransaction(ctx, store.CommitRequest{
		RunID: ambG.ID, WorkerID: "w-g", FencingToken: acqG.FencingToken,
		Checkpoint: &store.NewCheckpoint{StepName: "tool_step", StateSnapshot: json.RawMessage(`{}`)},
	})
	midC, _, _ := st.ForkRun(ctx, store.ForkRunInput{
		ParentRunID: ambG.ID, CheckpointID: ckG.Checkpoint.ID, ForkSideEffectMode: domain.ForkSideEffectContinueSameOperation,
	})
	acqMid, _ := st.AcquireOrTakeoverLease(ctx, "w-mid", 10*time.Second, "demo_echo")
	for acqMid.Run.ID != midC.ID {
		acqMid, _ = st.AcquireOrTakeoverLease(ctx, "w-mid", 10*time.Second, "demo_echo")
	}
	ckMid, _ := st.CommitTransaction(ctx, store.CommitRequest{
		RunID: midC.ID, WorkerID: "w-mid", FencingToken: acqMid.FencingToken,
		Checkpoint: &store.NewCheckpoint{StepName: "tool_step", StateSnapshot: json.RawMessage(`{}`)},
		Events: []store.NewEvent{
			{EventType: domain.EventToolCallStarted, StepName: "tool_step", IdempotencyKey: "k-mid"},
		},
	})
	_, _ = st.CommitTransaction(ctx, store.CommitRequest{
		RunID: ambG.ID, WorkerID: "w-g", FencingToken: acqG.FencingToken,
		Events: []store.NewEvent{
			{EventType: domain.EventToolCallStarted, StepName: "tool_step", IdempotencyKey: "k-G1"},
			{EventType: domain.EventToolCallStarted, StepName: "tool_step", IdempotencyKey: "k-G2"},
		},
	})
	if _, _, err := st.ForkRun(ctx, store.ForkRunInput{
		ParentRunID: midC.ID, CheckpointID: ckMid.Checkpoint.ID, ForkSideEffectMode: domain.ForkSideEffectContinueSameOperation,
	}); !errors.Is(err, domain.ErrAmbiguousToolKey) {
		t.Fatalf("expected middle child with local started key on ambiguous grandparent to return ErrAmbiguousToolKey, got %v", err)
	}

	// 4. P2: Two plan_step completions vs 1 ok plan_step span + 1 ok synth span must report incomplete_spans!
	stC := memory.New(newFakeClock().Now)
	recC := telemetry.NewRecorder(stC, newFakeClock().Now)
	runC, _, _ := stC.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th4", TraceID: "tr4", TaskType: "demo_echo"})
	acqC, _ := stC.AcquireOrTakeoverLease(ctx, "w-c", 10*time.Second, "demo_echo")
	_, _ = stC.CommitTransaction(ctx, store.CommitRequest{
		RunID: runC.ID, WorkerID: "w-c", FencingToken: acqC.FencingToken,
		Events: []store.NewEvent{
			{EventType: domain.EventLLMCallCompleted, StepName: "plan_step", Payload: json.RawMessage(`{"content":"p1"}`)},
			{EventType: domain.EventLLMCallCompleted, StepName: "plan_step", Payload: json.RawMessage(`{"content":"p2"}`)},
		},
	})
	_, _ = recC.Start(telemetry.SpanInput{RunID: runC.ID, TenantID: "t1", TraceID: "tr4", Kind: domain.SpanKindLLM, StepName: "plan_step"}).Finish(ctx, 320, 110, 304, nil, nil)
	_, _ = recC.Start(telemetry.SpanInput{RunID: runC.ID, TenantID: "t1", TraceID: "tr4", Kind: domain.SpanKindLLM, StepName: "synthesize_step"}).Finish(ctx, 180, 90, 216, nil, nil)
	spansC, _ := stC.ListSpans(ctx, runC.ID)
	_, incC, _ := store.ComputeExportLineageChain(ctx, stC, runC, spansC)
	if !incC {
		t.Fatal("expected 2 plan_step completed events vs 1 plan_step ok span to report incomplete_spans=true")
	}

	// 5. P2: dev_headers b64utf8 decoding for non-ASCII tenant/subject.
	reqHdr := httptest.NewRequest(http.MethodGet, "/v1/runs", nil)
	reqHdr.Header.Set("X-Tenant-ID", "b64utf8:56ef5oi3LUE")
	reqHdr.Header.Set("X-Role", "admin")
	reqHdr.Header.Set("X-Subject", "b64utf8:5bCP5piO")
	princ, pErr := auth.ParsePrincipal(reqHdr)
	if pErr != nil || princ.TenantID != "租户-A" || princ.Subject != "小明" {
		t.Fatalf("expected UTF-8 header decoding, got %+v err=%v", princ, pErr)
	}
}
