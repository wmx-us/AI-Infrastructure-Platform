package internal_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/api"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store/memory"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/telemetry"
)

func doAPIReq(t *testing.T, h http.Handler, method, path, tenant, role string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatal(err)
		}
	}
	req := httptest.NewRequest(method, path, &buf)
	if tenant != "" {
		req.Header.Set("X-Tenant-ID", tenant)
	}
	if role != "" {
		req.Header.Set("X-Role", role)
	}
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestPhase2API_RBACAndTenantIsolation(t *testing.T) {
	ctx := context.Background()
	st := memory.New(nil)
	srv := api.NewServer(st)

	run, _, err := st.CreateRun(ctx, store.CreateRunInput{
		TenantID: "tenant-alpha", ThreadID: "th1", TraceID: "tr1",
		InputPayload: json.RawMessage(`{"order_id":9007199254740993}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	acq, _ := st.AcquireOrTakeoverLease(ctx, "worker-1", 30*time.Second)
	res, err := st.CommitTransaction(ctx, store.CommitRequest{
		RunID:        run.ID,
		WorkerID:     "worker-1",
		FencingToken: acq.FencingToken,
		Checkpoint:   &store.NewCheckpoint{StepName: "step1", StateSnapshot: json.RawMessage(`{"order_id":9007199254740993}`)},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Missing auth headers -> 401
	if rec := doAPIReq(t, srv, "GET", "/v1/runs", "", "", nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without auth headers, got %d", rec.Code)
	}

	// 2. Viewer can view run detail (without checkpoint snapshots), CANNOT list checkpoints or fork -> 403
	if rec := doAPIReq(t, srv, "GET", "/v1/runs/"+run.ID, "tenant-alpha", "viewer", nil); rec.Code != http.StatusOK {
		t.Fatalf("viewer run view expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doAPIReq(t, srv, "GET", "/v1/runs/"+run.ID+"/checkpoints", "tenant-alpha", "viewer", nil); rec.Code != http.StatusForbidden {
		t.Fatalf("viewer checkpoints expected 403, got %d", rec.Code)
	}
	if rec := doAPIReq(t, srv, "POST", "/v1/runs/"+run.ID+"/fork", "tenant-alpha", "viewer", map[string]any{
		"checkpoint_id": res.Checkpoint.ID,
	}); rec.Code != http.StatusForbidden {
		t.Fatalf("viewer fork expected 403, got %d", rec.Code)
	}
	if rec := doAPIReq(t, srv, "GET", "/v1/runs/"+run.ID+"/eval-export", "tenant-alpha", "viewer", nil); rec.Code != http.StatusForbidden {
		t.Fatalf("viewer eval-export expected 403, got %d", rec.Code)
	}

	// 3. Cross-tenant access -> 404 (does not leak existence)
	if rec := doAPIReq(t, srv, "GET", "/v1/runs/"+run.ID, "tenant-beta", "admin", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("cross-tenant view expected 404, got %d", rec.Code)
	}

	// 4. Operator can inspect checkpoints and fork, eval_exporter can export eval
	if rec := doAPIReq(t, srv, "GET", "/v1/runs/"+run.ID+"/checkpoints", "tenant-alpha", "operator", nil); rec.Code != http.StatusOK {
		t.Fatalf("operator checkpoints expected 200, got %d", rec.Code)
	}
	if rec := doAPIReq(t, srv, "GET", "/v1/runs/"+run.ID+"/eval-export", "tenant-alpha", "eval_exporter", nil); rec.Code != http.StatusOK {
		t.Fatalf("eval_exporter expected 200, got %d", rec.Code)
	}
}

func TestPhase2API_TimeTravelForkPreviewAndAlignedDiff(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	st := memory.New(clk.Now)
	rec := telemetry.NewRecorder(st, clk.Now)
	srv := api.NewServer(st)

	// Parent run executes: plan_step (before ckpt) -> ckpt_before_tool -> tool_step -> synth_step.
	parent, _, err := st.CreateRun(ctx, store.CreateRunInput{
		TenantID: "t1", ThreadID: "th1", TraceID: "tr-parent",
		ModelID: "gpt-4.1-mini", PromptVersion: "v1", PricingVersion: "2026-12",
		InputPayload: json.RawMessage(`{"order_id":9007199254740993,"prompt":"original"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	acq, _ := st.AcquireOrTakeoverLease(ctx, "worker-1", 30*time.Second)

	// Pre-fork span (plan_step)
	spPlan := rec.Start(telemetry.SpanInput{
		RunID: parent.ID, TenantID: "t1", TraceID: parent.TraceID,
		Name: "gen_ai.plan", Kind: domain.SpanKindLLM, StepName: "plan_step",
		ModelID: "gpt-4.1-mini", PromptVersion: "v1", PricingVersion: "2026-12",
	})
	clk.Advance(100 * time.Millisecond)
	if _, err := spPlan.Finish(ctx, 200, 100, 300, nil, nil); err != nil {
		t.Fatal(err)
	}

	// Pre-step checkpoint before tool_step
	commitCkpt, err := st.CommitTransaction(ctx, store.CommitRequest{
		RunID:        parent.ID,
		WorkerID:     "worker-1",
		FencingToken: acq.FencingToken,
		Checkpoint: &store.NewCheckpoint{
			StepName:      "tool_step",
			StateSnapshot: json.RawMessage(`{"order_id":9007199254740993,"prompt":"original"}`),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ckptID := commitCkpt.Checkpoint.ID

	// Post-checkpoint tool call + synth span on parent
	clk.Advance(50 * time.Millisecond)
	if _, err := st.ClaimOrLoadToolCall(ctx, store.ClaimToolCallRequest{
		RunID: parent.ID, WorkerID: "worker-1", FencingToken: acq.FencingToken,
		StepName: "tool_step", ToolName: "ticket_api", Capability: domain.ToolCapabilityIdempotent,
		IdempotencyKey: "parent-tool-1", Payload: json.RawMessage(`{"tool_name":"ticket_api"}`),
	}); err != nil {
		t.Fatal(err)
	}
	spPost := rec.Start(telemetry.SpanInput{
		RunID: parent.ID, TenantID: "t1", TraceID: parent.TraceID,
		Name: "gen_ai.synth", Kind: domain.SpanKindLLM, StepName: "synth_step",
		ModelID: "gpt-4.1-mini", PromptVersion: "v1", PricingVersion: "2026-12",
	})
	clk.Advance(400 * time.Millisecond)
	if _, err := spPost.Finish(ctx, 500, 300, 900, nil, nil); err != nil {
		t.Fatal(err)
	}
	done := domain.RunStatusCompleted
	_, _ = st.CommitTransaction(ctx, store.CommitRequest{
		RunID: parent.ID, WorkerID: "worker-1", FencingToken: acq.FencingToken, NextStatus: &done,
	})

	// 1. Fork preview lists the post-checkpoint side-effect tool that will re-execute!
	prevResp := doAPIReq(t, srv, "GET", "/v1/runs/"+parent.ID+"/checkpoints/"+ckptID+"/fork-preview", "t1", "operator", nil)
	if prevResp.Code != http.StatusOK {
		t.Fatalf("fork-preview failed: %d %s", prevResp.Code, prevResp.Body.String())
	}
	var preview store.ForkPreviewResult
	_ = json.NewDecoder(prevResp.Body).Decode(&preview)
	if len(preview.ReexecutedSideEffectSteps) != 1 || preview.ReexecutedSideEffectSteps[0].ToolName != "ticket_api" {
		t.Fatalf("expected 1 reexecuted side-effect tool in preview, got %+v", preview.ReexecutedSideEffectSteps)
	}

	// 2. Reject invalid checkpoint ID on fork
	badFork := doAPIReq(t, srv, "POST", "/v1/runs/"+parent.ID+"/fork", "t1", "operator", map[string]any{
		"checkpoint_id": "non-existent-ckpt",
	})
	if badFork.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on invalid checkpoint_id, got %d", badFork.Code)
	}

	// 3. Fork from ckptID with prompt v2 and model override, preserving 64-bit order_id
	forkResp := doAPIReq(t, srv, "POST", "/v1/runs/"+parent.ID+"/fork", "t1", "operator", map[string]any{
		"checkpoint_id":         ckptID,
		"fork_side_effect_mode": "new_operation",
		"model_id":              "gpt-4.1",
		"prompt_version":        "v2",
		"input_overrides":       map[string]any{"prompt": "tighter prompt"},
	})
	if forkResp.Code != http.StatusCreated {
		t.Fatalf("fork failed: %d %s", forkResp.Code, forkResp.Body.String())
	}
	var forkPayload struct {
		Run domain.Run `json:"run"`
	}
	_ = json.NewDecoder(forkResp.Body).Decode(&forkPayload)
	forked := forkPayload.Run
	if forked.ParentRunID != parent.ID || forked.ForkedFromCheckpointID != ckptID {
		t.Fatalf("fork lineage missing: %+v", forked)
	}
	if !strings.Contains(string(forked.InputPayload), "9007199254740993") || !strings.Contains(string(forked.InputPayload), "tighter prompt") {
		t.Fatalf("fork input merge failed: %s", forked.InputPayload)
	}

	// Simulate execution of forked run (faster & cheaper post-fork step)
	spFork := rec.Start(telemetry.SpanInput{
		RunID: forked.ID, TenantID: "t1", TraceID: forked.TraceID,
		Name: "gen_ai.synth", Kind: domain.SpanKindLLM, StepName: "synth_step",
		ModelID: "gpt-4.1", PromptVersion: "v2", PricingVersion: "2026-12",
	})
	clk.Advance(150 * time.Millisecond)
	if _, err := spFork.Finish(ctx, 250, 100, 450, nil, nil); err != nil {
		t.Fatal(err)
	}

	// 4. Verify aligned Diff separates Post-Fork Delta from Effective Total!
	diffResp := doAPIReq(t, srv, "GET", "/v1/runs/"+parent.ID+"/diff?compare_to="+forked.ID, "t1", "viewer", nil)
	if diffResp.Code != http.StatusOK {
		t.Fatalf("diff failed: %d %s", diffResp.Code, diffResp.Body.String())
	}
	var diff store.RunDiffResult
	_ = json.NewDecoder(diffResp.Body).Decode(&diff)
	if diff.Mode != "fork_aligned" {
		t.Fatalf("expected fork_aligned diff mode, got %s", diff.Mode)
	}
	if diff.BasePrefix.CostMicros != 300 || diff.BasePostFork.CostMicros != 900 || diff.ComparePostFork.CostMicros != 450 {
		t.Fatalf("unexpected diff costs: prefix=%d basePost=%d cmpPost=%d", diff.BasePrefix.CostMicros, diff.BasePostFork.CostMicros, diff.ComparePostFork.CostMicros)
	}
	if diff.EffectiveTotal.CostMicros != 750 || diff.DeltaPostFork.CostMicros != -450 {
		t.Fatalf("unexpected effective/delta costs: effective=%d delta=%d", diff.EffectiveTotal.CostMicros, diff.DeltaPostFork.CostMicros)
	}
	if diff.Compare.ModelID != "gpt-4.1" || diff.Compare.PromptVersion != "v2" {
		t.Fatalf("expected version metadata on compare run: %+v", diff.Compare)
	}
}
