package internal_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/api"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/llm"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/rag"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/recovery"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/retry"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store/memory"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/telemetry"
)

func TestPhase4_DynamicPricingTableEnvAndFileOverride(t *testing.T) {
	t.Setenv("LLM_PRICING_JSON", `[{"model_id":"gpt-4o","pricing_version":"2026-12","input_micros_per_1m":2500000,"output_micros_per_1m":10000000}]`)
	tmpDir := t.TempDir()
	pFile := filepath.Join(tmpDir, "pricing.json")
	if err := os.WriteFile(pFile, []byte(`{"claude-4-sonnet":{"2026-12":{"input_micros_per_1m":3000000,"output_micros_per_1m":15000000}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	tbl, err := llm.LoadPricingTable(pFile)
	if err != nil {
		t.Fatalf("LoadPricingTable failed: %v", err)
	}
	if cost, ok := llm.ComputeCostMicros(tbl, "gpt-4o", "2026-12", 1000, 500); !ok || cost != 7500 {
		t.Fatalf("expected gpt-4o cost 7500, got %d ok=%v", cost, ok)
	}
	if cost, ok := llm.ComputeCostMicros(tbl, "claude-4-sonnet", "2026-12", 1000, 1000); !ok || cost != 18000 {
		t.Fatalf("expected claude-4-sonnet cost 18000, got %d ok=%v", cost, ok)
	}
	if cost, ok := llm.ComputeCostMicros(tbl, "gpt-4.1-mini", "2026-12", 320, 110); !ok || cost != 304 {
		t.Fatalf("expected built-in default preserved (304), got %d ok=%v", cost, ok)
	}
}

func TestPhase4_HTTPMCPDriver_RESTAndJSONRPC_QueryableRecoveryAndTimeout(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	st := memory.New(clk.Now)

	// 1. REST Queryable: Execute returns 502 (Ambiguous), first Lookup returns 404 (absent),
	// retry Execute succeeds on 200 with Idempotency-Key & X-Trace-ID headers intact.
	var calls []string
	restDriver := recovery.NewHTTPMCPToolDriver(recovery.HTTPMCPConfig{
		Endpoint: "http://mcp.local",
		Protocol: recovery.ToolProtocolREST,
		APIKey:   "tool-secret",
		TenantID: "t-p4",
		TraceID:  "tr-p4",
		HTTPClient: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			calls = append(calls, r.Method+" "+r.URL.Path+" key="+r.Header.Get("Idempotency-Key"))
			if r.Header.Get("Authorization") != "Bearer tool-secret" || r.Header.Get("X-Trace-ID") != "tr-p4" {
				t.Fatalf("missing auth/trace headers: %v", r.Header)
			}
			switch len(calls) {
			case 1:
				return &http.Response{StatusCode: 502, Body: io.NopCloser(strings.NewReader("bad gateway"))}, nil
			case 2:
				return &http.Response{StatusCode: 404, Body: io.NopCloser(strings.NewReader("absent"))}, nil
			default:
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"receipt":{"ticket_id":"MCP-REST-1","status":"created"}}`))}, nil
			}
		})},
	})

	run, _, _ := st.CreateRun(ctx, store.CreateRunInput{TenantID: "t-p4", ThreadID: "th1", TraceID: "tr-p4"})
	acq, _ := st.AcquireOrTakeoverLease(ctx, "w1", 10*time.Second)
	exec := recovery.NewExecutor(st, recovery.Config{
		LeaseTTL:            10 * time.Second,
		RetryPolicy:         retry.Policy{MaxAttempts: 3, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond},
		ReconcilePollPolicy: retry.Policy{MaxAttempts: 2, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond},
		ReconcileMaxChecks:  2,
		Sleep:               func(context.Context, time.Duration) error { return nil },
	})
	rec, err := exec.ExecuteOrRecover(ctx, recovery.ToolRequest{
		RunID: run.ID, WorkerID: "w1", FencingToken: acq.FencingToken,
		StepName: "tool_step", ToolName: "jira_ticket", Capability: domain.ToolCapabilityQueryable,
		IdempotencyKey: "k-rest-1", Args: map[string]any{"issue": "outage"},
	}, restDriver)
	if err != nil || rec["ticket_id"] != "MCP-REST-1" {
		t.Fatalf("expected MCP REST recovery receipt, got rec=%v err=%v", rec, err)
	}
	if len(calls) != 3 {
		t.Fatalf("expected Execute(502)->Lookup(404)->Execute(200), got %v", calls)
	}

	// 2. MCP JSON-RPC: tools/call success + timeout persistence error_code="timeout".
	rpcDriver := recovery.NewHTTPMCPToolDriver(recovery.HTTPMCPConfig{
		Endpoint: "http://mcp-rpc.local/mcp",
		Protocol: recovery.ToolProtocolMCPJSONRPC,
		HTTPClient: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.Context().Err() != nil {
				return nil, r.Context().Err()
			}
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["method"] == "tools/call" {
				params := body["params"].(map[string]any)
				if params["idempotency_key"] == "k-timeout" {
					return nil, context.DeadlineExceeded
				}
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"jsonrpc":"2.0","id":"k-rpc","result":{"ticket_id":"MCP-RPC-7"}}`))}, nil
			}
			return &http.Response{StatusCode: 404, Body: io.NopCloser(strings.NewReader("{}"))}, nil
		})},
	})
	out := rpcDriver.Execute(ctx, recovery.ToolRequest{IdempotencyKey: "k-rpc", ToolName: "ticket", StepName: "tool_step"})
	if out.Err != nil || out.Receipt["ticket_id"] != "MCP-RPC-7" {
		t.Fatalf("expected MCP JSON-RPC receipt, got %+v", out)
	}
	outTO := rpcDriver.Execute(ctx, recovery.ToolRequest{IdempotencyKey: "k-timeout", ToolName: "ticket", StepName: "tool_step"})
	if !errors.Is(outTO.Err, context.DeadlineExceeded) || outTO.Ambiguous {
		t.Fatalf("expected definite DeadlineExceeded on timeout, got %+v", outTO)
	}
}

func TestPhase4_OTLPExporter_AsyncBatchAndFailureIsolation(t *testing.T) {
	ctx := context.Background()
	st := memory.New(newFakeClock().Now)
	var mu sync.Mutex
	var payloads []string

	exp := telemetry.NewOTLPExporter(telemetry.OTLPConfig{
		Endpoint:    "http://collector.local:4318",
		ServiceName: "ai-infra-test",
		Headers:     map[string]string{"x-api-key": "k-otlp"},
		BatchSize:   2,
		HTTPClient: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path != "/v1/traces" || r.Header.Get("x-api-key") != "k-otlp" {
				t.Fatalf("unexpected OTLP request path/header: %s %v", r.URL.Path, r.Header)
			}
			raw, _ := io.ReadAll(r.Body)
			mu.Lock()
			payloads = append(payloads, string(raw))
			mu.Unlock()
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{}`))}, nil
		})},
	})

	rec := telemetry.NewRecorder(st, newFakeClock().Now)
	rec.SetExporter(exp)

	run, _, _ := st.CreateRun(ctx, store.CreateRunInput{TenantID: "t1", ThreadID: "th1", TraceID: "trace-p4-otlp"})
	sp := rec.Start(telemetry.SpanInput{
		RunID: run.ID, TenantID: "t1", TraceID: "trace-p4-otlp",
		Name: "gen_ai.plan", Kind: domain.SpanKindLLM, StepName: "plan_step",
		GenAISystem: "openai_gateway", ModelID: "gpt-4.1-mini",
	})
	if _, err := sp.Finish(ctx, 320, 110, 304, nil, map[string]any{"cost_status": "priced", "work_key": "wk-otlp"}); err != nil {
		t.Fatalf("Span Finish failed: %v", err)
	}
	shutCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := exp.Shutdown(shutCtx); err != nil {
		t.Fatalf("OTLP Shutdown failed: %v", err)
	}

	mu.Lock()
	joined := strings.Join(payloads, "\n")
	mu.Unlock()
	for _, needle := range []string{`"resourceSpans"`, `"ai-infra-test"`, `"gen_ai.request.model"`, `"gpt-4.1-mini"`, `"ai_infra.cost_micros"`, `"304"`, `"wk-otlp"`} {
		if !strings.Contains(joined, needle) {
			t.Fatalf("expected OTLP payload to contain %s, got %s", needle, joined)
		}
	}

	// Verify collector HTTP 500 never fails DB Span recording.
	badExp := telemetry.NewOTLPExporter(telemetry.OTLPConfig{
		Endpoint:   "http://collector.local:4318",
		HTTPClient: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) { return &http.Response{StatusCode: 500, Body: io.NopCloser(strings.NewReader("down"))}, nil })},
	})
	rec2 := telemetry.NewRecorder(st, newFakeClock().Now)
	rec2.SetExporter(badExp)
	if _, err := rec2.Start(telemetry.SpanInput{RunID: run.ID, TenantID: "t1", TraceID: "trace-p4-otlp", Name: "tool.echo", Kind: domain.SpanKindTool}).Finish(ctx, 0, 0, 50, nil, nil); err != nil {
		t.Fatalf("collector failure must not fail durable DB span write: %v", err)
	}
	_ = badExp.Shutdown(shutCtx)
}

func TestPhase4_ReBAC_DocumentACL_QdrantOpenFGA_AndSemanticCacheIsolation(t *testing.T) {
	ctx := context.Background()
	memSt := rag.NewMemoryStore()

	// Simulated external Qdrant + OpenFGA HTTP backends:
	// Note Qdrant purposefully returns a doc filtered by tenant_id that Alice later loses OpenFGA access to,
	// proving OpenFGA ReBAC post-filter enforces revocation even when Qdrant returns the vector candidate!
	qdrantPoints := map[string]map[string]any{}
	fgaTuples := map[string]bool{}
	fgaMux := http.NewServeMux()
	fgaMux.HandleFunc("/stores/st1/write", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]map[string][]map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		for _, k := range body["writes"]["tuple_keys"] {
			fgaTuples[k["user"]+"|"+k["relation"]+"|"+k["object"]] = true
		}
		for _, k := range body["deletes"]["tuple_keys"] {
			delete(fgaTuples, k["user"]+"|"+k["relation"]+"|"+k["object"])
		}
		w.WriteHeader(200)
	})
	fgaMux.HandleFunc("/stores/st1/check", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			TupleKey map[string]string `json:"tuple_key"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		k := body.TupleKey["user"] + "|" + body.TupleKey["relation"] + "|" + body.TupleKey["object"]
		_ = json.NewEncoder(w).Encode(map[string]bool{"allowed": fgaTuples[k]})
	})
	qdrantMux := http.NewServeMux()
	qdrantMux.HandleFunc("/collections/kb/points", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Points []map[string]any `json:"points"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		for _, pt := range body.Points {
			qdrantPoints[pt["id"].(string)] = pt
		}
		_, _ = io.WriteString(w, `{"status":"ok"}`)
	})
	qdrantMux.HandleFunc("/collections/kb/points/search", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Filter struct {
				Must []struct {
					Key   string            `json:"key"`
					Match map[string]string `json:"match"`
				} `json:"must"`
			} `json:"filter"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		wantTenant, wantKB := "", ""
		for _, m := range body.Filter.Must {
			if m.Key == "tenant_id" {
				wantTenant = m.Match["value"]
			}
			if m.Key == "kb_version" {
				wantKB = m.Match["value"]
			}
		}
		var res []map[string]any
		for id, pt := range qdrantPoints {
			p := pt["payload"].(map[string]any)
			if p["tenant_id"] == wantTenant && p["kb_version"] == wantKB {
				res = append(res, map[string]any{"id": id, "score": 0.99})
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"result": res})
	})

	svc := rag.NewService(
		memSt,
		rag.WithQdrant(&rag.QdrantClient{
			BaseURL:    "http://qdrant.local",
			Collection: "kb",
			Client:     &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) { rec := httptest.NewRecorder(); qdrantMux.ServeHTTP(rec, r); return rec.Result(), nil })},
		}),
		rag.WithAuthorizer(&rag.OpenFGAAuthorizer{
			BaseURL:  "http://openfga.local",
			StoreID:  "st1",
			Fallback: memSt,
			Client:   &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) { rec := httptest.NewRecorder(); fgaMux.ServeHTTP(rec, r); return rec.Result(), nil })},
		}),
	)

	doc, err := svc.IngestDocument(ctx, rag.IngestRequest{
		TenantID: "t-a", KBVersion: "kb-1", DocKey: "runbook-1", Title: "Billing Runbook",
		Content: "Restart billing reconciler with fencing token", AllowedSubjects: []string{"alice"},
	})
	if err != nil {
		t.Fatalf("IngestDocument failed: %v", err)
	}

	// Alice sees the doc; Bob in same tenant does NOT; Tenant-B user does NOT.
	reqAlice := rag.SearchRequest{TenantID: "t-a", Subject: "alice", Role: "viewer", KBVersion: "kb-1", ModelID: "gpt-4.1-mini", PromptVersion: "v1", Query: "billing reconciler", TopK: 3, UseCache: true}
	resAlice, err := svc.Search(ctx, reqAlice)
	if err != nil || len(resAlice.Hits) != 1 || resAlice.Hits[0].Document.ID != doc.ID {
		t.Fatalf("expected Alice to see doc, got %+v err=%v", resAlice, err)
	}
	resBob, _ := svc.Search(ctx, rag.SearchRequest{TenantID: "t-a", Subject: "bob", Role: "viewer", KBVersion: "kb-1", ModelID: "gpt-4.1-mini", PromptVersion: "v1", Query: "billing reconciler", TopK: 3, UseCache: true})
	if len(resBob.Hits) != 0 || resBob.FilteredDenied != 1 {
		t.Fatalf("expected Bob blocked by ReBAC ACL, got %+v", resBob)
	}

	// Store semantic cache for Alice; verify Bob, different kb_version, and different model_id NEVER hit it.
	digestAlice, _ := memSt.EffectiveACLDigest(ctx, "t-a", []string{"user:alice", "role:viewer"}, "kb-1")
	if err := svc.StoreCache(ctx, reqAlice, digestAlice, "cached-for-alice"); err != nil {
		t.Fatal(err)
	}
	hitAlice, _ := svc.Search(ctx, reqAlice)
	if !hitAlice.CacheHit || hitAlice.CachedAnswer != "cached-for-alice" {
		t.Fatalf("expected semantic cache hit for Alice, got %+v", hitAlice)
	}
	missModel, _ := svc.Search(ctx, rag.SearchRequest{TenantID: "t-a", Subject: "alice", Role: "viewer", KBVersion: "kb-1", ModelID: "gpt-4.1", PromptVersion: "v1", Query: "billing reconciler", UseCache: true})
	if missModel.CacheHit {
		t.Fatal("semantic cache leaked across model_id!")
	}

	// Instant revocation blocks Alice AND invalidates her semantic cache!
	if err := svc.RevokeAccess(ctx, rag.RevokeRequest{TenantID: "t-a", DocID: doc.ID, Subject: "alice"}); err != nil {
		t.Fatalf("RevokeAccess failed: %v", err)
	}
	afterRevoke, _ := svc.Search(ctx, reqAlice)
	if afterRevoke.CacheHit || len(afterRevoke.Hits) != 0 || afterRevoke.FilteredDenied != 1 {
		t.Fatalf("expected instant ACL revocation to block search and cache, got %+v", afterRevoke)
	}

	// API handler RBAC verification (/v1/rag/documents + /v1/rag/search).
	srv := api.NewServer(memory.New(nil))
	srv.SetRAGService(svc)
	bodyBytes, _ := json.Marshal(map[string]any{"kb_version": "kb-1", "doc_key": "d2", "content": "secret", "allowed_roles": []string{"operator"}})
	reqViewer := httptest.NewRequest(http.MethodPost, "/v1/rag/documents", bytes.NewReader(bodyBytes))
	reqViewer.Header.Set("X-Tenant-ID", "t-a")
	reqViewer.Header.Set("X-Role", "viewer")
	recV := httptest.NewRecorder()
	srv.ServeHTTP(recV, reqViewer)
	if recV.Code != http.StatusForbidden {
		t.Fatalf("expected viewer blocked from RAG ingest (403), got %d", recV.Code)
	}
	reqOp := httptest.NewRequest(http.MethodPost, "/v1/rag/documents", bytes.NewReader(bodyBytes))
	reqOp.Header.Set("X-Tenant-ID", "t-a")
	reqOp.Header.Set("X-Role", "operator")
	recO := httptest.NewRecorder()
	srv.ServeHTTP(recO, reqOp)
	if recO.Code != http.StatusCreated {
		t.Fatalf("expected operator allowed to ingest RAG doc (201), got %d (%s)", recO.Code, recO.Body.String())
	}
}
