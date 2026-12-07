// Package api exposes the Phase 2/3 HTTP control plane for observability, RBAC-protected
// checkpoint inspection, Time-Travel Forking, approval callbacks, and aligned run Diffs (ADR-0008, ADR-0010).
package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/auth"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/rag"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store"
)

// Server wraps RunStore in an authenticated, RBAC-enforced HTTP handler.
type Server struct {
	store   store.RunStore
	authCfg auth.Config
	mux     *http.ServeMux
	ragSvc  *rag.Service
}

// NewServer constructs the HTTP control plane router using dev_headers auth (for unit tests/local dev).
func NewServer(s store.RunStore) *Server {
	return NewServerWithAuth(s, auth.Config{Mode: auth.AuthModeDevHeaders})
}

// NewServerWithAuth constructs the HTTP control plane router with explicit authentication config.
func NewServerWithAuth(s store.RunStore, authCfg auth.Config) *Server {
	srv := &Server{
		store:   s,
		authCfg: authCfg,
		mux:     http.NewServeMux(),
	}
	srv.routes()
	return srv
}

// ServeHTTP implements http.Handler with CORS headers for the local Console UI.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Tenant-ID, X-Role, X-Subject")
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	s.mux.ServeHTTP(w, r)
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /v1/healthz", s.handleHealthz)
	s.mux.HandleFunc("GET /v1/runs", s.handleListRuns)
	s.mux.HandleFunc("POST /v1/runs", s.handleCreateRun)
	s.mux.HandleFunc("GET /v1/runs/{id}", s.handleGetRunDetail)
	s.mux.HandleFunc("GET /v1/runs/{id}/checkpoints", s.handleListCheckpoints)
	s.mux.HandleFunc("GET /v1/runs/{id}/checkpoints/{ckpt_id}/fork-preview", s.handleForkPreview)
	s.mux.HandleFunc("POST /v1/runs/{id}/fork", s.handleForkRun)
	s.mux.HandleFunc("POST /v1/runs/{id}/approve", s.handleApproveRun)
	s.mux.HandleFunc("GET /v1/runs/{id}/diff", s.handleDiffRuns)
	s.mux.HandleFunc("GET /v1/runs/{id}/eval-export", s.handleEvalExport)
	s.mux.HandleFunc("POST /v1/eval-reports", s.handleCreateEvalReport)
	s.mux.HandleFunc("GET /v1/eval-reports", s.handleListEvalReports)
	s.mux.HandleFunc("POST /v1/rag/documents", s.handleRAGIngestDocument)
	s.mux.HandleFunc("POST /v1/rag/acls/revoke", s.handleRAGRevokeACL)
	s.mux.HandleFunc("POST /v1/rag/search", s.handleRAGSearch)
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleListRuns(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r)
	if !ok {
		return
	}
	if !requireAuth(w, p, auth.ActionViewRun, p.TenantID) {
		return
	}
	limit := 50
	if rawLim := r.URL.Query().Get("limit"); rawLim != "" {
		if parsed, err := strconv.Atoi(rawLim); err == nil && parsed > 0 && parsed <= 200 {
			limit = parsed
		}
	}
	traceID := strings.TrimSpace(r.URL.Query().Get("trace_id"))
	runs, err := s.store.ListRunsByTrace(r.Context(), p.TenantID, traceID, limit)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	projected := make([]domain.Run, len(runs))
	for i, run := range runs {
		projected[i] = auth.ProjectRunForRole(run, p)
	}
	writeJSON(w, http.StatusOK, map[string]any{"runs": projected})
}

type createRunPayload struct {
	ThreadID       string          `json:"thread_id"`
	TaskType       string          `json:"task_type"`
	IdempotencyKey string          `json:"idempotency_key"`
	ModelID        string          `json:"model_id"`
	PromptVersion  string          `json:"prompt_version"`
	PricingVersion string          `json:"pricing_version"`
	InputPayload   json.RawMessage `json:"input_payload"`
}

func (s *Server) handleCreateRun(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r)
	if !ok {
		return
	}
	if !requireAuth(w, p, auth.ActionForkRun, p.TenantID) {
		return
	}
	var req createRunPayload
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid request JSON: %v", err))
		return
	}
	if req.ThreadID == "" {
		req.ThreadID = fmt.Sprintf("thread-%d", time.Now().UnixNano())
	}
	if req.TaskType == "" {
		req.TaskType = "demo_echo"
	}
	if !domain.IsSupportedTaskType(req.TaskType) {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("%s: %q", domain.ErrInvalidTaskType.Error(), req.TaskType))
		return
	}
	run, created, err := s.store.CreateRun(r.Context(), store.CreateRunInput{
		TenantID:       p.TenantID,
		ThreadID:       req.ThreadID,
		TraceID:        fmt.Sprintf("trace-%d", time.Now().UnixNano()),
		TaskType:       req.TaskType,
		IdempotencyKey: req.IdempotencyKey,
		ModelID:        req.ModelID,
		PromptVersion:  req.PromptVersion,
		PricingVersion: req.PricingVersion,
		InputPayload:   req.InputPayload,
	})
	if err != nil {
		writeStoreError(w, err)
		return
	}
	status := http.StatusCreated
	if !created {
		status = http.StatusOK
	}
	writeJSON(w, status, map[string]any{"created": created, "run": auth.ProjectRunForRole(run, p)})
}

func (s *Server) handleGetRunDetail(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r)
	if !ok {
		return
	}
	runID := r.PathValue("id")
	run, err := s.store.GetRun(r.Context(), runID)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if !requireAuth(w, p, auth.ActionViewRun, run.TenantID) {
		return
	}

	events, err := s.store.ListEvents(r.Context(), runID)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	spans, err := s.store.ListSpans(r.Context(), runID)
	if err != nil {
		writeStoreError(w, err)
		return
	}

	var checkpoints []domain.Checkpoint
	if auth.Authorize(p, auth.ActionViewCheckpoints, run.TenantID) == nil {
		checkpoints, err = s.store.ListCheckpoints(r.Context(), runID)
		if err != nil {
			writeStoreError(w, err)
			return
		}
	} else {
		events = auth.ProjectEventsForRole(events, p, run.TenantID)
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"run":         auth.ProjectRunForRole(run, p),
		"events":      events,
		"spans":       spans,
		"checkpoints": checkpoints,
	})
}

func (s *Server) handleListCheckpoints(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r)
	if !ok {
		return
	}
	runID := r.PathValue("id")
	run, err := s.store.GetRun(r.Context(), runID)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if !requireAuth(w, p, auth.ActionViewCheckpoints, run.TenantID) {
		return
	}
	ckpts, err := s.store.ListCheckpoints(r.Context(), runID)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"checkpoints": ckpts})
}

func (s *Server) handleForkPreview(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r)
	if !ok {
		return
	}
	runID := r.PathValue("id")
	ckptID := r.PathValue("ckpt_id")
	run, err := s.store.GetRun(r.Context(), runID)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if !requireAuth(w, p, auth.ActionForkRun, run.TenantID) {
		return
	}
	preview, err := s.store.ForkPreview(r.Context(), runID, ckptID)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, preview)
}

type forkRunPayload struct {
	CheckpointID       string                    `json:"checkpoint_id"`
	IdempotencyKey     string                    `json:"idempotency_key"`
	ForkSideEffectMode domain.ForkSideEffectMode `json:"fork_side_effect_mode"`
	ModelID            string                    `json:"model_id"`
	PromptVersion      string                    `json:"prompt_version"`
	PricingVersion     string                    `json:"pricing_version"`
	InputOverrides     json.RawMessage           `json:"input_overrides"`
}

func (s *Server) handleForkRun(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r)
	if !ok {
		return
	}
	runID := r.PathValue("id")
	parent, err := s.store.GetRun(r.Context(), runID)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if !requireAuth(w, p, auth.ActionForkRun, parent.TenantID) {
		return
	}

	var req forkRunPayload
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid request JSON: %v", err))
		return
	}
	if req.CheckpointID == "" {
		writeError(w, http.StatusBadRequest, "checkpoint_id is required; first-version fork is restricted to checkpoint boundaries")
		return
	}

	forked, created, err := s.store.ForkRun(r.Context(), store.ForkRunInput{
		ParentRunID:        runID,
		CheckpointID:       req.CheckpointID,
		IdempotencyKey:     req.IdempotencyKey,
		ForkSideEffectMode: req.ForkSideEffectMode,
		ModelID:            req.ModelID,
		PromptVersion:      req.PromptVersion,
		PricingVersion:     req.PricingVersion,
		InputOverrides:     req.InputOverrides,
	})
	if err != nil {
		writeStoreError(w, err)
		return
	}
	status := http.StatusCreated
	if !created {
		status = http.StatusOK
	}
	writeJSON(w, status, map[string]any{"created": created, "run": auth.ProjectRunForRole(forked, p)})
}

func (s *Server) handleDiffRuns(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r)
	if !ok {
		return
	}
	baseID := r.PathValue("id")
	compareID := r.URL.Query().Get("compare_to")
	if compareID == "" {
		writeError(w, http.StatusBadRequest, "compare_to query parameter is required")
		return
	}

	baseRun, err := s.store.GetRun(r.Context(), baseID)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if !requireAuth(w, p, auth.ActionViewRun, baseRun.TenantID) {
		return
	}
	compareRun, err := s.store.GetRun(r.Context(), compareID)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if !requireAuth(w, p, auth.ActionViewRun, compareRun.TenantID) {
		return
	}

	diff, err := s.store.DiffRuns(r.Context(), baseID, compareID)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, diff)
}

func (s *Server) handleEvalExport(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r)
	if !ok {
		return
	}
	runID := r.PathValue("id")
	run, err := s.store.GetRun(r.Context(), runID)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if !requireAuth(w, p, auth.ActionExportEval, run.TenantID) {
		return
	}
	events, err := s.store.ListEvents(r.Context(), runID)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	spans, err := s.store.ListSpans(r.Context(), runID)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	ancestorPrefix, ckptPrefixes, err := store.ComputeExportCheckpointPrefixes(r.Context(), s.store, run, spans)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	ancestorChain, incompleteSpans, err := store.ComputeExportLineageChain(r.Context(), s.store, run, spans)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if incompleteSpans {
		ancestorPrefix.PricingStatus = "incomplete_spans"
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"run":                 auth.ProjectRunForEvalExport(run, p),
		"events":              auth.ProjectEventsForEvalExport(events, p, run.TenantID),
		"spans":               auth.ProjectSpansForEvalExport(spans, p, run.TenantID),
		"ancestor_prefix":     ancestorPrefix,
		"checkpoint_prefixes": ckptPrefixes,
		"ancestor_chain":      ancestorChain,
	})
}

type approveRunPayload struct {
	IdempotencyKey string `json:"idempotency_key"`
	Decision       string `json:"decision"`
	Reason         string `json:"reason"`
}

func (s *Server) handleApproveRun(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r)
	if !ok {
		return
	}
	runID := r.PathValue("id")
	run, err := s.store.GetRun(r.Context(), runID)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if !requireAuth(w, p, auth.ActionApproveRun, run.TenantID) {
		return
	}
	var req approveRunPayload
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid request JSON: %v", err))
		return
	}
	if req.IdempotencyKey == "" {
		writeError(w, http.StatusBadRequest, "idempotency_key is required")
		return
	}
	if req.Decision != "approved" && req.Decision != "rejected" {
		writeError(w, http.StatusBadRequest, "decision must be 'approved' or 'rejected'")
		return
	}

	updated, applied, err := s.store.ResolveApproval(r.Context(), store.ResolveApprovalInput{
		RunID:           runID,
		IdempotencyKey:  req.IdempotencyKey,
		ApproverRole:    string(p.Role),
		ApproverSubject: p.Subject,
		Decision:        req.Decision,
		Reason:          req.Reason,
	})
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"applied": applied, "run": auth.ProjectRunForRole(updated, p)})
}

type createEvalReportPayload struct {
	DatasetVersion   string          `json:"dataset_version"`
	ComparisonMode   string          `json:"comparison_mode"`
	BaseLabel        string          `json:"base_label"`
	CompareLabel     string          `json:"compare_label"`
	BaseModelID      string          `json:"base_model_id"`
	CompareModelID   string          `json:"compare_model_id"`
	BasePromptVer    string          `json:"base_prompt_ver"`
	ComparePromptVer string          `json:"compare_prompt_ver"`
	PricingVersion   string          `json:"pricing_version"`
	CaseCount        int             `json:"case_count"`
	BaseAccuracy     float64         `json:"base_accuracy"`
	CompareAccuracy  float64         `json:"compare_accuracy"`
	SummaryPayload   json.RawMessage `json:"summary_payload"`
}

func (s *Server) handleCreateEvalReport(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r)
	if !ok {
		return
	}
	if !requireAuth(w, p, auth.ActionExportEval, p.TenantID) {
		return
	}
	var req createEvalReportPayload
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid request JSON: %v", err))
		return
	}
	saved, err := s.store.SaveEvalReport(r.Context(), domain.EvalReport{
		TenantID:         p.TenantID,
		DatasetVersion:   req.DatasetVersion,
		ComparisonMode:   req.ComparisonMode,
		BaseLabel:        req.BaseLabel,
		CompareLabel:     req.CompareLabel,
		BaseModelID:      req.BaseModelID,
		CompareModelID:   req.CompareModelID,
		BasePromptVer:    req.BasePromptVer,
		ComparePromptVer: req.ComparePromptVer,
		PricingVersion:   req.PricingVersion,
		CaseCount:        req.CaseCount,
		BaseAccuracy:     req.BaseAccuracy,
		CompareAccuracy:  req.CompareAccuracy,
		SummaryPayload:   req.SummaryPayload,
	})
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"report": saved})
}

func (s *Server) handleListEvalReports(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r)
	if !ok {
		return
	}
	if !requireAuth(w, p, auth.ActionViewRun, p.TenantID) {
		return
	}
	reports, err := s.store.ListEvalReports(r.Context(), p.TenantID, 20)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"reports": reports})
}

func (s *Server) requirePrincipal(w http.ResponseWriter, r *http.Request) (domain.Principal, bool) {
	p, err := auth.ParsePrincipalWithConfig(r, s.authCfg)
	if err != nil {
		writeError(w, http.StatusUnauthorized, err.Error())
		return domain.Principal{}, false
	}
	return p, true
}

func requireAuth(w http.ResponseWriter, p domain.Principal, action auth.Action, targetTenant string) bool {
	if err := auth.Authorize(p, action, targetTenant); err != nil {
		writeStoreError(w, err)
		return false
	}
	return true
}

func writeStoreError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, domain.ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, domain.ErrForbidden):
		writeError(w, http.StatusForbidden, err.Error())
	case errors.Is(err, domain.ErrIdempotencyConflict), errors.Is(err, domain.ErrAmbiguousToolKey), errors.Is(err, domain.ErrNeedsReconciliation):
		writeError(w, http.StatusConflict, err.Error())
	case errors.Is(err, domain.ErrInvalidJSON), errors.Is(err, domain.ErrInvalidCheckpoint), errors.Is(err, domain.ErrInvalidForkMode), errors.Is(err, domain.ErrInvalidApprovalState), errors.Is(err, domain.ErrInvalidTaskType):
		writeError(w, http.StatusBadRequest, err.Error())
	default:
		writeError(w, http.StatusInternalServerError, err.Error())
	}
}

func writeJSON(w http.ResponseWriter, code int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
