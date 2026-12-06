// Package api exposes the Phase 2 HTTP control plane for observability, RBAC-protected
// checkpoint inspection, Time-Travel Forking, and aligned run Diffs (ADR-0008).
package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/auth"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store"
)

// Server wraps RunStore in an RBAC-enforced HTTP handler.
type Server struct {
	store store.RunStore
	mux   *http.ServeMux
}

// NewServer constructs the Phase 2 HTTP control plane router.
func NewServer(s store.RunStore) *Server {
	srv := &Server{
		store: s,
		mux:   http.NewServeMux(),
	}
	srv.routes()
	return srv
}

// ServeHTTP implements http.Handler with CORS headers for the local Console UI.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type, X-Tenant-ID, X-Role, X-Subject")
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
	s.mux.HandleFunc("GET /v1/runs/{id}/diff", s.handleDiffRuns)
	s.mux.HandleFunc("GET /v1/runs/{id}/eval-export", s.handleEvalExport)
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleListRuns(w http.ResponseWriter, r *http.Request) {
	p, ok := requirePrincipal(w, r)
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
	runs, err := s.store.ListRuns(r.Context(), p.TenantID, limit)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"runs": runs})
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
	p, ok := requirePrincipal(w, r)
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
	writeJSON(w, status, map[string]any{"created": created, "run": run})
}

func (s *Server) handleGetRunDetail(w http.ResponseWriter, r *http.Request) {
	p, ok := requirePrincipal(w, r)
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

	// Only expose checkpoint snapshots if caller's role is permitted to view checkpoints.
	var checkpoints []domain.Checkpoint
	if auth.Authorize(p, auth.ActionViewCheckpoints, run.TenantID) == nil {
		checkpoints, err = s.store.ListCheckpoints(r.Context(), runID)
		if err != nil {
			writeStoreError(w, err)
			return
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"run":         run,
		"events":      events,
		"spans":       spans,
		"checkpoints": checkpoints,
	})
}

func (s *Server) handleListCheckpoints(w http.ResponseWriter, r *http.Request) {
	p, ok := requirePrincipal(w, r)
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
	p, ok := requirePrincipal(w, r)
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
	ForkSideEffectMode domain.ForkSideEffectMode `json:"fork_side_effect_mode"`
	ModelID            string                    `json:"model_id"`
	PromptVersion      string                    `json:"prompt_version"`
	PricingVersion     string                    `json:"pricing_version"`
	InputOverrides     json.RawMessage           `json:"input_overrides"`
}

func (s *Server) handleForkRun(w http.ResponseWriter, r *http.Request) {
	p, ok := requirePrincipal(w, r)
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

	forked, err := s.store.ForkRun(r.Context(), store.ForkRunInput{
		ParentRunID:        runID,
		CheckpointID:       req.CheckpointID,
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
	writeJSON(w, http.StatusCreated, map[string]any{"run": forked})
}

func (s *Server) handleDiffRuns(w http.ResponseWriter, r *http.Request) {
	p, ok := requirePrincipal(w, r)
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
	p, ok := requirePrincipal(w, r)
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
	writeJSON(w, http.StatusOK, map[string]any{
		"run":    run,
		"events": events,
		"spans":  spans,
	})
}

func requirePrincipal(w http.ResponseWriter, r *http.Request) (domain.Principal, bool) {
	p, err := auth.ParsePrincipal(r)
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
	case errors.Is(err, domain.ErrInvalidJSON), errors.Is(err, domain.ErrInvalidCheckpoint), errors.Is(err, domain.ErrInvalidForkMode):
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
