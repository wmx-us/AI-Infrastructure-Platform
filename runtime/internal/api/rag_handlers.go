package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/auth"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/rag"
)

// SetRAGService attaches the Phase 4 ReBAC knowledge retrieval service to the control plane API.
func (s *Server) SetRAGService(svc *rag.Service) {
	s.ragSvc = svc
}

type ragIngestPayload struct {
	KBVersion       string         `json:"kb_version"`
	DocKey          string         `json:"doc_key"`
	Title           string         `json:"title"`
	Content         string         `json:"content"`
	Embedding       []float64      `json:"embedding"`
	Metadata        map[string]any `json:"metadata"`
	AllowedSubjects []string       `json:"allowed_subjects"`
	AllowedRoles    []string       `json:"allowed_roles"`
}

type ragRevokePayload struct {
	DocID   string `json:"doc_id"`
	Subject string `json:"subject"`
	Role    string `json:"role"`
}

type ragSearchPayload struct {
	KBVersion     string    `json:"kb_version"`
	ModelID       string    `json:"model_id"`
	PromptVersion string    `json:"prompt_version"`
	Query         string    `json:"query"`
	QueryVector   []float64 `json:"query_vector"`
	TopK          int       `json:"top_k"`
	UseCache      bool      `json:"use_cache"`
}

func (s *Server) handleRAGIngestDocument(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r)
	if !ok {
		return
	}
	if !requireAuth(w, p, auth.ActionForkRun, p.TenantID) {
		return
	}
	if s.ragSvc == nil {
		writeError(w, http.StatusNotImplemented, "RAG service is not configured")
		return
	}
	var req ragIngestPayload
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid request JSON: %v", err))
		return
	}
	doc, err := s.ragSvc.IngestDocument(r.Context(), rag.IngestRequest{
		TenantID:        p.TenantID,
		KBVersion:       req.KBVersion,
		DocKey:          req.DocKey,
		Title:           req.Title,
		Content:         req.Content,
		Embedding:       req.Embedding,
		Metadata:        req.Metadata,
		AllowedSubjects: req.AllowedSubjects,
		AllowedRoles:    req.AllowedRoles,
	})
	if err != nil {
		if errors.Is(err, rag.ErrInvalidRequest) {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"document": doc})
}

func (s *Server) handleRAGRevokeACL(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r)
	if !ok {
		return
	}
	if !requireAuth(w, p, auth.ActionForkRun, p.TenantID) {
		return
	}
	if s.ragSvc == nil {
		writeError(w, http.StatusNotImplemented, "RAG service is not configured")
		return
	}
	var req ragRevokePayload
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid request JSON: %v", err))
		return
	}
	if err := s.ragSvc.RevokeAccess(r.Context(), rag.RevokeRequest{
		TenantID: p.TenantID,
		DocID:    req.DocID,
		Subject:  req.Subject,
		Role:     req.Role,
	}); err != nil {
		if errors.Is(err, rag.ErrInvalidRequest) {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"revoked": true, "doc_id": req.DocID})
}

func (s *Server) handleRAGSearch(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r)
	if !ok {
		return
	}
	if !requireAuth(w, p, auth.ActionViewRun, p.TenantID) {
		return
	}
	if s.ragSvc == nil {
		writeError(w, http.StatusNotImplemented, "RAG service is not configured")
		return
	}
	var req ragSearchPayload
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid request JSON: %v", err))
		return
	}
	res, err := s.ragSvc.Search(r.Context(), rag.SearchRequest{
		TenantID:      p.TenantID,
		Subject:       p.Subject,
		Role:          string(p.Role),
		KBVersion:     req.KBVersion,
		ModelID:       req.ModelID,
		PromptVersion: req.PromptVersion,
		Query:         req.Query,
		QueryVector:   req.QueryVector,
		TopK:          req.TopK,
		UseCache:      req.UseCache,
	})
	if err != nil {
		if errors.Is(err, rag.ErrInvalidRequest) {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}
