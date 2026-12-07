// Package rag implements Phase 4 knowledge retrieval, ReBAC document-level ACLs,
// Qdrant/OpenFGA HTTP integration, and tenant/ACL/version-isolated semantic caching (ADR-0017).
package rag

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

const defaultEmbedDims = 32

var (
	ErrUnauthorized   = errors.New("rag access denied")
	ErrInvalidRequest = errors.New("invalid rag request")
)

// Document represents a knowledge base document stored for retrieval.
type Document struct {
	ID        string         `json:"id"`
	TenantID  string         `json:"tenant_id"`
	KBVersion string         `json:"kb_version"`
	DocKey    string         `json:"doc_key"`
	Title     string         `json:"title"`
	Content   string         `json:"content"`
	Embedding []float64      `json:"embedding,omitempty"`
	Metadata  map[string]any `json:"metadata,omitempty"`
	CreatedAt time.Time      `json:"created_at"`
}

// IngestRequest registers or updates a document along with explicit viewer ACL tuples.
type IngestRequest struct {
	TenantID        string         `json:"tenant_id"`
	KBVersion       string         `json:"kb_version"`
	DocKey          string         `json:"doc_key"`
	Title           string         `json:"title"`
	Content         string         `json:"content"`
	Embedding       []float64      `json:"embedding,omitempty"`
	Metadata        map[string]any `json:"metadata,omitempty"`
	AllowedSubjects []string       `json:"allowed_subjects,omitempty"`
	AllowedRoles    []string       `json:"allowed_roles,omitempty"`
}

// RevokeRequest revokes document-level access for a subject or role.
type RevokeRequest struct {
	TenantID string `json:"tenant_id"`
	DocID    string `json:"doc_id"`
	Subject  string `json:"subject,omitempty"`
	Role     string `json:"role,omitempty"`
}

// SearchRequest queries authorized knowledge chunks and optional semantic cache.
type SearchRequest struct {
	TenantID      string    `json:"tenant_id"`
	Subject       string    `json:"subject"`
	Role          string    `json:"role"`
	KBVersion     string    `json:"kb_version"`
	ModelID       string    `json:"model_id"`
	PromptVersion string    `json:"prompt_version"`
	Query         string    `json:"query"`
	QueryVector   []float64 `json:"query_vector,omitempty"`
	TopK          int       `json:"top_k"`
	UseCache      bool      `json:"use_cache"`
}

// SearchHit returns an ACL-authorized document match with cosine similarity score.
type SearchHit struct {
	Document Document `json:"document"`
	Score    float64  `json:"score"`
}

// SearchResult wraps authorized retrieval hits and cache isolation metadata.
type SearchResult struct {
	Hits           []SearchHit `json:"hits"`
	CacheHit       bool        `json:"cache_hit"`
	CacheKey       string      `json:"cache_key"`
	CachedAnswer   string      `json:"cached_answer,omitempty"`
	FilteredDenied int         `json:"filtered_denied"`
}

// Authorizer enforces relationship-based document ACL checks independently of vector filters.
type Authorizer interface {
	Grant(ctx context.Context, tenantID, docID, principalRef, relation string) error
	Revoke(ctx context.Context, tenantID, docID, principalRef, relation string) error
	CanView(ctx context.Context, tenantID string, principals []string, docID string) (bool, error)
	EffectiveACLDigest(ctx context.Context, tenantID string, principals []string, kbVersion string) (string, error)
}

// Store persists documents, ACL tuples, and isolated semantic cache entries.
type Store interface {
	Authorizer
	UpsertDocument(ctx context.Context, doc Document) (Document, error)
	GetDocument(ctx context.Context, tenantID, docID string) (Document, bool, error)
	ListDocuments(ctx context.Context, tenantID, kbVersion string) ([]Document, error)
	GetSemanticCache(ctx context.Context, cacheKey string) (string, bool, error)
	PutSemanticCache(ctx context.Context, cacheKey, tenantID, kbVersion, modelID, promptVersion, aclDigest, answer string) error
}

// DeterministicEmbedding generates a normalized 32-dim bag-of-tokens embedding for local/test usage.
func DeterministicEmbedding(text string) []float64 {
	vec := make([]float64, defaultEmbedDims)
	lower := strings.ToLower(strings.TrimSpace(text))
	if lower == "" {
		return vec
	}
	tokens := strings.FieldsFunc(lower, func(r rune) bool {
		return !(r >= 'a' && r <= 'z') && !(r >= '0' && r <= '9') && r < 0x80
	})
	for _, tok := range tokens {
		sum := sha256.Sum256([]byte(tok))
		idx := int(sum[0]) % defaultEmbedDims
		sign := 1.0
		if sum[1]&1 == 1 {
			sign = -1.0
		}
		vec[idx] += sign
	}
	var norm float64
	for _, v := range vec {
		norm += v * v
	}
	if norm == 0 {
		return vec
	}
	inv := 1.0 / math.Sqrt(norm)
	for i := range vec {
		vec[i] *= inv
	}
	return vec
}

// CosineSimilarity computes cosine similarity between two equal-length vectors.
func CosineSimilarity(a, b []float64) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n == 0 {
		return 0
	}
	var dot, na, nb float64
	for i := 0; i < n; i++ {
		dot += a[i] * b[i]
		na += a[i] * a[i]
		nb += b[i] * b[i]
	}
	if na == 0 || nb == 0 {
		return 0
	}
	return dot / (math.Sqrt(na) * math.Sqrt(nb))
}

// PrincipalRefs returns canonical ReBAC principal references for subject and role.
func PrincipalRefs(subject, role string) []string {
	var refs []string
	if s := strings.TrimSpace(subject); s != "" {
		refs = append(refs, "user:"+s)
	}
	if r := strings.TrimSpace(role); r != "" {
		refs = append(refs, "role:"+r)
	}
	return refs
}

// ComputeSemanticCacheKey isolates cached responses across tenant, ACL digest, model, prompt, KB version, and query.
func ComputeSemanticCacheKey(tenantID, kbVersion, modelID, promptVersion, aclDigest, query string) string {
	normQ := strings.Join(strings.Fields(strings.ToLower(strings.TrimSpace(query))), " ")
	raw := fmt.Sprintf("%s|%s|%s|%s|%s|%s", tenantID, kbVersion, modelID, promptVersion, aclDigest, normQ)
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

// Service coordinates vector retrieval, ReBAC document authorization, and semantic cache isolation.
type Service struct {
	store      Store
	authorizer Authorizer
	qdrant     *QdrantClient
}

// ServiceOption configures optional external OSS backends (Qdrant, OpenFGA).
type ServiceOption func(*Service)

// WithQdrant attaches an external Qdrant vector search client while retaining ACL enforcement.
func WithQdrant(q *QdrantClient) ServiceOption {
	return func(s *Service) {
		s.qdrant = q
	}
}

// WithAuthorizer overrides the default ReBAC authorizer (e.g. with OpenFGAAuthorizer).
func WithAuthorizer(a Authorizer) ServiceOption {
	return func(s *Service) {
		if a != nil {
			s.authorizer = a
		}
	}
}

// NewService constructs a RAG retrieval & authorization service backed by Store.
func NewService(st Store, opts ...ServiceOption) *Service {
	svc := &Service{store: st, authorizer: st}
	for _, opt := range opts {
		opt(svc)
	}
	return svc
}

// IngestDocument persists a document, indexes its vector, and records initial ReBAC ACL tuples.
func (s *Service) IngestDocument(ctx context.Context, req IngestRequest) (Document, error) {
	if strings.TrimSpace(req.TenantID) == "" || strings.TrimSpace(req.DocKey) == "" || strings.TrimSpace(req.Content) == "" {
		return Document{}, fmt.Errorf("%w: tenant_id, doc_key and content are required", ErrInvalidRequest)
	}
	if strings.TrimSpace(req.KBVersion) == "" {
		req.KBVersion = "v1"
	}
	vec := req.Embedding
	if len(vec) == 0 {
		vec = DeterministicEmbedding(req.Title + " " + req.Content)
	}
	doc, err := s.store.UpsertDocument(ctx, Document{
		TenantID:  req.TenantID,
		KBVersion: req.KBVersion,
		DocKey:    req.DocKey,
		Title:     req.Title,
		Content:   req.Content,
		Embedding: vec,
		Metadata:  req.Metadata,
	})
	if err != nil {
		return Document{}, err
	}
	for _, subj := range req.AllowedSubjects {
		if t := strings.TrimSpace(subj); t != "" {
			if err := s.authorizer.Grant(ctx, req.TenantID, doc.ID, "user:"+t, "viewer"); err != nil {
				return Document{}, err
			}
		}
	}
	for _, role := range req.AllowedRoles {
		if r := strings.TrimSpace(role); r != "" {
			if err := s.authorizer.Grant(ctx, req.TenantID, doc.ID, "role:"+r, "viewer"); err != nil {
				return Document{}, err
			}
		}
	}
	if s.qdrant != nil {
		if err := s.qdrant.UpsertPoint(ctx, doc); err != nil {
			return Document{}, err
		}
	}
	return doc, nil
}

// RevokeAccess immediately revokes viewer permission on a document for the specified subject or role.
func (s *Service) RevokeAccess(ctx context.Context, req RevokeRequest) error {
	if strings.TrimSpace(req.TenantID) == "" || strings.TrimSpace(req.DocID) == "" {
		return fmt.Errorf("%w: tenant_id and doc_id are required", ErrInvalidRequest)
	}
	refs := PrincipalRefs(req.Subject, req.Role)
	if len(refs) == 0 {
		return fmt.Errorf("%w: subject or role is required", ErrInvalidRequest)
	}
	for _, ref := range refs {
		if err := s.authorizer.Revoke(ctx, req.TenantID, req.DocID, ref, "viewer"); err != nil {
			return err
		}
	}
	return nil
}

// Search retrieves top-k documents filtered by tenant/KB version and verified through ReBAC ACLs.
func (s *Service) Search(ctx context.Context, req SearchRequest) (SearchResult, error) {
	if strings.TrimSpace(req.TenantID) == "" || strings.TrimSpace(req.Query) == "" {
		return SearchResult{}, fmt.Errorf("%w: tenant_id and query are required", ErrInvalidRequest)
	}
	if strings.TrimSpace(req.KBVersion) == "" {
		req.KBVersion = "v1"
	}
	if req.TopK <= 0 || req.TopK > 50 {
		req.TopK = 5
	}
	principals := PrincipalRefs(req.Subject, req.Role)
	aclDigest, err := s.authorizer.EffectiveACLDigest(ctx, req.TenantID, principals, req.KBVersion)
	if err != nil {
		return SearchResult{}, err
	}
	cacheKey := ComputeSemanticCacheKey(req.TenantID, req.KBVersion, req.ModelID, req.PromptVersion, aclDigest, req.Query)
	if req.UseCache {
		if cached, ok, cErr := s.store.GetSemanticCache(ctx, cacheKey); cErr != nil {
			return SearchResult{}, cErr
		} else if ok {
			return SearchResult{CacheHit: true, CacheKey: cacheKey, CachedAnswer: cached}, nil
		}
	}

	qVec := req.QueryVector
	if len(qVec) == 0 {
		qVec = DeterministicEmbedding(req.Query)
	}

	var candidates []SearchHit
	if s.qdrant != nil {
		qHits, qErr := s.qdrant.SearchPoints(ctx, req.TenantID, req.KBVersion, qVec, req.TopK*3)
		if qErr != nil {
			return SearchResult{}, qErr
		}
		for _, qh := range qHits {
			doc, found, dErr := s.store.GetDocument(ctx, req.TenantID, qh.DocID)
			if dErr != nil {
				return SearchResult{}, dErr
			}
			if found && doc.TenantID == req.TenantID && doc.KBVersion == req.KBVersion {
				candidates = append(candidates, SearchHit{Document: doc, Score: qh.Score})
			}
		}
	} else {
		docs, lErr := s.store.ListDocuments(ctx, req.TenantID, req.KBVersion)
		if lErr != nil {
			return SearchResult{}, lErr
		}
		for _, d := range docs {
			candidates = append(candidates, SearchHit{
				Document: d,
				Score:    CosineSimilarity(qVec, d.Embedding),
			})
		}
		sort.Slice(candidates, func(i, j int) bool {
			if candidates[i].Score == candidates[j].Score {
				return candidates[i].Document.DocKey < candidates[j].Document.DocKey
			}
			return candidates[i].Score > candidates[j].Score
		})
	}

	var allowed []SearchHit
	denied := 0
	for _, cand := range candidates {
		ok, aErr := s.authorizer.CanView(ctx, req.TenantID, principals, cand.Document.ID)
		if aErr != nil {
			return SearchResult{}, aErr
		}
		if !ok {
			denied++
			continue
		}
		allowed = append(allowed, cand)
		if len(allowed) >= req.TopK {
			break
		}
	}
	return SearchResult{
		Hits:           allowed,
		CacheHit:       false,
		CacheKey:       cacheKey,
		FilteredDenied: denied,
	}, nil
}

// StoreCache stores an isolated semantic cache entry for future identical tenant/ACL/model/KB queries.
func (s *Service) StoreCache(ctx context.Context, req SearchRequest, aclDigest, answer string) error {
	if strings.TrimSpace(req.KBVersion) == "" {
		req.KBVersion = "v1"
	}
	cacheKey := ComputeSemanticCacheKey(req.TenantID, req.KBVersion, req.ModelID, req.PromptVersion, aclDigest, req.Query)
	return s.store.PutSemanticCache(ctx, cacheKey, req.TenantID, req.KBVersion, req.ModelID, req.PromptVersion, aclDigest, answer)
}

// OpenFGAAuthorizer connects document ACL checks and writes to an OpenFGA HTTP store.
type OpenFGAAuthorizer struct {
	BaseURL  string
	StoreID  string
	Client   *http.Client
	Fallback Authorizer
}

func (o *OpenFGAAuthorizer) client() *http.Client {
	if o.Client != nil {
		return o.Client
	}
	return &http.Client{Timeout: 5 * time.Second}
}

func (o *OpenFGAAuthorizer) Grant(ctx context.Context, tenantID, docID, principalRef, relation string) error {
	if err := o.writeTuple(ctx, true, principalRef, relation, "document:"+docID); err != nil {
		return err
	}
	if o.Fallback != nil {
		return o.Fallback.Grant(ctx, tenantID, docID, principalRef, relation)
	}
	return nil
}

func (o *OpenFGAAuthorizer) Revoke(ctx context.Context, tenantID, docID, principalRef, relation string) error {
	if err := o.writeTuple(ctx, false, principalRef, relation, "document:"+docID); err != nil {
		return err
	}
	if o.Fallback != nil {
		return o.Fallback.Revoke(ctx, tenantID, docID, principalRef, relation)
	}
	return nil
}

func (o *OpenFGAAuthorizer) writeTuple(ctx context.Context, isGrant bool, user, relation, object string) error {
	key := "writes"
	if !isGrant {
		key = "deletes"
	}
	body, _ := json.Marshal(map[string]any{
		key: map[string]any{
			"tuple_keys": []map[string]string{
				{"user": user, "relation": relation, "object": object},
			},
		},
	})
	endpoint := fmt.Sprintf("%s/stores/%s/write", strings.TrimRight(o.BaseURL, "/"), o.StoreID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := o.client().Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("openfga write returned HTTP %d", resp.StatusCode)
	}
	return nil
}

func (o *OpenFGAAuthorizer) CanView(ctx context.Context, tenantID string, principals []string, docID string) (bool, error) {
	endpoint := fmt.Sprintf("%s/stores/%s/check", strings.TrimRight(o.BaseURL, "/"), o.StoreID)
	for _, ref := range principals {
		body, _ := json.Marshal(map[string]any{
			"tuple_key": map[string]string{
				"user":     ref,
				"relation": "viewer",
				"object":   "document:" + docID,
			},
		})
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
		if err != nil {
			return false, err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := o.client().Do(req)
		if err != nil {
			return false, err
		}
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		if resp.StatusCode >= 300 {
			return false, fmt.Errorf("openfga check returned HTTP %d", resp.StatusCode)
		}
		var out struct {
			Allowed bool `json:"allowed"`
		}
		if err := json.Unmarshal(raw, &out); err != nil {
			return false, err
		}
		if out.Allowed {
			return true, nil
		}
	}
	return false, nil
}

func (o *OpenFGAAuthorizer) EffectiveACLDigest(ctx context.Context, tenantID string, principals []string, kbVersion string) (string, error) {
	if o.Fallback != nil {
		return o.Fallback.EffectiveACLDigest(ctx, tenantID, principals, kbVersion)
	}
	sorted := append([]string(nil), principals...)
	sort.Strings(sorted)
	sum := sha256.Sum256([]byte(tenantID + "|" + kbVersion + "|" + strings.Join(sorted, ",")))
	return hex.EncodeToString(sum[:]), nil
}

// QdrantClient interacts with Qdrant's REST API for filtered vector upsert and similarity search.
type QdrantClient struct {
	BaseURL    string
	Collection string
	APIKey     string
	Client     *http.Client
}

type qdrantHit struct {
	DocID string
	Score float64
}

func (q *QdrantClient) httpClient() *http.Client {
	if q.Client != nil {
		return q.Client
	}
	return &http.Client{Timeout: 5 * time.Second}
}

func (q *QdrantClient) UpsertPoint(ctx context.Context, doc Document) error {
	body, _ := json.Marshal(map[string]any{
		"points": []map[string]any{
			{
				"id":     doc.ID,
				"vector": doc.Embedding,
				"payload": map[string]any{
					"tenant_id":  doc.TenantID,
					"kb_version": doc.KBVersion,
					"doc_key":    doc.DocKey,
				},
			},
		},
	})
	endpoint := fmt.Sprintf("%s/collections/%s/points?wait=true", strings.TrimRight(q.BaseURL, "/"), q.Collection)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if q.APIKey != "" {
		req.Header.Set("api-key", q.APIKey)
	}
	resp, err := q.httpClient().Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("qdrant upsert returned HTTP %d", resp.StatusCode)
	}
	return nil
}

func (q *QdrantClient) SearchPoints(ctx context.Context, tenantID, kbVersion string, vector []float64, limit int) ([]qdrantHit, error) {
	body, _ := json.Marshal(map[string]any{
		"vector": vector,
		"limit":  limit,
		"filter": map[string]any{
			"must": []map[string]any{
				{"key": "tenant_id", "match": map[string]any{"value": tenantID}},
				{"key": "kb_version", "match": map[string]any{"value": kbVersion}},
			},
		},
	})
	endpoint := fmt.Sprintf("%s/collections/%s/points/search", strings.TrimRight(q.BaseURL, "/"), q.Collection)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if q.APIKey != "" {
		req.Header.Set("api-key", q.APIKey)
	}
	resp, err := q.httpClient().Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("qdrant search returned HTTP %d", resp.StatusCode)
	}
	var parsed struct {
		Result []struct {
			ID    any     `json:"id"`
			Score float64 `json:"score"`
		} `json:"result"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, err
	}
	out := make([]qdrantHit, 0, len(parsed.Result))
	for _, r := range parsed.Result {
		out = append(out, qdrantHit{DocID: fmt.Sprintf("%v", r.ID), Score: r.Score})
	}
	return out, nil
}

// MemoryStore is an in-memory RAG + ReBAC + isolated cache implementation for tests.
type MemoryStore struct {
	mu     sync.RWMutex
	seq    int
	docs   map[string]Document
	tuples map[string]map[string]bool // key: tenant|docID|relation -> set(principalRef)
	cache  map[string]string
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		docs:   make(map[string]Document),
		tuples: make(map[string]map[string]bool),
		cache:  make(map[string]string),
	}
}

func (m *MemoryStore) UpsertDocument(_ context.Context, doc Document) (Document, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, existing := range m.docs {
		if existing.TenantID == doc.TenantID && existing.KBVersion == doc.KBVersion && existing.DocKey == doc.DocKey {
			doc.ID = id
			doc.CreatedAt = existing.CreatedAt
			m.docs[id] = doc
			return doc, nil
		}
	}
	m.seq++
	if doc.ID == "" {
		doc.ID = fmt.Sprintf("doc-%06d", m.seq)
	}
	if doc.CreatedAt.IsZero() {
		doc.CreatedAt = time.Now().UTC()
	}
	m.docs[doc.ID] = doc
	return doc, nil
}

func (m *MemoryStore) GetDocument(_ context.Context, tenantID, docID string) (Document, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	d, ok := m.docs[docID]
	if !ok || d.TenantID != tenantID {
		return Document{}, false, nil
	}
	return d, true, nil
}

func (m *MemoryStore) ListDocuments(_ context.Context, tenantID, kbVersion string) ([]Document, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []Document
	for _, d := range m.docs {
		if d.TenantID == tenantID && d.KBVersion == kbVersion {
			out = append(out, d)
		}
	}
	return out, nil
}

func (m *MemoryStore) Grant(_ context.Context, tenantID, docID, principalRef, relation string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := tenantID + "|" + docID + "|" + relation
	if m.tuples[k] == nil {
		m.tuples[k] = make(map[string]bool)
	}
	m.tuples[k][principalRef] = true
	return nil
}

func (m *MemoryStore) Revoke(_ context.Context, tenantID, docID, principalRef, relation string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := tenantID + "|" + docID + "|" + relation
	if m.tuples[k] != nil {
		delete(m.tuples[k], principalRef)
	}
	return nil
}

func (m *MemoryStore) CanView(_ context.Context, tenantID string, principals []string, docID string) (bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	d, ok := m.docs[docID]
	if !ok || d.TenantID != tenantID {
		return false, nil
	}
	allowed := m.tuples[tenantID+"|"+docID+"|viewer"]
	for _, ref := range principals {
		if allowed[ref] {
			return true, nil
		}
	}
	return false, nil
}

func (m *MemoryStore) EffectiveACLDigest(_ context.Context, tenantID string, principals []string, kbVersion string) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var pairs []string
	for _, d := range m.docs {
		if d.TenantID != tenantID || d.KBVersion != kbVersion {
			continue
		}
		allowed := m.tuples[tenantID+"|"+d.ID+"|viewer"]
		for _, ref := range principals {
			if allowed[ref] {
				pairs = append(pairs, d.ID+":"+ref)
			}
		}
	}
	sort.Strings(pairs)
	sum := sha256.Sum256([]byte(tenantID + "|" + kbVersion + "|" + strings.Join(pairs, ",")))
	return hex.EncodeToString(sum[:]), nil
}

func (m *MemoryStore) GetSemanticCache(_ context.Context, cacheKey string) (string, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	v, ok := m.cache[cacheKey]
	return v, ok, nil
}

func (m *MemoryStore) PutSemanticCache(_ context.Context, cacheKey, _, _, _, _, _, answer string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cache[cacheKey] = answer
	return nil
}

// SQLStore persists RAG documents, ReBAC ACL tuples, and isolated semantic cache in PostgreSQL 16.
type SQLStore struct {
	db *sql.DB
}

func NewSQLStore(db *sql.DB) *SQLStore {
	return &SQLStore{db: db}
}

func (s *SQLStore) UpsertDocument(ctx context.Context, doc Document) (Document, error) {
	embRaw, err := json.Marshal(doc.Embedding)
	if err != nil {
		return Document{}, err
	}
	metaRaw := []byte("{}")
	if len(doc.Metadata) > 0 {
		metaRaw, err = json.Marshal(doc.Metadata)
		if err != nil {
			return Document{}, err
		}
	}
	err = s.db.QueryRowContext(ctx, `
		INSERT INTO rag_documents (tenant_id, kb_version, doc_key, title, content, embedding, metadata)
		VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7::jsonb)
		ON CONFLICT (tenant_id, kb_version, doc_key) DO UPDATE SET
			title = EXCLUDED.title,
			content = EXCLUDED.content,
			embedding = EXCLUDED.embedding,
			metadata = EXCLUDED.metadata,
			updated_at = NOW()
		RETURNING id::text, created_at
	`, doc.TenantID, doc.KBVersion, doc.DocKey, doc.Title, doc.Content, string(embRaw), string(metaRaw)).Scan(&doc.ID, &doc.CreatedAt)
	return doc, err
}

func (s *SQLStore) GetDocument(ctx context.Context, tenantID, docID string) (Document, bool, error) {
	var d Document
	var embRaw, metaRaw []byte
	err := s.db.QueryRowContext(ctx, `
		SELECT id::text, tenant_id, kb_version, doc_key, title, content, embedding, metadata, created_at
		FROM rag_documents
		WHERE tenant_id = $1 AND id = $2::uuid
	`, tenantID, docID).Scan(&d.ID, &d.TenantID, &d.KBVersion, &d.DocKey, &d.Title, &d.Content, &embRaw, &metaRaw, &d.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Document{}, false, nil
	}
	if err != nil {
		return Document{}, false, err
	}
	_ = json.Unmarshal(embRaw, &d.Embedding)
	_ = json.Unmarshal(metaRaw, &d.Metadata)
	return d, true, nil
}

func (s *SQLStore) ListDocuments(ctx context.Context, tenantID, kbVersion string) ([]Document, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id::text, tenant_id, kb_version, doc_key, title, content, embedding, metadata, created_at
		FROM rag_documents
		WHERE tenant_id = $1 AND kb_version = $2
		ORDER BY doc_key ASC
	`, tenantID, kbVersion)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Document
	for rows.Next() {
		var d Document
		var embRaw, metaRaw []byte
		if scanErr := rows.Scan(&d.ID, &d.TenantID, &d.KBVersion, &d.DocKey, &d.Title, &d.Content, &embRaw, &metaRaw, &d.CreatedAt); scanErr != nil {
			return nil, scanErr
		}
		_ = json.Unmarshal(embRaw, &d.Embedding)
		_ = json.Unmarshal(metaRaw, &d.Metadata)
		out = append(out, d)
	}
	return out, rows.Err()
}

func (s *SQLStore) Grant(ctx context.Context, tenantID, docID, principalRef, relation string) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO rag_acl_tuples (tenant_id, doc_id, principal_ref, relation)
		VALUES ($1, $2::uuid, $3, $4)
		ON CONFLICT (tenant_id, doc_id, principal_ref, relation) DO NOTHING
	`, tenantID, docID, principalRef, relation)
	return err
}

func (s *SQLStore) Revoke(ctx context.Context, tenantID, docID, principalRef, relation string) error {
	_, err := s.db.ExecContext(ctx, `
		DELETE FROM rag_acl_tuples
		WHERE tenant_id = $1 AND doc_id = $2::uuid AND principal_ref = $3 AND relation = $4
	`, tenantID, docID, principalRef, relation)
	return err
}

func (s *SQLStore) CanView(ctx context.Context, tenantID string, principals []string, docID string) (bool, error) {
	if len(principals) == 0 {
		return false, nil
	}
	var exists bool
	err := s.db.QueryRowContext(ctx, `
		SELECT EXISTS (
			SELECT 1
			FROM rag_acl_tuples t
			JOIN rag_documents d ON d.id = t.doc_id
			WHERE t.tenant_id = $1
			  AND d.tenant_id = $1
			  AND t.doc_id = $2::uuid
			  AND t.relation = 'viewer'
			  AND t.principal_ref = ANY($3)
		)
	`, tenantID, docID, principals).Scan(&exists)
	return exists, err
}

func (s *SQLStore) EffectiveACLDigest(ctx context.Context, tenantID string, principals []string, kbVersion string) (string, error) {
	if len(principals) == 0 {
		sum := sha256.Sum256([]byte(tenantID + "|" + kbVersion + "|none"))
		return hex.EncodeToString(sum[:]), nil
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT t.doc_id::text || ':' || t.principal_ref
		FROM rag_acl_tuples t
		JOIN rag_documents d ON d.id = t.doc_id
		WHERE t.tenant_id = $1
		  AND d.tenant_id = $1
		  AND d.kb_version = $2
		  AND t.relation = 'viewer'
		  AND t.principal_ref = ANY($3)
		ORDER BY 1 ASC
	`, tenantID, kbVersion, principals)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	var pairs []string
	for rows.Next() {
		var p string
		if scanErr := rows.Scan(&p); scanErr != nil {
			return "", scanErr
		}
		pairs = append(pairs, p)
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte(tenantID + "|" + kbVersion + "|" + strings.Join(pairs, ",")))
	return hex.EncodeToString(sum[:]), nil
}

func (s *SQLStore) GetSemanticCache(ctx context.Context, cacheKey string) (string, bool, error) {
	var raw []byte
	err := s.db.QueryRowContext(ctx, `
		SELECT response_json
		FROM rag_semantic_cache
		WHERE cache_key = $1
	`, cacheKey).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	var payload struct {
		Answer string `json:"answer"`
	}
	_ = json.Unmarshal(raw, &payload)
	return payload.Answer, true, nil
}

func (s *SQLStore) PutSemanticCache(ctx context.Context, cacheKey, tenantID, kbVersion, modelID, promptVersion, aclDigest, answer string) error {
	raw, _ := json.Marshal(map[string]string{"answer": answer})
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO rag_semantic_cache (cache_key, tenant_id, kb_version, model_id, prompt_version, acl_digest, response_json)
		VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb)
		ON CONFLICT (cache_key) DO UPDATE SET response_json = EXCLUDED.response_json
	`, cacheKey, tenantID, kbVersion, modelID, promptVersion, aclDigest, string(raw))
	return err
}
