-- Migration 0011: Phase 4 RAG documents, document-level ReBAC ACL tuples, and isolated semantic cache
-- Reference: docs/adr/0017-phase4-oss-assembly-mcp-otlp-and-acl-rag.md

CREATE TABLE IF NOT EXISTS rag_documents (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id   TEXT NOT NULL,
    kb_version  TEXT NOT NULL DEFAULT 'v1',
    doc_key     TEXT NOT NULL,
    title       TEXT NOT NULL DEFAULT '',
    content     TEXT NOT NULL,
    embedding   JSONB NOT NULL DEFAULT '[]'::jsonb,
    metadata    JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_rag_documents_tenant_kb_key UNIQUE (tenant_id, kb_version, doc_key)
);

CREATE INDEX IF NOT EXISTS idx_rag_documents_tenant_kb ON rag_documents (tenant_id, kb_version);

CREATE TABLE IF NOT EXISTS rag_acl_tuples (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id     TEXT NOT NULL,
    doc_id        UUID NOT NULL REFERENCES rag_documents(id) ON DELETE CASCADE,
    principal_ref TEXT NOT NULL,
    relation      TEXT NOT NULL DEFAULT 'viewer',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_rag_acl_tuple UNIQUE (tenant_id, doc_id, principal_ref, relation)
);

CREATE INDEX IF NOT EXISTS idx_rag_acl_lookup ON rag_acl_tuples (tenant_id, doc_id, principal_ref, relation);

CREATE TABLE IF NOT EXISTS rag_semantic_cache (
    cache_key      TEXT PRIMARY KEY,
    tenant_id      TEXT NOT NULL,
    kb_version     TEXT NOT NULL,
    model_id       TEXT NOT NULL,
    prompt_version TEXT NOT NULL,
    acl_digest     TEXT NOT NULL,
    response_json  JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_rag_semantic_cache_tenant ON rag_semantic_cache (tenant_id, kb_version, created_at DESC);
