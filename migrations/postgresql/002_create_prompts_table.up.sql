-- Migration: Create prompts table for PostgresPromptBackend
-- Description: Creates the prompts table for storing versioned prompt templates
--              with namespace organization, multi-tenancy, and full-text search
-- Date: 2025-01-07
-- Version: 002

-- Create prompts table
CREATE TABLE IF NOT EXISTS prompts (
    id UUID PRIMARY KEY,
    namespace VARCHAR(255) NOT NULL,
    name VARCHAR(255) NOT NULL,
    version INTEGER NOT NULL,
    content TEXT NOT NULL,
    variables JSONB DEFAULT '[]',
    tenant_id VARCHAR(255),
    description TEXT,
    tags TEXT[],
    model_hints TEXT[],
    performance_score REAL CHECK (performance_score >= 0.0 AND performance_score <= 1.0),
    usage_count BIGINT DEFAULT 0 CHECK (usage_count >= 0),
    author VARCHAR(255),
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    is_deleted BOOLEAN DEFAULT FALSE,

    -- Unique constraint: one version per namespace/name/tenant combination
    CONSTRAINT unique_prompt_version UNIQUE(namespace, name, version, tenant_id)
);

-- Index for listing prompts by namespace and tenant (fast list operations)
CREATE INDEX idx_prompts_namespace_name
ON prompts (namespace, name, tenant_id)
WHERE NOT is_deleted;

-- Index for latest version queries (most common use case)
CREATE INDEX idx_prompts_latest_version
ON prompts (namespace, name, tenant_id, version DESC)
WHERE NOT is_deleted;

-- Index for tenant-specific queries
CREATE INDEX idx_prompts_tenant
ON prompts (tenant_id, namespace)
WHERE NOT is_deleted AND tenant_id IS NOT NULL;

-- Full-text search index for content/description
CREATE INDEX idx_prompts_search
ON prompts USING gin(to_tsvector('english', coalesce(description, '') || ' ' || coalesce(content, '')))
WHERE NOT is_deleted;

-- Index for analytics (usage tracking)
CREATE INDEX idx_prompts_usage
ON prompts (usage_count DESC, namespace)
WHERE NOT is_deleted;

-- Comments for documentation
COMMENT ON TABLE prompts IS
'Stores versioned prompt templates with namespace organization and multi-tenancy support';

COMMENT ON COLUMN prompts.namespace IS
'Namespace for grouping prompts (e.g., "summarization", "translation", "analysis")';

COMMENT ON COLUMN prompts.name IS
'Prompt name within namespace (e.g., "general", "technical", "action-items")';

COMMENT ON COLUMN prompts.version IS
'Version number, auto-incremented (1, 2, 3...)';

COMMENT ON COLUMN prompts.variables IS
'Array of variable names extracted from template (e.g., ["context", "focus"])';

COMMENT ON COLUMN prompts.tenant_id IS
'Optional tenant ID for multi-tenancy (NULL = global prompt)';

COMMENT ON COLUMN prompts.performance_score IS
'User feedback score between 0.0 and 1.0';

COMMENT ON COLUMN prompts.usage_count IS
'Number of times this prompt has been retrieved/rendered';

COMMENT ON COLUMN prompts.is_deleted IS
'Soft delete flag (true = deleted but kept for history)';
