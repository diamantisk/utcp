-- Initial schema for Storage Metadata Service

-- Upload sessions table
CREATE TABLE upload_sessions (
    session_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    -- File identification
    s3_key TEXT NOT NULL,
    filename TEXT NOT NULL,
    size_bytes BIGINT,
    content_type TEXT NOT NULL,

    -- Backend information
    backend_id TEXT NOT NULL,
    bucket TEXT NOT NULL,

    -- Scope and ownership
    tenant_id TEXT,
    flow_session_id TEXT,
    user_id TEXT NOT NULL,
    scope TEXT NOT NULL CHECK (scope IN ('global', 'tenant', 'session')),

    -- Status tracking
    status TEXT NOT NULL CHECK (status IN ('initialized', 'url_generated', 'uploading', 'completed', 'failed', 'expired')),
    progress REAL DEFAULT 0.0 CHECK (progress >= 0.0 AND progress <= 1.0),

    -- Timestamps
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    expires_at TIMESTAMP WITH TIME ZONE NOT NULL,
    verified_at TIMESTAMP WITH TIME ZONE,

    -- Metadata
    metadata JSONB,
    callback_webhook_url TEXT
);

-- Indexes for upload_sessions
CREATE INDEX idx_upload_sessions_tenant ON upload_sessions(tenant_id) WHERE tenant_id IS NOT NULL;
CREATE INDEX idx_upload_sessions_flow ON upload_sessions(flow_session_id) WHERE flow_session_id IS NOT NULL;
CREATE INDEX idx_upload_sessions_user ON upload_sessions(user_id);
CREATE INDEX idx_upload_sessions_status ON upload_sessions(status);
CREATE INDEX idx_upload_sessions_expires ON upload_sessions(expires_at);
CREATE INDEX idx_upload_sessions_scope ON upload_sessions(scope, tenant_id, flow_session_id);

-- File ownership table
CREATE TABLE file_ownership (
    file_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    -- S3 location
    s3_key TEXT NOT NULL UNIQUE,
    backend_id TEXT NOT NULL,
    bucket TEXT NOT NULL,

    -- File metadata
    filename TEXT NOT NULL,
    size_bytes BIGINT NOT NULL,
    content_type TEXT NOT NULL,
    etag TEXT,

    -- Ownership and scope
    tenant_id TEXT,
    flow_session_id TEXT,
    user_id TEXT NOT NULL,
    scope TEXT NOT NULL CHECK (scope IN ('global', 'tenant', 'session')),

    -- Session reference
    session_id UUID REFERENCES upload_sessions(session_id),

    -- Status
    status TEXT NOT NULL CHECK (status IN ('active', 'deleted', 'archived')),

    -- Timestamps
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    verified_at TIMESTAMP WITH TIME ZONE NOT NULL,
    deleted_at TIMESTAMP WITH TIME ZONE,

    -- Metadata
    metadata JSONB,

    -- Cleanup policy
    cleanup_policy TEXT,
    cleanup_after TIMESTAMP WITH TIME ZONE
);

-- Indexes for file_ownership
CREATE INDEX idx_file_ownership_tenant ON file_ownership(tenant_id) WHERE tenant_id IS NOT NULL;
CREATE INDEX idx_file_ownership_flow ON file_ownership(flow_session_id) WHERE flow_session_id IS NOT NULL;
CREATE INDEX idx_file_ownership_user ON file_ownership(user_id);
CREATE INDEX idx_file_ownership_scope ON file_ownership(scope, tenant_id, flow_session_id);
CREATE INDEX idx_file_ownership_status ON file_ownership(status);
CREATE INDEX idx_file_ownership_cleanup ON file_ownership(cleanup_after) WHERE cleanup_after IS NOT NULL;

-- Audit log table
CREATE TABLE audit_log (
    log_id BIGSERIAL PRIMARY KEY,

    -- Event information
    event_type TEXT NOT NULL,
    resource_type TEXT NOT NULL,
    resource_id TEXT NOT NULL,

    -- Actor
    tenant_id TEXT,
    user_id TEXT,
    flow_session_id TEXT,

    -- Action details
    action TEXT NOT NULL,
    details JSONB,

    -- Result
    success BOOLEAN NOT NULL,
    error_message TEXT,

    -- Timestamp
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- Indexes for audit_log
CREATE INDEX idx_audit_log_tenant ON audit_log(tenant_id);
CREATE INDEX idx_audit_log_user ON audit_log(user_id);
CREATE INDEX idx_audit_log_resource ON audit_log(resource_type, resource_id);
CREATE INDEX idx_audit_log_created ON audit_log(created_at);
CREATE INDEX idx_audit_log_event ON audit_log(event_type);
