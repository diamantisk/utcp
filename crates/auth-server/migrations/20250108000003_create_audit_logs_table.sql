-- Create audit_logs table
CREATE TABLE IF NOT EXISTS audit_logs (
    id UUID PRIMARY KEY,
    timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    event_type JSONB NOT NULL,
    user_id VARCHAR(255),
    session_id VARCHAR(255),
    tenant_id VARCHAR(255),
    ip_address VARCHAR(45),
    user_agent TEXT,
    success BOOLEAN NOT NULL,
    error_message TEXT,
    metadata JSONB NOT NULL DEFAULT '{}'
);

-- Indexes for querying audit logs
CREATE INDEX idx_audit_timestamp ON audit_logs(timestamp DESC);
CREATE INDEX idx_audit_user ON audit_logs(user_id);
CREATE INDEX idx_audit_session ON audit_logs(session_id);
CREATE INDEX idx_audit_tenant ON audit_logs(tenant_id);
CREATE INDEX idx_audit_event_type ON audit_logs((event_type->>'type'));
CREATE INDEX idx_audit_success ON audit_logs(success);

-- Add comment
COMMENT ON TABLE audit_logs IS 'Security audit trail for all authentication events';
