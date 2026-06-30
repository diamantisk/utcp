-- Create sessions table
CREATE TABLE IF NOT EXISTS sessions (
    session_id VARCHAR(255) PRIMARY KEY,
    user_id VARCHAR(255) NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
    tenant_id VARCHAR(255) NOT NULL,
    refresh_token_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ NOT NULL,
    last_accessed TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    revoked BOOLEAN NOT NULL DEFAULT false,
    user_agent TEXT,
    ip_address VARCHAR(45)
);

-- Indexes for fast lookups
CREATE INDEX idx_sessions_user ON sessions(user_id);
CREATE INDEX idx_sessions_tenant ON sessions(tenant_id);
CREATE INDEX idx_sessions_expires ON sessions(expires_at) WHERE revoked = false;
CREATE INDEX idx_sessions_revoked ON sessions(revoked) WHERE revoked = false;
CREATE INDEX idx_sessions_token_hash ON sessions(refresh_token_hash);

-- Add comment
COMMENT ON TABLE sessions IS 'Active user sessions with refresh token tracking';
