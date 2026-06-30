-- Create users table
CREATE TABLE IF NOT EXISTS users (
    user_id VARCHAR(255) PRIMARY KEY,
    username VARCHAR(255) NOT NULL,
    password_hash TEXT NOT NULL,
    tenant_id VARCHAR(255) NOT NULL,
    permissions TEXT[] NOT NULL DEFAULT '{}',
    enabled BOOLEAN NOT NULL DEFAULT true,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE(username, tenant_id)
);

-- Index for fast lookups
CREATE INDEX idx_users_tenant ON users(tenant_id);
CREATE INDEX idx_users_username_tenant ON users(username, tenant_id);
CREATE INDEX idx_users_enabled ON users(enabled) WHERE enabled = true;

-- Add comment
COMMENT ON TABLE users IS 'User accounts with multi-tenancy support';
