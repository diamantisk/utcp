-- Rollback Migration: Remove embedding model tracking from context_events table
-- Description: Reverts the addition of embedding_model and embedding_version columns
-- Date: 2025-01-07
-- Version: 001

-- Drop the index first
DROP INDEX IF EXISTS idx_context_events_embedding_model;

-- Drop the columns
ALTER TABLE context_events
DROP COLUMN IF EXISTS embedding_version;

ALTER TABLE context_events
DROP COLUMN IF EXISTS embedding_model;
