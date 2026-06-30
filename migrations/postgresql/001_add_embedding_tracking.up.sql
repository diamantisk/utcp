-- Migration: Add embedding model tracking to context_events table
-- Description: Adds embedding_model and embedding_version columns to track which
--              embedding model generated each event's embedding vector. This enables
--              session-level model consistency validation and future migrations.
-- Date: 2025-01-07
-- Version: 001

-- Add embedding_model column to track which model generated the embedding
-- Examples: "fastembed:all-MiniLM-L6-v2", "openai:text-embedding-3-small", "hash:384"
ALTER TABLE context_events
ADD COLUMN IF NOT EXISTS embedding_model VARCHAR(255);

-- Add embedding_version column for future migration support
-- Format: "v1", "v2", etc.
ALTER TABLE context_events
ADD COLUMN IF NOT EXISTS embedding_version VARCHAR(50);

-- Create index for querying by model (useful for analytics and migrations)
CREATE INDEX IF NOT EXISTS idx_context_events_embedding_model
ON context_events(embedding_model)
WHERE embedding_model IS NOT NULL;

-- Add comment for documentation
COMMENT ON COLUMN context_events.embedding_model IS
'Embedding model that generated this event vector (e.g., fastembed:all-MiniLM-L6-v2)';

COMMENT ON COLUMN context_events.embedding_version IS
'Embedding model version for future migration support (e.g., v1)';
