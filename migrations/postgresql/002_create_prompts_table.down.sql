-- Rollback Migration: Drop prompts table
-- Description: Removes the prompts table and all associated indexes
-- Date: 2025-01-07
-- Version: 002

-- Drop indexes first
DROP INDEX IF EXISTS idx_prompts_usage;
DROP INDEX IF EXISTS idx_prompts_search;
DROP INDEX IF EXISTS idx_prompts_tenant;
DROP INDEX IF EXISTS idx_prompts_latest_version;
DROP INDEX IF EXISTS idx_prompts_namespace_name;

-- Drop table
DROP TABLE IF EXISTS prompts;
