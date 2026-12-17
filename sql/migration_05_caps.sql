-- GPUB — migration 05 (v2.2): capabilities. Applied AFTER schema.sql + migrations 01-03 (04, the audit chain, is optional).
-- Additive only; nothing dropped, nothing deleted. Safe to re-run. With the defaults below a 2.1 mesh behaves exactly as before.
--
-- A GPU "has" things: Ollama and the models pulled into it, base weights on its disk, a vLLM build. A queued job can say
-- what it needs (queue.needs); the queue then only places it on a GPU that has all of it, so target 'any' means "any GPU
-- that can run this", not "the first free GPU". What a GPU has comes from two places:
--   * resources.caps: fixed entries an admin writes here (e.g. '{vllm,qsfp}'); always counted;
--   * the host agent's report (telemetry.agent->'caps'): Ollama models and listed directories, refreshed every few
--     minutes by the agent itself, so the list follows pulls and deletes. Counted only while the agent's report is fresh.

ALTER TABLE resources ADD COLUMN IF NOT EXISTS caps  text[] NOT NULL DEFAULT '{}';   -- fixed capabilities (admin-set)
ALTER TABLE queue     ADD COLUMN IF NOT EXISTS needs text[] NOT NULL DEFAULT '{}';   -- every entry must be on the GPU it runs on
