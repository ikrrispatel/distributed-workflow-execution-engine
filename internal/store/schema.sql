CREATE TABLE IF NOT EXISTS workflow_definitions (
  name TEXT NOT NULL,
  version TEXT NOT NULL,
  definition JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (name, version)
);

CREATE TABLE IF NOT EXISTS workflow_instances (
  id TEXT PRIMARY KEY,
  definition_name TEXT NOT NULL,
  definition_version TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('pending','running','succeeded','failed','cancelled','dead_lettered')),
  idempotency_key TEXT UNIQUE,
  state_version BIGINT NOT NULL DEFAULT 1,
  created_at TIMESTAMPTZ NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL,
  FOREIGN KEY (definition_name, definition_version) REFERENCES workflow_definitions(name, version)
);

CREATE TABLE IF NOT EXISTS task_instances (
  workflow_id TEXT NOT NULL REFERENCES workflow_instances(id) ON DELETE CASCADE,
  task_id TEXT NOT NULL,
  handler TEXT NOT NULL,
  dependencies JSONB NOT NULL DEFAULT '[]' CHECK (jsonb_typeof(dependencies) = 'array'),
  capabilities JSONB NOT NULL DEFAULT '[]' CHECK (jsonb_typeof(capabilities) = 'array'),
  priority INTEGER NOT NULL DEFAULT 0,
  deadline TIMESTAMPTZ,
  timeout_ns BIGINT NOT NULL DEFAULT 0,
  retry_policy JSONB NOT NULL,
  input JSONB,
  output JSONB,
  state TEXT NOT NULL CHECK (state IN ('pending','ready','claimed','running','succeeded','failed','retry_scheduled','cancelled','timed_out','dead_lettered')),
  state_version BIGINT NOT NULL DEFAULT 1 CHECK (state_version > 0),
  attempt INTEGER NOT NULL DEFAULT 0 CHECK (attempt >= 0),
  next_run_at TIMESTAMPTZ NOT NULL,
  lease_owner TEXT,
  lease_attempt_id TEXT,
  lease_expires_at TIMESTAMPTZ,
  fencing_token BIGINT NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
  last_error TEXT,
  PRIMARY KEY (workflow_id, task_id)
);

CREATE INDEX IF NOT EXISTS task_ready_scan ON task_instances(state, next_run_at, priority DESC, deadline);
CREATE INDEX IF NOT EXISTS task_workflow_state ON task_instances(workflow_id, state);
CREATE INDEX IF NOT EXISTS task_lease_expiry ON task_instances(lease_expires_at) WHERE lease_expires_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS execution_attempts (
  id TEXT PRIMARY KEY,
  workflow_id TEXT NOT NULL,
  task_id TEXT NOT NULL,
  worker_id TEXT NOT NULL,
  fencing_token BIGINT NOT NULL,
  attempt_number INTEGER NOT NULL,
  started_at TIMESTAMPTZ NOT NULL,
  finished_at TIMESTAMPTZ,
  state TEXT NOT NULL CHECK (state IN ('running','succeeded','failed','expired')),
  error TEXT
);

CREATE TABLE IF NOT EXISTS execution_events (
  sequence BIGSERIAL PRIMARY KEY,
  workflow_id TEXT NOT NULL REFERENCES workflow_instances(id) ON DELETE CASCADE,
  task_id TEXT,
  event_type TEXT NOT NULL,
  payload JSONB,
  created_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS execution_events_workflow ON execution_events(workflow_id, sequence);

CREATE TABLE IF NOT EXISTS worker_registrations (
  worker_id TEXT PRIMARY KEY,
  capabilities JSONB NOT NULL DEFAULT '[]',
  concurrency INTEGER NOT NULL CHECK (concurrency > 0),
  last_heartbeat TIMESTAMPTZ NOT NULL,
  active INTEGER NOT NULL DEFAULT 0
);
