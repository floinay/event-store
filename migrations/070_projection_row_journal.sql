-- Incremental, generation-scoped collections. State and journal are updated
-- within the same projection transaction as the inbox and checkpoint.
CREATE TABLE projection_runtime.row_heads (
  projection_name text NOT NULL, generation_id uuid NOT NULL, scope_key text NOT NULL,
  revision bigint NOT NULL DEFAULT 0 CHECK (revision >= 0),
  floor bigint NOT NULL DEFAULT 0 CHECK (floor >= 0 AND floor <= revision),
  PRIMARY KEY (projection_name,generation_id,scope_key),
  FOREIGN KEY (projection_name,generation_id) REFERENCES projection_runtime.generations,
  CHECK (length(scope_key) BETWEEN 1 AND 256)
);
CREATE TABLE projection_runtime.row_values (
  projection_name text NOT NULL, generation_id uuid NOT NULL, scope_key text NOT NULL,
  entity_id text COLLATE "C" NOT NULL CHECK (length(entity_id) BETWEEN 1 AND 256),
  revision bigint NOT NULL CHECK (revision > 0), state jsonb NOT NULL,
  PRIMARY KEY (projection_name,generation_id,scope_key,entity_id),
  FOREIGN KEY (projection_name,generation_id,scope_key) REFERENCES projection_runtime.row_heads
);
CREATE TABLE projection_runtime.row_journal (
  projection_name text NOT NULL, generation_id uuid NOT NULL, scope_key text NOT NULL,
  revision bigint NOT NULL CHECK (revision > 0), entity_id text NOT NULL,
  kind text NOT NULL CHECK (kind IN ('upsert','delete')), state jsonb,
  CHECK ((kind='upsert' AND state IS NOT NULL) OR (kind='delete' AND state IS NULL)),
  PRIMARY KEY (projection_name,generation_id,scope_key,revision),
  FOREIGN KEY (projection_name,generation_id,scope_key) REFERENCES projection_runtime.row_heads
);
CREATE TABLE projection_runtime.row_snapshots (
  snapshot_id uuid PRIMARY KEY, projection_name text NOT NULL, generation_id uuid NOT NULL, scope_key text NOT NULL,
  revision bigint NOT NULL CHECK (revision >= 0), expires_at timestamptz NOT NULL,
  FOREIGN KEY (projection_name,generation_id,scope_key) REFERENCES projection_runtime.row_heads
);
CREATE INDEX row_snapshots_binding ON projection_runtime.row_snapshots(projection_name,generation_id,scope_key,expires_at);
CREATE TABLE projection_runtime.row_snapshot_values (
  snapshot_id uuid NOT NULL REFERENCES projection_runtime.row_snapshots ON DELETE CASCADE,
  entity_id text COLLATE "C" NOT NULL, revision bigint NOT NULL CHECK (revision > 0), state jsonb NOT NULL,
  PRIMARY KEY (snapshot_id,entity_id)
);
GRANT SELECT,INSERT,UPDATE,DELETE ON projection_runtime.row_heads,projection_runtime.row_values,projection_runtime.row_journal,projection_runtime.row_snapshots,projection_runtime.row_snapshot_values TO projection_worker;
