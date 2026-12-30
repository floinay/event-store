-- A projection handler updates its model and publishes its full scope snapshot
-- in the same transaction as its durable inbox/checkpoint. Revisions are per
-- generation and scope, serialized by the snapshot row, not event_number.
CREATE TABLE projection_runtime.feed_snapshots (
  projection_name text NOT NULL, generation_id uuid NOT NULL, scope_key text NOT NULL,
  revision bigint NOT NULL CHECK (revision > 0), state jsonb NOT NULL,
  PRIMARY KEY (projection_name,generation_id,scope_key),
  FOREIGN KEY (projection_name,generation_id) REFERENCES projection_runtime.generations,
  CHECK (length(scope_key) BETWEEN 1 AND 256)
);
CREATE TABLE projection_runtime.feed_changes (
  projection_name text NOT NULL, generation_id uuid NOT NULL, scope_key text NOT NULL,
  revision bigint NOT NULL CHECK (revision > 0), state jsonb NOT NULL,
  PRIMARY KEY (projection_name,generation_id,scope_key,revision),
  FOREIGN KEY (projection_name,generation_id,scope_key) REFERENCES projection_runtime.feed_snapshots
);
GRANT SELECT,INSERT,UPDATE,DELETE ON projection_runtime.feed_snapshots,projection_runtime.feed_changes TO projection_worker;
