-- The source's event numbers are allocation order, not a commit cursor.
-- This immutable manifest contains exactly the rows visible to one statement
-- snapshot. Dense ordinal positions are safe to page and resume afterwards.
CREATE TABLE projection_runtime.source_manifests (
  projection_name text NOT NULL,
  generation_id uuid NOT NULL,
  namespace text NOT NULL CHECK (namespace ~ '^[a-z][a-z0-9-]{1,62}$'),
  event_count bigint NOT NULL CHECK (event_count >= 0),
  captured_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  ready_at timestamptz,
  PRIMARY KEY (projection_name,generation_id),
  FOREIGN KEY (projection_name,generation_id) REFERENCES projection_runtime.generations
);
CREATE TABLE projection_runtime.source_manifest_events (
  projection_name text NOT NULL,
  generation_id uuid NOT NULL,
  ordinal bigint NOT NULL CHECK (ordinal >= 0),
  event_envelope jsonb NOT NULL,
  envelope_sha256 char(64) NOT NULL CHECK (envelope_sha256 ~ '^[0-9a-f]{64}$'),
  PRIMARY KEY (projection_name,generation_id,ordinal),
  FOREIGN KEY (projection_name,generation_id) REFERENCES projection_runtime.source_manifests ON DELETE CASCADE
);

CREATE FUNCTION projection_runtime.capture_source_manifest(
  p_name text,p_generation uuid,p_namespace text,p_max_events integer
) RETURNS bigint
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE
  v_status text;
  v_namespace text;
  v_count bigint;
BEGIN
  IF p_max_events IS NULL OR p_max_events NOT BETWEEN 1 AND 1000000 THEN
    RAISE EXCEPTION 'source manifest max events must be 1..1000000';
  END IF;
  SELECT status INTO v_status FROM projection_runtime.generations
    WHERE projection_name=p_name AND generation_id=p_generation FOR UPDATE;
  IF v_status IS DISTINCT FROM 'building' THEN
    RAISE EXCEPTION 'source manifest requires building generation';
  END IF;
  SELECT namespace,event_count INTO v_namespace,v_count FROM projection_runtime.source_manifests
    WHERE projection_name=p_name AND generation_id=p_generation;
  IF FOUND THEN
    IF v_namespace IS DISTINCT FROM p_namespace THEN
      RAISE EXCEPTION 'generation is bound to another source namespace';
    END IF;
    RETURN v_count;
  END IF;
  IF EXISTS (SELECT 1 FROM projection_runtime.inbox WHERE projection_name=p_name AND generation_id=p_generation)
    OR EXISTS (SELECT 1 FROM projection_runtime.checkpoints WHERE projection_name=p_name AND generation_id=p_generation) THEN
    RAISE EXCEPTION 'source manifest requires an untouched generation';
  END IF;
  INSERT INTO projection_runtime.source_manifests(projection_name,generation_id,namespace,event_count)
    VALUES(p_name,p_generation,p_namespace,0);
  INSERT INTO projection_runtime.source_manifest_events(projection_name,generation_id,ordinal,event_envelope,envelope_sha256)
    SELECT p_name,p_generation,row_number() OVER(ORDER BY e.event_number)-1,e.event_envelope,e.envelope_sha256
    FROM event_store.events e WHERE e.namespace=p_namespace
    ORDER BY e.event_number LIMIT p_max_events+1;
  GET DIAGNOSTICS v_count=ROW_COUNT;
  IF v_count > p_max_events THEN
    RAISE EXCEPTION 'source manifest event limit exceeded';
  END IF;
  UPDATE projection_runtime.source_manifests SET event_count=v_count
    WHERE projection_name=p_name AND generation_id=p_generation;
  RETURN v_count;
END $$;
REVOKE ALL ON FUNCTION projection_runtime.capture_source_manifest(text,uuid,text,integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION projection_runtime.capture_source_manifest(text,uuid,text,integer) TO event_store_migrator;
GRANT USAGE ON SCHEMA projection_runtime TO event_store_migrator;
GRANT SELECT ON projection_runtime.source_manifests,projection_runtime.source_manifest_events TO projection_worker;
GRANT UPDATE(ready_at) ON projection_runtime.source_manifests TO projection_worker;

-- A source transport epoch is supplied by the operator from its Kafka cluster
-- identity, and persisted before initializing new live checkpoints.
CREATE TABLE projection_runtime.transport_epochs (
  projection_name text NOT NULL,
  generation_id uuid NOT NULL,
  topic_name text NOT NULL,
  cluster_epoch text NOT NULL CHECK (length(cluster_epoch) BETWEEN 1 AND 256),
  PRIMARY KEY(projection_name,generation_id,topic_name),
  FOREIGN KEY (projection_name,generation_id) REFERENCES projection_runtime.generations
);
GRANT SELECT,INSERT ON projection_runtime.transport_epochs TO projection_worker;

-- All workers with the same broker group must run the same membership.
CREATE TABLE projection_runtime.shared_transport_groups (
  group_id text NOT NULL,
  topic_name text NOT NULL,
  cluster_epoch text NOT NULL CHECK (length(cluster_epoch) BETWEEN 1 AND 256),
  delivery_name text NOT NULL,
  delivery_generation uuid NOT NULL,
  members_sha256 char(64) NOT NULL CHECK (members_sha256 ~ '^[0-9a-f]{64}$'),
  PRIMARY KEY (group_id,topic_name)
);
GRANT SELECT,INSERT ON projection_runtime.shared_transport_groups TO projection_worker;
