-- The control-plane schema. Every timestamp is milliseconds since the Unix
-- epoch on the database clock, the one clock each comparison reads.

CREATE FUNCTION lifecycle_operation_timeout_millis() RETURNS bigint LANGUAGE sql STABLE AS $$
    SELECT COALESCE(NULLIF(current_setting('sleepypods.operation_timeout_ms', true), '')::bigint, 600000);
$$;

CREATE TABLE workload_class_versions (
    class_id text NOT NULL,
    version bigint NOT NULL CHECK (version >= 0),
    manifest_template jsonb NOT NULL,
    value_schema jsonb NOT NULL,
    sleep_policy jsonb NOT NULL,
    exclusivity_keys jsonb NOT NULL,
    PRIMARY KEY (class_id, version)
);

CREATE TABLE instances (
    instance_id text PRIMARY KEY,
    workload_class_id text NOT NULL,
    workload_class_version bigint NOT NULL CHECK (workload_class_version >= 0),
    values jsonb NOT NULL,
    state text NOT NULL
        CHECK (state IN ('cold', 'waking', 'running', 'draining', 'failed', 'deleting')),
    generation bigint NOT NULL CHECK (generation >= 0),
    FOREIGN KEY (workload_class_id, workload_class_version)
        REFERENCES workload_class_versions (class_id, version)
);
CREATE INDEX instances_deleting_work_idx ON instances (instance_id) WHERE state = 'deleting';

-- The last generation each instance ID used. It outlives the instance, so a
-- re-created ID starts above every generation a stale caller could hold.
CREATE TABLE instance_generation_watermarks (
    instance_id text PRIMARY KEY,
    last_generation bigint NOT NULL CHECK (last_generation >= 0)
);
CREATE FUNCTION retain_instance_generation() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE previous_generation bigint;
BEGIN
    IF TG_OP = 'INSERT' THEN
        INSERT INTO instance_generation_watermarks (instance_id, last_generation)
            VALUES (NEW.instance_id, NEW.generation)
            ON CONFLICT (instance_id) DO NOTHING;
        IF FOUND THEN RETURN NEW; END IF;
        SELECT last_generation INTO previous_generation FROM instance_generation_watermarks
            WHERE instance_id = NEW.instance_id FOR UPDATE;
        NEW.generation := GREATEST(NEW.generation, previous_generation + 1);
    END IF;
    INSERT INTO instance_generation_watermarks (instance_id, last_generation)
        VALUES (NEW.instance_id, NEW.generation)
        ON CONFLICT (instance_id) DO UPDATE
        SET last_generation = GREATEST(instance_generation_watermarks.last_generation, EXCLUDED.last_generation);
    RETURN NEW;
END $$;
CREATE TRIGGER retain_instance_generation BEFORE INSERT OR UPDATE OF generation ON instances
    FOR EACH ROW EXECUTE FUNCTION retain_instance_generation();

-- Index fixed-width bytes, even for incompressible text. Conversion to
-- UTF-8 is fixed for the lifetime of this database. Keep the full text for
-- equality checks and never resolve an owner from the digest alone.
CREATE FUNCTION storage_digest(value text) RETURNS bytea
    LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT sha256(convert_to(value, 'UTF8'))
$$;

CREATE TABLE route_bindings (
    route_binding_id text PRIMARY KEY,
    instance_id text NOT NULL REFERENCES instances (instance_id) ON DELETE CASCADE,
    identity_key text NOT NULL,
    identity_kind text NOT NULL CHECK (identity_kind IN ('http', 'sni')),
    host_kind text NOT NULL CHECK (host_kind IN ('exact', 'wildcard_suffix')),
    host text NOT NULL,
    path_prefix text,
    CHECK (identity_kind = 'http' OR path_prefix IS NULL)
);
CREATE UNIQUE INDEX route_bindings_identity_key_key ON route_bindings (storage_digest(identity_key));
CREATE INDEX route_bindings_instance_id_idx ON route_bindings (instance_id);
CREATE INDEX route_bindings_identity_lookup_idx ON route_bindings (identity_kind, host_kind, host);

CREATE TABLE materializations (
    materialization_id text PRIMARY KEY,
    instance_id text NOT NULL REFERENCES instances (instance_id) ON DELETE CASCADE,
    instance_generation bigint NOT NULL CHECK (instance_generation >= 0),
    -- The incarnation the projection renders; fixed from Pending to Deleting.
    projection_generation bigint NOT NULL CHECK (projection_generation >= 0),
    cluster_id text NOT NULL,
    namespace text NOT NULL,
    state text NOT NULL CHECK (state IN ('pending', 'ready', 'deleting', 'deleted')),
    -- The ready backend's Service address and its Pod address, which is the
    -- ready endpoint's IP and port, IPv6 bracketed.
    backend_uri text,
    backend_address text,
    rendered_objects jsonb NOT NULL,
    exclusivity_keys jsonb NOT NULL,
    reconcile_owner text,
    reconcile_lease_expires_at_unix_millis bigint,
    reconcile_attempt bigint NOT NULL DEFAULT 0 CHECK (reconcile_attempt >= 0),
    -- Changes only with the state, and drives backlog age.
    state_entered_at_unix_millis bigint NOT NULL DEFAULT (extract(epoch from clock_timestamp()) * 1000)::bigint,
    -- Orders due work; a failure moves it past a backoff.
    next_attempt_at_unix_millis bigint NOT NULL DEFAULT (extract(epoch from clock_timestamp()) * 1000)::bigint,
    -- The sleep grace deadline, apart from queue position.
    drain_not_before_unix_millis bigint NOT NULL DEFAULT 0,
    operation_deadline_unix_millis bigint NOT NULL
        DEFAULT ((extract(epoch from clock_timestamp()) * 1000)::bigint + lifecycle_operation_timeout_millis()),
    failure_count integer NOT NULL DEFAULT 0 CHECK (failure_count >= 0),
    failure_kind text CHECK (failure_kind IN ('transient', 'permanent', 'deadline')),
    failure_message text NOT NULL DEFAULT '' CHECK (octet_length(failure_message) <= 2048),
    failure_requires_cleanup boolean NOT NULL DEFAULT false,
    wake_failure_message text NOT NULL DEFAULT '' CHECK (octet_length(wake_failure_message) <= 2048),
    UNIQUE (instance_id, cluster_id, namespace),
    CHECK ((reconcile_owner IS NULL) = (reconcile_lease_expires_at_unix_millis IS NULL))
);
CREATE INDEX materializations_claim_idx
    ON materializations (state, next_attempt_at_unix_millis, materialization_id)
    WHERE state IN ('pending', 'deleting');

CREATE FUNCTION reset_materialization_schedule() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (NEW.state IS DISTINCT FROM OLD.state AND NEW.state IN ('pending', 'deleting'))
        OR NEW.instance_generation IS DISTINCT FROM OLD.instance_generation THEN
        IF NEW.state = 'pending' THEN NEW.wake_failure_message = ''; END IF;
        NEW.failure_requires_cleanup = false;
        NEW.failure_count = 0;
        NEW.failure_kind = NULL;
        NEW.failure_message = '';
        NEW.operation_deadline_unix_millis = GREATEST((extract(epoch from clock_timestamp()) * 1000)::bigint, NEW.drain_not_before_unix_millis) + lifecycle_operation_timeout_millis();
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER materialization_schedule BEFORE UPDATE ON materializations
    FOR EACH ROW EXECUTE FUNCTION reset_materialization_schedule();

CREATE FUNCTION track_materialization_state_age() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state IS DISTINCT FROM OLD.state THEN
        NEW.state_entered_at_unix_millis = (extract(epoch from clock_timestamp()) * 1000)::bigint;
        IF NEW.next_attempt_at_unix_millis = OLD.next_attempt_at_unix_millis THEN
            NEW.next_attempt_at_unix_millis = NEW.state_entered_at_unix_millis;
        END IF;
        IF NEW.state <> 'deleting' THEN NEW.drain_not_before_unix_millis = 0; END IF;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER materialization_state_age BEFORE UPDATE ON materializations
    FOR EACH ROW EXECUTE FUNCTION track_materialization_state_age();

-- A wake accepted while its instance drains, promoted when the drain finishes.
CREATE TABLE deferred_wake_intents (
    instance_id text PRIMARY KEY REFERENCES instances (instance_id) ON DELETE CASCADE,
    instance_generation bigint NOT NULL,
    projection_generation bigint NOT NULL,
    cluster_id text NOT NULL,
    namespace text NOT NULL,
    rendered_objects jsonb NOT NULL,
    exclusivity_keys jsonb NOT NULL
);

-- The Kubernetes objects and exclusivity keys each live materialization holds.
-- A trigger keeps them in step with every state, ref or key change, including
-- force operations and cascading deletes.
CREATE TABLE materialization_object_reservations (
    cluster_id text NOT NULL,
    api_group text NOT NULL,
    kind text NOT NULL,
    namespace text NOT NULL,
    name text NOT NULL,
    materialization_id text NOT NULL REFERENCES materializations ON DELETE CASCADE ON UPDATE CASCADE,
    PRIMARY KEY (cluster_id, api_group, kind, namespace, name)
);
CREATE INDEX materialization_object_reservations_owner_idx
    ON materialization_object_reservations (materialization_id);
CREATE TABLE materialization_key_reservations (
    cluster_id text NOT NULL,
    namespace text NOT NULL,
    key_name text NOT NULL,
    key_value text NOT NULL,
    materialization_id text NOT NULL REFERENCES materializations ON DELETE CASCADE ON UPDATE CASCADE,
    -- Four fixed-size components give each field an unambiguous boundary.
    reservation_digest bytea GENERATED ALWAYS AS (
        storage_digest(cluster_id) || storage_digest(namespace) ||
        storage_digest(key_name) || storage_digest(key_value)
    ) STORED PRIMARY KEY
);
CREATE INDEX materialization_key_reservations_owner_idx
    ON materialization_key_reservations (materialization_id);

CREATE FUNCTION sync_materialization_reservations() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    ref record;
    owner_id text;
    owner_generation bigint;
BEGIN
    -- Lease renewals and scheduling do not rewrite the reservations.
    IF TG_OP = 'UPDATE' AND NEW.state = OLD.state
        AND NEW.rendered_objects = OLD.rendered_objects
        AND NEW.exclusivity_keys = OLD.exclusivity_keys
        AND NEW.cluster_id = OLD.cluster_id AND NEW.namespace = OLD.namespace THEN
        RETURN NEW;
    END IF;
    DELETE FROM materialization_object_reservations WHERE materialization_id = NEW.materialization_id;
    DELETE FROM materialization_key_reservations WHERE materialization_id = NEW.materialization_id;
    IF NEW.state = 'deleted' THEN RETURN NEW; END IF;
    -- Every acquirer takes references in one order, so two projections that
    -- share several references cannot deadlock. API versions of one group,
    -- and every namespace of a PersistentVolume, share a reservation.
    FOR ref IN
        SELECT DISTINCT
            CASE WHEN strpos(o->>'api_version', '/') > 0 THEN split_part(o->>'api_version', '/', 1) ELSE '' END AS api_group,
            o->>'kind' AS kind,
            CASE WHEN o->>'kind' = 'PersistentVolume' THEN '' ELSE o->>'namespace' END AS namespace,
            o->>'name' AS name
        FROM jsonb_array_elements(NEW.rendered_objects) o
        ORDER BY 1, 2, 3, 4
    LOOP
        INSERT INTO materialization_object_reservations
        VALUES (NEW.cluster_id, ref.api_group, ref.kind, ref.namespace, ref.name, NEW.materialization_id)
        ON CONFLICT DO NOTHING;
        IF NOT FOUND THEN
            SELECT m.instance_id INTO owner_id
            FROM materialization_object_reservations r JOIN materializations m USING (materialization_id)
            WHERE r.cluster_id = NEW.cluster_id AND r.api_group = ref.api_group
                AND r.kind = ref.kind AND r.namespace = ref.namespace AND r.name = ref.name;
            RAISE EXCEPTION USING ERRCODE = 'P0001', MESSAGE = 'rendered_object_ref_collision',
                DETAIL = format('rendered Kubernetes object ref collision: %s %s %s/%s is already owned by active materialization for instance %s', COALESCE((SELECT o->>'api_version' FROM jsonb_array_elements(NEW.rendered_objects) o WHERE o->>'kind' = ref.kind AND o->>'name' = ref.name LIMIT 1), ref.api_group), ref.kind, ref.namespace, ref.name, owner_id);
        END IF;
    END LOOP;
    FOR ref IN
        SELECT DISTINCT k->>'name' AS name, k->>'value' AS value
        FROM jsonb_array_elements(NEW.exclusivity_keys) k ORDER BY 1, 2
    LOOP
        INSERT INTO materialization_key_reservations
            (cluster_id, namespace, key_name, key_value, materialization_id)
        VALUES (NEW.cluster_id, NEW.namespace, ref.name, ref.value, NEW.materialization_id)
        ON CONFLICT DO NOTHING;
        IF NOT FOUND THEN
            SELECT m.instance_id, m.instance_generation INTO owner_id, owner_generation
            FROM materialization_key_reservations r JOIN materializations m USING (materialization_id)
            WHERE r.reservation_digest = storage_digest(NEW.cluster_id) || storage_digest(NEW.namespace)
                    || storage_digest(ref.name) || storage_digest(ref.value)
                AND r.cluster_id = NEW.cluster_id AND r.namespace = NEW.namespace
                AND r.key_name = ref.name AND r.key_value = ref.value;
            IF NOT FOUND THEN
                RAISE EXCEPTION USING ERRCODE = '23505', MESSAGE = 'reservation digest collision',
                    CONSTRAINT = 'materialization_key_reservations_pkey';
            END IF;
            RAISE EXCEPTION USING ERRCODE = 'P0001', MESSAGE = 'exclusivity_conflict',
                DETAIL = jsonb_build_object('cluster_id', NEW.cluster_id, 'namespace', NEW.namespace,
                    'key_name', ref.name, 'owner_instance_id', owner_id, 'owner_generation', owner_generation)::text;
        END IF;
    END LOOP;
    RETURN NEW;
END $$;
CREATE TRIGGER materialization_reservations
    AFTER INSERT OR UPDATE ON materializations
    FOR EACH ROW EXECUTE FUNCTION sync_materialization_reservations();

CREATE TABLE materialization_operator_audit_events (
    audit_id bigserial PRIMARY KEY,
    operation text NOT NULL,
    materialization_id text NOT NULL,
    instance_generation bigint NOT NULL,
    projection_generation bigint NOT NULL,
    state text NOT NULL,
    attempt bigint NOT NULL,
    cluster_id text,
    namespace text,
    key_name text,
    operator text NOT NULL,
    reason text NOT NULL,
    created_at_unix_millis bigint NOT NULL DEFAULT (extract(epoch from clock_timestamp()) * 1000)::bigint
);

CREATE TABLE http01_challenges (
    host text NOT NULL,
    token text NOT NULL,
    key_authorization text NOT NULL,
    expires_at_unix_millis bigint NOT NULL,
    PRIMARY KEY (host, token)
);
CREATE INDEX http01_challenges_expires_at_idx ON http01_challenges (expires_at_unix_millis);

-- A bounded transactional outbox of changes to route rule sets, read by
-- revision. Every process reads it independently; no reader removes another's
-- records. Dispatchers number committed changes in batches under the revision
-- row's lock, so revisions become visible in order.
CREATE TABLE route_change_revision (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    revision bigint NOT NULL CHECK (revision >= 0)
);
INSERT INTO route_change_revision VALUES (true, 0);
CREATE TABLE route_change_outbox (
    revision bigint PRIMARY KEY,
    payload jsonb NOT NULL,
    created_at_unix_millis bigint NOT NULL DEFAULT (extract(epoch from clock_timestamp()) * 1000)::bigint
);
-- Changes no revision covers yet. A writer only appends here, so lifecycle
-- commits share no lock and PostgreSQL can flush them as a group. A write that
-- waited for another's row lock draws its change_id after that write commits,
-- so change_id orders dependent changes.
CREATE TABLE route_changes_pending (
    change_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payloads jsonb NOT NULL,
    -- Sizes a numbering batch without reading the payloads.
    changes integer NOT NULL GENERATED ALWAYS AS (jsonb_array_length(payloads)) STORED
);
CREATE FUNCTION record_route_changes() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    payloads jsonb;
    source_query text;
    payload_query text;
BEGIN
    source_query = CASE WHEN TG_OP = 'DELETE' THEN 'SELECT to_jsonb(o) AS value FROM old_rows o' ELSE 'SELECT to_jsonb(n) AS value FROM new_rows n' END;
    IF TG_OP = 'UPDATE' AND TG_TABLE_NAME = 'instances' THEN
        source_query = 'SELECT to_jsonb(n) AS value FROM new_rows n JOIN old_rows o USING(instance_id) WHERE (n.state, n.generation) IS DISTINCT FROM (o.state, o.generation)';
    ELSIF TG_OP = 'UPDATE' AND TG_TABLE_NAME = 'materializations' THEN
        source_query = 'SELECT to_jsonb(n) AS value FROM new_rows n JOIN old_rows o USING(materialization_id) WHERE (n.state, n.backend_uri, n.backend_address, n.projection_generation, n.instance_generation, n.failure_kind) IS DISTINCT FROM (o.state, o.backend_uri, o.backend_address, o.projection_generation, o.instance_generation, o.failure_kind)';
    END IF;
    IF TG_TABLE_NAME = 'route_bindings' THEN
        payload_query = format('SELECT jsonb_build_object(''kind'', ''route'', ''removed'', %L::boolean,
            ''route_binding_id'', value->''route_binding_id'', ''instance_id'', value->''instance_id'',
            ''identity_kind'', value->''identity_kind'', ''host_kind'', value->''host_kind'',
            ''host'', value->''host'', ''path_prefix'', value->''path_prefix'') AS payload FROM (%s) changed', TG_OP = 'DELETE', source_query);
    ELSE
        payload_query = format('SELECT DISTINCT jsonb_build_object(''kind'', ''instance'', ''instance_id'', value->''instance_id'') AS payload FROM (%s) changed', source_query);
    END IF;
    EXECUTE 'SELECT jsonb_agg(payload) FROM (' || payload_query || ') p' INTO payloads;
    IF payloads IS NULL THEN RETURN NULL; END IF;
    INSERT INTO route_changes_pending (payloads) VALUES (payloads);
    RETURN NULL;
END $$;
-- Moves the oldest committed pending changes into the outbox under the next
-- revisions, for a reader about to read `page` changes after `reader_cursor`.
-- A reader with a full page waiting reads that first, until the pending rows
-- span `batch` IDs. Numbering then runs ahead of the reader, so one that
-- writers outpace falls behind retention and resets while the pending rows
-- drain. The revision row's lock admits one caller; the others return at once,
-- and the notification that follows the holder's commit brings them back for
-- anything it left.
-- A call stops at the first pending row that reaches `batch` changes, so a
-- backlog of any size drains across short transactions. Rows left behind imply
-- at least `batch` numbered changes; that exceeds any page, so the caller's
-- full page brings it back for the rest.
-- The planner has no statistics for the pending rows and overestimates their
-- cost enough to compile the query, which takes longer than running it.
CREATE FUNCTION number_route_changes(reader_cursor bigint, page bigint) RETURNS void
LANGUAGE plpgsql SET jit = off AS $$
DECLARE
    batch CONSTANT bigint := 10000;
    last_revision bigint;
    numbered bigint;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM route_changes_pending) THEN RETURN; END IF;
    IF EXISTS (SELECT 1 FROM route_change_revision WHERE revision - reader_cursor >= page)
        AND (SELECT max(change_id) - min(change_id) FROM route_changes_pending) < batch THEN
        RETURN;
    END IF;
    SELECT revision INTO last_revision FROM route_change_revision WHERE singleton
        FOR UPDATE SKIP LOCKED;
    IF NOT FOUND THEN RETURN; END IF;
    WITH oldest AS (
        SELECT change_id, changes FROM route_changes_pending ORDER BY change_id LIMIT batch
    ), sized AS (
        SELECT change_id, sum(changes) OVER (ORDER BY change_id) - changes AS preceding FROM oldest
    ), taken AS (
        DELETE FROM route_changes_pending
        WHERE change_id <= (SELECT max(change_id) FROM sized WHERE preceding < batch)
        RETURNING change_id, payloads
    )
    INSERT INTO route_change_outbox (revision, payload)
        SELECT last_revision + row_number() OVER (ORDER BY change_id, ordinality), value
        FROM taken, jsonb_array_elements(taken.payloads) WITH ORDINALITY;
    GET DIAGNOSTICS numbered = ROW_COUNT;
    IF numbered = 0 THEN RETURN; END IF;
    UPDATE route_change_revision SET revision = last_revision + numbered WHERE singleton;
    DELETE FROM route_change_outbox WHERE revision <= last_revision + numbered - 100000;
    -- Wakes every other replica's dispatcher. PostgreSQL holds a database-wide
    -- lock from a NOTIFY to the end of its commit, so this belongs here, once
    -- per batch, and stays out of the writers' transactions. The channel is
    -- scoped to this schema.
    PERFORM pg_notify('sleepypods_routes_' || md5(current_schema()), '');
END $$;
CREATE TRIGGER route_bindings_route_change_insert AFTER INSERT ON route_bindings
    REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION record_route_changes();
CREATE TRIGGER route_bindings_route_change_update AFTER UPDATE ON route_bindings
    REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION record_route_changes();
CREATE TRIGGER route_bindings_route_change_delete AFTER DELETE ON route_bindings
    REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION record_route_changes();
CREATE TRIGGER instances_route_change_insert AFTER INSERT ON instances
    REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION record_route_changes();
CREATE TRIGGER instances_route_change_update AFTER UPDATE ON instances
    REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION record_route_changes();
CREATE TRIGGER instances_route_change_delete AFTER DELETE ON instances
    REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION record_route_changes();
CREATE TRIGGER materializations_route_change_insert AFTER INSERT ON materializations
    REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION record_route_changes();
CREATE TRIGGER materializations_route_change_update AFTER UPDATE ON materializations
    REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION record_route_changes();
CREATE TRIGGER materializations_route_change_delete AFTER DELETE ON materializations
    REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION record_route_changes();

-- Certificates and exact hostname bindings, apart from routes and lifecycle.
-- The revision row's lock serializes these rare writes through commit.
CREATE TABLE tls_certificate_revision (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    revision bigint NOT NULL CHECK (revision >= 0)
);
INSERT INTO tls_certificate_revision (revision) VALUES (0);
CREATE FUNCTION certificate_chain_octets(bytea[]) RETURNS bigint
LANGUAGE sql IMMUTABLE STRICT AS $$ SELECT sum(octet_length(value)) FROM unnest($1) AS value $$;
CREATE FUNCTION certificate_chain_nonempty(bytea[]) RETURNS boolean
LANGUAGE sql IMMUTABLE STRICT AS $$ SELECT bool_and(value IS NOT NULL AND octet_length(value)>0) FROM unnest($1) AS value $$;
CREATE TABLE certificates (
    certificate_id text PRIMARY KEY,
    version bigint NOT NULL CHECK (version > 0),
    state text NOT NULL CHECK (state IN ('active', 'deleted')),
    not_before_unix_millis bigint NOT NULL,
    not_after_unix_millis bigint NOT NULL,
    dns_names text[] NOT NULL,
    leaf_sha256 bytea,
    chain_der bytea[],
    seal_format smallint,
    seal_key_id text,
    seal_nonce bytea,
    sealed_private_key bytea,
    sealing_revision bigint NOT NULL CHECK (sealing_revision > 0),
    CHECK ((state = 'deleted' AND chain_der IS NULL AND leaf_sha256 IS NULL
        AND seal_format IS NULL AND seal_key_id IS NULL AND seal_nonce IS NULL
        AND sealed_private_key IS NULL AND cardinality(dns_names) = 0)
      OR (state = 'active' AND chain_der IS NOT NULL AND leaf_sha256 IS NOT NULL
        AND seal_format IS NOT NULL AND seal_key_id IS NOT NULL AND seal_nonce IS NOT NULL
        AND sealed_private_key IS NOT NULL AND cardinality(chain_der) BETWEEN 1 AND 16
        AND certificate_chain_nonempty(chain_der)
        AND certificate_chain_octets(chain_der)+octet_length(sealed_private_key)-16 <= 131072
        AND octet_length(leaf_sha256) = 32 AND seal_format = 1
        AND length(seal_key_id) BETWEEN 1 AND 64 AND octet_length(seal_nonce) = 12
        AND octet_length(sealed_private_key) BETWEEN 17 AND 131088
        AND cardinality(dns_names) BETWEEN 1 AND 100
        AND not_before_unix_millis < not_after_unix_millis))
);
-- Sealing-key rotation finds the certificates each key still seals.
CREATE INDEX certificates_active_seal_key ON certificates (seal_key_id) WHERE state = 'active';
CREATE TABLE tls_hostname_bindings (
    hostname text PRIMARY KEY,
    certificate_id text REFERENCES certificates (certificate_id),
    revision bigint NOT NULL CHECK (revision > 0),
    last_invalidating_revision bigint NOT NULL CHECK (last_invalidating_revision > 0 AND last_invalidating_revision <= revision)
);
CREATE INDEX tls_hostname_bindings_certificate ON tls_hostname_bindings (certificate_id) WHERE certificate_id IS NOT NULL;
