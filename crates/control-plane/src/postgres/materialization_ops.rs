use std::time::Duration;

use deadpool_postgres::GenericClient;

use crate::{
    ids::Generation,
    materialization::{
        BeginSleepRequest, BeginSleepResult, ClaimMaterializationsRequest,
        CompleteWakeReconciliationRequest, CompleteWakeResult,
        DeleteMaterializationReconciliationRequest, FinalizeSleepReconciliationRequest,
        FinalizeSleepResult, ForceDeleteMaterializationRequest, ForceReleaseExclusivityKeyRequest,
        ForceReleaseExclusivityKeyResult, LoadActiveMaterializationRequest,
        LoadMaterializationRequest, LoadReadyMaterializationRequest,
        MaterializationBacklogOperationalMetrics, MaterializationClaim,
        MaterializationHeldKeysOperationalMetrics, MaterializationOperationalMetrics,
        MaterializationRecord, MaterializationState, RecordMaterializationRequest,
        ReleaseMaterializationReconciliationLeaseRequest,
        RenewMaterializationReconciliationLeaseRequest,
    },
    store::{StoreError, StoreResult},
};

use super::{
    connection::PostgresStore,
    error::map_postgres_error,
    mapping::{
        generation_to_i64, instance_from_row, instance_from_row_with_state,
        materialization_from_row, materialization_id, materialization_state_from_db,
        materialization_state_to_db, rendered_exclusivity_keys_to_json, rendered_objects_to_json,
    },
    sql,
};

pub(crate) async fn load_ready_materialization(
    store: &PostgresStore,
    request: LoadReadyMaterializationRequest,
) -> StoreResult<Option<MaterializationRecord>> {
    let client = store.client().await?;
    let instance_id = request.instance_id.as_str();
    let instance_generation = generation_to_i64(request.instance_generation)?;
    let cluster_id = request.target.cluster_id();
    let namespace = request.target.namespace();
    let row = sql::query_opt(&client, "
            SELECT materialization_id, instance_id, instance_generation, projection_generation, cluster_id,
                namespace, state, backend_uri, backend_address, rendered_objects,
                exclusivity_keys, reconcile_owner,
                reconcile_lease_expires_at_unix_millis, reconcile_attempt
            FROM materializations
            WHERE instance_id = $1
                AND instance_generation = $2
                AND cluster_id = $3
                AND namespace = $4
                AND state = 'ready'
            ",
            &[&instance_id, &instance_generation, &cluster_id, &namespace],).await?;

    row.as_ref().map(materialization_from_row).transpose()
}

pub(crate) async fn load_active_materialization(
    store: &PostgresStore,
    request: LoadActiveMaterializationRequest,
) -> StoreResult<Option<MaterializationRecord>> {
    let client = store.client().await?;

    load_active_materialization_from_client(&client, &request).await
}

pub(crate) async fn load_materialization(
    store: &PostgresStore,
    request: LoadMaterializationRequest,
) -> StoreResult<Option<crate::materialization::MaterializationInspection>> {
    let client = store.client().await?;
    let Some(row) = sql::query_opt(&client, "
        SELECT m.*, i.generation AS current_generation,
            GREATEST(0::bigint, m.operation_deadline_unix_millis - (extract(epoch from clock_timestamp()) * 1000)::bigint) AS operation_remaining_millis
        FROM materializations m JOIN instances i USING (instance_id)
        WHERE m.materialization_id = $1", &[&request.materialization_id.as_str()]).await? else { return Ok(None) };
    let record = materialization_from_row(&row)?;
    Ok(Some(crate::materialization::MaterializationInspection {
        guard: crate::materialization::MaterializationGuard {
            materialization_id: record.id.clone(),
            instance_generation: super::mapping::generation_from_i64(
                row.get("current_generation"),
            )?,
            projection_generation: record.projection_generation,
            state: record.state,
            attempt: row.get::<_, i64>("reconcile_attempt") as u64,
        },
        record,
        status: super::runtime_work::status_from_row(&row),
    }))
}

/// Begins a drain in one transaction: the instance moves from Running to
/// Draining, and its projection to Deleting with the drain grace as its
/// deadline. With a minimum Ready age the projection must be this
/// generation's Ready one and have been Ready that long; the store refuses
/// with the time left otherwise, and changes nothing.
pub(crate) async fn begin_sleep(
    store: &PostgresStore,
    request: BeginSleepRequest,
) -> StoreResult<BeginSleepResult> {
    let instance_id = request.instance_id.as_str();
    let running = generation_to_i64(request.expected_running_generation)?;
    let draining = generation_to_i64(request.expected_running_generation.next())?;
    let drain_grace = i64::try_from(request.drain_grace_timeout.as_millis())
        .map_err(|_| StoreError::invalid_argument("drain grace timeout is too large"))?;
    let minimum_ready_age = request
        .minimum_ready_age
        .map(|age| {
            i64::try_from(age.as_millis()).map_err(|_| {
                StoreError::invalid_argument("minimum Ready age exceeds database range")
            })
        })
        .transpose()?;
    let client = store.client().await?;
    // Lock in lifecycle order. A manual drain can proceed without an active
    // projection. An idle report always needs a Ready one of sufficient age.
    // Return the locked facts even on refusal to avoid a second, racing read.
    let row = sql::query_opt(
        &client,
        "
        WITH running AS (
            SELECT instance_id FROM instances
            WHERE instance_id = $1 AND generation = $4 AND state = 'running'
            FOR UPDATE
        ), active AS (
            SELECT m.materialization_id, m.state, m.instance_generation,
                (extract(epoch from clock_timestamp()) * 1000)::bigint - m.state_entered_at_unix_millis AS age
            FROM materializations m JOIN running USING (instance_id)
            WHERE m.cluster_id = $2 AND m.namespace = $3 AND m.state <> 'deleted'
            FOR UPDATE OF m
        ), draining AS (
            UPDATE instances i SET state = 'draining', generation = $7
            FROM running r LEFT JOIN active a ON true
            WHERE i.instance_id = r.instance_id AND (
                ($6::bigint IS NULL AND a.materialization_id IS NULL)
                OR (a.instance_generation = $4 AND
                    ($6 IS NULL OR (a.state = 'ready' AND a.age >= $6)))
            )
            RETURNING i.workload_class_id, i.workload_class_version, i.values,
                i.state AS instance_state, i.generation
        ), deleting AS (
            UPDATE materializations m
            SET state = 'deleting', reconcile_owner = NULL,
                reconcile_lease_expires_at_unix_millis = NULL,
                drain_not_before_unix_millis = (extract(epoch from clock_timestamp()) * 1000)::bigint + $5
            FROM active a CROSS JOIN draining
            WHERE m.materialization_id = a.materialization_id
            RETURNING m.materialization_id, m.instance_generation, m.projection_generation, m.cluster_id,
                m.namespace, m.state, m.backend_uri, m.backend_address, m.rendered_objects, m.exclusivity_keys,
                m.reconcile_owner, m.reconcile_lease_expires_at_unix_millis, m.reconcile_attempt
        )
        SELECT r.instance_id, d.*, m.*, a.state AS active_state,
            a.instance_generation AS active_generation, a.age
        FROM running r
        LEFT JOIN active a ON true
        LEFT JOIN draining d ON true
        LEFT JOIN deleting m ON true
        ",
        &[
            &instance_id,
            &request.target.cluster_id(),
            &request.target.namespace(),
            &running,
            &drain_grace,
            &minimum_ready_age,
            &draining,
        ],
    )
    .await?;
    let Some(row) = row else {
        return Err(refused_transition(
            &client,
            instance_id,
            request.expected_running_generation,
            "only a running instance drains",
        )
        .await);
    };
    let Some(state) = row.get::<_, Option<&str>>("instance_state") else {
        let generation = row.get::<_, Option<i64>>("active_generation");
        return match (minimum_ready_age, generation) {
            (None, Some(actual)) => Err(StoreError::GenerationConflict {
                expected: request.expected_running_generation,
                actual: super::mapping::generation_from_i64(actual)?,
            }),
            (Some(minimum), Some(actual))
                if actual == running && row.get::<_, &str>("active_state") == "ready" =>
            {
                let age: i64 = row.get("age");
                Err(StoreError::SleepDeferred {
                    retry_after: Duration::from_millis(minimum.saturating_sub(age).max(1) as u64),
                })
            }
            _ => Err(StoreError::invalid_argument(
                "automatic sleep requires this generation's Ready materialization",
            )),
        };
    };
    Ok(BeginSleepResult {
        instance: instance_from_row_with_state(&row, state)?,
        materialization: row
            .get::<_, Option<&str>>("materialization_id")
            .map(|_| materialization_from_row(&row))
            .transpose()?,
    })
}

/// The error for an instance transition whose conditional update matched no
/// row: the instance is gone, has moved on, or is in a state the transition
/// does not leave.
async fn refused_transition(
    client: &impl GenericClient,
    instance_id: &str,
    expected: Generation,
    wrong_state: &'static str,
) -> StoreError {
    let current = match sql::query_opt(
        client,
        "SELECT generation FROM instances WHERE instance_id = $1",
        &[&instance_id],
    )
    .await
    {
        Ok(current) => current,
        Err(error) => return error,
    };
    let Some(current) = current else {
        return StoreError::NotFound {
            resource: "instance",
        };
    };
    match super::mapping::generation_from_i64(current.get("generation")) {
        Ok(actual) if actual != expected => StoreError::GenerationConflict { expected, actual },
        Ok(_) => StoreError::invalid_argument(wrong_state),
        Err(error) => error,
    }
}

pub(crate) async fn load_materialization_operational_metrics(
    store: &PostgresStore,
) -> StoreResult<MaterializationOperationalMetrics> {
    let client = store.client().await?;
    // Backlog age subtracts a database-written timestamp, so the database
    // clock supplies the other operand.
    let backlog_rows = sql::query(
        &client,
        "
            SELECT state,
                COUNT(*)::bigint AS backlog_count,
                GREATEST(0::bigint, (extract(epoch from clock_timestamp()) * 1000)::bigint
                    - MIN(state_entered_at_unix_millis)) AS oldest_age_millis
            FROM materializations
            WHERE state IN ('pending', 'deleting')
            GROUP BY state
            ORDER BY state
            ",
        &[],
    )
    .await?;

    let held_key_rows = sql::query(
        &client,
        "
            SELECT state,
                COALESCE(SUM(jsonb_array_length(exclusivity_keys)), 0)::bigint
                    AS exclusivity_keys_held
            FROM materializations
            WHERE state <> 'deleted'
            GROUP BY state
            ORDER BY state
            ",
        &[],
    )
    .await?;

    let mut backlog_states = Vec::with_capacity(backlog_rows.len());
    for row in backlog_rows {
        let state: String = row.get("state");
        let backlog_count: i64 = row.get("backlog_count");
        let age: i64 = row.get("oldest_age_millis");
        backlog_states.push(MaterializationBacklogOperationalMetrics::new(
            materialization_state_from_db(&state)?,
            u64::try_from(backlog_count)
                .map_err(|_| StoreError::internal("materialization backlog count was negative"))?,
            Some(Duration::from_millis(u64::try_from(age).map_err(|_| {
                StoreError::internal("materialization oldest age was negative")
            })?)),
        ));
    }

    let mut held_key_states = Vec::with_capacity(held_key_rows.len());
    for row in held_key_rows {
        let state: String = row.get("state");
        let exclusivity_keys_held: i64 = row.get("exclusivity_keys_held");
        held_key_states.push(MaterializationHeldKeysOperationalMetrics::new(
            materialization_state_from_db(&state)?,
            u64::try_from(exclusivity_keys_held)
                .map_err(|_| StoreError::internal("exclusivity key count was negative"))?,
        ));
    }

    let row = sql::query_one(
        &client,
        "SELECT count(*) AS blocked FROM materializations
             WHERE state IN ('pending', 'deleting') AND failure_kind IN ('permanent', 'deadline')
                AND NOT failure_requires_cleanup",
        &[],
    )
    .await?;
    let mut metrics = MaterializationOperationalMetrics::new(backlog_states, held_key_states);
    metrics.blocked_failures = row.get::<_, i64>("blocked") as u64;
    Ok(metrics)
}

/// Claims a bounded batch of the oldest due work in one state.
/// `SKIP LOCKED` lets concurrent claimers take different rows without waiting.
/// Eligibility and the new expiry read the database clock, so a lease lasts its
/// requested TTL measured by the clock every other process compares against.
pub(crate) async fn claim_due_materializations(
    store: &PostgresStore,
    request: ClaimMaterializationsRequest,
) -> StoreResult<Vec<StoreResult<MaterializationClaim>>> {
    validate_lease_owner(&request.owner)?;
    let limit = i64::try_from(request.limit)
        .map_err(|_| StoreError::invalid_argument("claim batch too large"))?;
    let lease_ttl_millis = lease_ttl_millis(request.lease_ttl)?;
    let client = store.client().await?;
    let owner = request.owner.as_str();
    let state = materialization_state_to_db(request.state);
    let cluster_id = request.target.cluster_id();
    let namespace = request.target.namespace();
    let rows = sql::query(&client, "
            WITH due AS (
                SELECT materialization_id AS id
                FROM materializations
                WHERE state = $3
                    AND state IN ('pending', 'deleting')
                    AND cluster_id = $4
                    AND namespace = $5
                    AND (failure_kind IS NULL OR failure_kind = 'transient' OR failure_requires_cleanup)
                    AND next_attempt_at_unix_millis <= (extract(epoch from clock_timestamp()) * 1000)::bigint
                    AND drain_not_before_unix_millis <= (extract(epoch from clock_timestamp()) * 1000)::bigint
                    AND (
                        reconcile_owner IS NULL
                        OR reconcile_lease_expires_at_unix_millis <= (extract(epoch from clock_timestamp()) * 1000)::bigint
                    )
                ORDER BY next_attempt_at_unix_millis, materialization_id
                LIMIT $6
                FOR UPDATE SKIP LOCKED
            ), claimed AS (
                UPDATE materializations
                SET reconcile_owner = $1,
                    reconcile_lease_expires_at_unix_millis = (extract(epoch from clock_timestamp()) * 1000)::bigint + $2,
                    reconcile_attempt = reconcile_attempt + 1
                FROM due
                WHERE materialization_id = due.id
                RETURNING materialization_id, instance_id, instance_generation, projection_generation,
                    cluster_id, namespace, state, backend_uri, backend_address, rendered_objects,
                    exclusivity_keys, reconcile_owner, reconcile_lease_expires_at_unix_millis,
                    reconcile_attempt, next_attempt_at_unix_millis,
                    GREATEST(0::bigint, operation_deadline_unix_millis -
                        (extract(epoch from clock_timestamp()) * 1000)::bigint) AS operation_remaining_millis
            )
            SELECT c.*, i.workload_class_id, i.workload_class_version, i.values,
                i.generation, i.state AS instance_state
            FROM claimed c
            LEFT JOIN instances i ON c.state = 'pending' AND i.instance_id = c.instance_id
                AND i.generation = c.instance_generation AND i.state = 'waking'
            ORDER BY c.next_attempt_at_unix_millis, c.materialization_id
            ",
            &[&owner, &lease_ttl_millis, &state, &cluster_id, &namespace, &limit],).await?;

    // The leases are already committed, so each row decodes on its own.
    // A row locked by READ COMMITTED may be newer than the instance in the
    // statement snapshot. A missing match asks the job to read it again.
    let claims: Vec<StoreResult<MaterializationClaim>> = rows
        .iter()
        .map(|row| {
            let waking_instance = row
                .get::<_, Option<&str>>("instance_state")
                // Defer a decode error to the single-instance read.
                .and_then(|state| instance_from_row_with_state(row, state).ok());
            Ok(MaterializationClaim {
                record: materialization_from_row(row).map_err(|error| {
                    let id: &str = row.get("materialization_id");
                    StoreError::internal(format!("claimed materialization {id:?}: {error}"))
                })?,
                operation_remaining: Duration::from_millis(
                    row.get::<_, i64>("operation_remaining_millis") as u64,
                ),
                waking_instance,
            })
        })
        .collect();
    let (unreadable, generations, attempts): (Vec<&str>, Vec<i64>, Vec<i64>) = rows
        .iter()
        .zip(&claims)
        .filter(|(_, claim)| claim.is_err())
        .map(|(row, _)| {
            (
                row.get::<_, &str>("materialization_id"),
                row.get::<_, i64>("instance_generation"),
                row.get::<_, i64>("reconcile_attempt"),
            )
        })
        .collect();
    if !unreadable.is_empty() {
        // An unreadable row that kept its place would come ahead of waiting
        // work again after every lease. The claims stand if this fails or finds
        // a row locked; that row then moves back at a later claim.
        let _ = sql::execute(
            &client,
            "
            WITH unreadable AS (
                SELECT m.materialization_id AS id
                FROM materializations m
                JOIN unnest($1::text[], $2::bigint[], $3::bigint[]) AS claimed (id, generation, attempt)
                    ON m.materialization_id = claimed.id
                    AND m.instance_generation = claimed.generation
                    AND m.reconcile_attempt = claimed.attempt
                WHERE m.reconcile_owner = $4 AND m.state = $5
                FOR UPDATE OF m SKIP LOCKED
            )
            UPDATE materializations
            SET next_attempt_at_unix_millis = reconcile_lease_expires_at_unix_millis
            FROM unreadable
            WHERE materialization_id = unreadable.id
            ",
            &[&unreadable, &generations, &attempts, &owner, &state],
        )
        .await;
    }
    Ok(claims)
}

pub(crate) async fn renew_materialization_reconciliation_lease(
    store: &PostgresStore,
    request: RenewMaterializationReconciliationLeaseRequest,
) -> StoreResult<bool> {
    let client = store.client().await?;
    validate_lease_owner(&request.owner)?;
    let lease_ttl_millis = lease_ttl_millis(request.lease_ttl)?;
    let materialization_id = request.materialization_id.as_str();
    let owner = request.owner.as_str();
    let attempt = lease_attempt(request.attempt)?;
    let generation = generation_to_i64(request.instance_generation)?;
    let expected_state = materialization_state_to_db(request.expected_state);
    // Renewal restarts the TTL from the database clock, exactly like a claim.
    let updated = sql::execute(&client, "
            UPDATE materializations
            SET reconcile_lease_expires_at_unix_millis = (extract(epoch from clock_timestamp()) * 1000)::bigint + $3
            WHERE materialization_id = $1
                AND reconcile_owner = $2
                AND reconcile_attempt = $4
                AND instance_generation = $5
                AND reconcile_lease_expires_at_unix_millis > (extract(epoch from clock_timestamp()) * 1000)::bigint
                AND state IN ('pending', 'deleting') AND state = $6
            ",
            &[&materialization_id, &owner, &lease_ttl_millis, &attempt, &generation, &expected_state],).await?;

    Ok(updated == 1)
}

pub(crate) async fn release_materialization_reconciliation_lease(
    store: &PostgresStore,
    request: ReleaseMaterializationReconciliationLeaseRequest,
) -> StoreResult<bool> {
    let client = store.client().await?;
    validate_lease_owner(&request.owner)?;
    let materialization_id = request.materialization_id.as_str();
    let owner = request.owner.as_str();
    let attempt = lease_attempt(request.attempt)?;
    let generation = generation_to_i64(request.instance_generation)?;
    let updated = sql::execute(&client, "
            UPDATE materializations
            SET reconcile_owner = NULL,
                reconcile_lease_expires_at_unix_millis = NULL,
                next_attempt_at_unix_millis = (extract(epoch from clock_timestamp()) * 1000)::bigint
            WHERE materialization_id = $1
                AND reconcile_owner = $2
                AND reconcile_attempt = $3
                AND instance_generation = $4
                AND reconcile_lease_expires_at_unix_millis > (extract(epoch from clock_timestamp()) * 1000)::bigint
                AND state IN ('pending', 'deleting')
            ",
            &[&materialization_id, &owner, &attempt, &generation],).await?;

    Ok(updated == 1)
}

/// Completes a claimed wake in one transaction: the instance moves from
/// Waking to Running, and the claimed Pending projection to Ready with its
/// backend, while the claim's lease holds.
pub(crate) async fn complete_wake_reconciliation(
    store: &PostgresStore,
    request: CompleteWakeReconciliationRequest,
) -> StoreResult<CompleteWakeResult> {
    validate_lease_owner(&request.lease_owner)?;
    let complete = request.complete;
    let lease = ReconciliationLease {
        materialization_id: request.materialization_id.as_str(),
        owner: &request.lease_owner,
        attempt: lease_attempt(request.attempt)?,
        state: MaterializationState::Pending,
        instance_id: complete.instance_id.as_str(),
        instance_generation: complete.expected_waking_generation,
        target: &complete.target,
    };
    let waking = generation_to_i64(complete.expected_waking_generation)?;
    let running = generation_to_i64(complete.expected_waking_generation.next())?;
    let backend_address = complete
        .backend
        .address()
        .map(|address| address.to_string());
    let client = store.client().await?;
    // Lock the instance first, then the projection. Read both clocks from the
    // locked row: an UPDATE predicate alone can run before a lock wait. Only a
    // successful Ready transition can advance the already locked instance.
    let row = sql::query_opt(
        &client,
        "
        WITH waking AS (
            SELECT instance_id FROM instances
            WHERE instance_id = $3 AND generation = $4 AND state = 'waking'
            FOR UPDATE
        ), locked AS (
            SELECT m.materialization_id, m.reconcile_lease_expires_at_unix_millis,
                m.operation_deadline_unix_millis
            FROM materializations m JOIN waking USING (instance_id)
            WHERE m.materialization_id = $1 AND m.state = $2
                AND m.instance_generation = $4
                AND m.cluster_id = $5 AND m.namespace = $6
                AND m.reconcile_owner = $7 AND m.reconcile_attempt = $8
            FOR UPDATE OF m
        ), ready AS (
            UPDATE materializations m
            SET state = 'ready', instance_generation = $9,
                backend_uri = $10, backend_address = $11,
                reconcile_owner = NULL, reconcile_lease_expires_at_unix_millis = NULL
            FROM locked
            WHERE m.materialization_id = locked.materialization_id
                AND locked.reconcile_lease_expires_at_unix_millis > (extract(epoch from clock_timestamp()) * 1000)::bigint
                AND locked.operation_deadline_unix_millis > (extract(epoch from clock_timestamp()) * 1000)::bigint
            RETURNING m.materialization_id, m.instance_id, m.instance_generation, m.projection_generation,
                m.cluster_id, m.namespace, m.state, m.backend_uri, m.backend_address, m.rendered_objects,
                m.exclusivity_keys, m.reconcile_owner, m.reconcile_lease_expires_at_unix_millis, m.reconcile_attempt
        )
        UPDATE instances i SET state = 'running', generation = $9
        FROM ready WHERE i.instance_id = ready.instance_id
        RETURNING i.workload_class_id, i.workload_class_version, i.values, i.state AS instance_state,
            i.generation, ready.*
        ",
        &[
            &lease.materialization_id,
            &materialization_state_to_db(lease.state),
            &lease.instance_id,
            &waking,
            &lease.target.cluster_id(),
            &lease.target.namespace(),
            &lease.owner,
            &lease.attempt,
            &running,
            &complete.backend.uri(),
            &backend_address,
        ],
    )
    .await?;
    let Some(row) = row else {
        lease.refused(&client).await?;
        return Err(refused_transition(
            &client,
            lease.instance_id,
            complete.expected_waking_generation,
            "only a waking instance becomes running",
        )
        .await);
    };
    Ok(CompleteWakeResult {
        instance: instance_from_row_with_state(&row, row.get("instance_state"))?,
        materialization: materialization_from_row(&row)?,
    })
}

/// Finishes a claimed drain in one transaction: the instance moves from
/// Draining to Cold, its projection to Deleted with its reservations
/// released, and a wake deferred during the drain becomes Pending.
pub(crate) async fn finalize_sleep_reconciliation(
    store: &PostgresStore,
    request: FinalizeSleepReconciliationRequest,
) -> StoreResult<FinalizeSleepResult> {
    validate_lease_owner(&request.lease_owner)?;
    let finalize = request.finalize;
    let lease = ReconciliationLease {
        materialization_id: request.materialization_id.as_str(),
        owner: &request.lease_owner,
        attempt: lease_attempt(request.attempt)?,
        state: MaterializationState::Deleting,
        instance_id: finalize.instance_id.as_str(),
        instance_generation: previous_generation(finalize.expected_draining_generation)?,
        target: &finalize.target,
    };
    let draining = generation_to_i64(finalize.expected_draining_generation)?;
    let cold = generation_to_i64(finalize.expected_draining_generation.next())?;
    let projected = generation_to_i64(lease.instance_generation)?;
    let mut client = store.client().await?;
    let transaction = client.transaction().await.map_err(map_postgres_error)?;
    let Some(row) = sql::query_opt(
        &transaction,
        "
        UPDATE instances
        SET state = 'cold', generation = $3
        WHERE instance_id = $1 AND generation = $2 AND state = 'draining'
        RETURNING instance_id, workload_class_id, workload_class_version, values, state, generation
        ",
        &[&lease.instance_id, &draining, &cold],
    )
    .await?
    else {
        lease.refused(&transaction).await?;
        return Err(refused_transition(
            &transaction,
            lease.instance_id,
            finalize.expected_draining_generation,
            "only a draining instance becomes cold",
        )
        .await);
    };
    let instance = instance_from_row(&row)?;
    let Some(row) = sql::query_opt(
        &transaction,
        "
        UPDATE materializations
        SET state = 'deleted',
            instance_generation = $9,
            backend_uri = NULL,
            backend_address = NULL,
            rendered_objects = '[]'::jsonb,
            exclusivity_keys = '[]'::jsonb,
            reconcile_owner = NULL,
            reconcile_lease_expires_at_unix_millis = NULL
        WHERE materialization_id = $1
            AND state = $2
            AND instance_id = $3
            AND instance_generation = $4
            AND cluster_id = $5
            AND namespace = $6
            AND reconcile_owner = $7
            AND reconcile_attempt = $8
            AND reconcile_lease_expires_at_unix_millis > (extract(epoch from clock_timestamp()) * 1000)::bigint
        RETURNING materialization_id, instance_id, instance_generation, projection_generation, cluster_id,
            namespace, state, backend_uri, backend_address, rendered_objects,
            exclusivity_keys, reconcile_owner,
            reconcile_lease_expires_at_unix_millis, reconcile_attempt
        ",
        &[
            &lease.materialization_id,
            &materialization_state_to_db(lease.state),
            &lease.instance_id,
            &projected,
            &lease.target.cluster_id(),
            &lease.target.namespace(),
            &lease.owner,
            &lease.attempt,
            &cold,
        ],
    )
    .await?
    else {
        lease.refused(&transaction).await?;
        return Err(StoreError::internal(
            "drain finalization matched its lease but not its projection",
        ));
    };
    let materialization = materialization_from_row(&row)?;
    let instance = super::lifecycle_ops::activate_deferred_wake(&transaction, lease.instance_id)
        .await?
        .unwrap_or(instance);
    transaction.commit().await.map_err(map_postgres_error)?;
    // A wake deferred during the drain is now Pending.
    crate::runtime_work::signal_lifecycle_work();
    Ok(FinalizeSleepResult {
        instance,
        materialization: Some(materialization),
    })
}

/// Marks a claimed projection Deleted once its cleanup has proven every
/// object absent. One statement checks the lease and releases the
/// reservations.
pub(crate) async fn delete_materialization_reconciliation(
    store: &PostgresStore,
    request: DeleteMaterializationReconciliationRequest,
) -> StoreResult<Option<MaterializationRecord>> {
    validate_lease_owner(&request.lease_owner)?;
    let lease = ReconciliationLease {
        materialization_id: request.materialization_id.as_str(),
        owner: &request.lease_owner,
        attempt: lease_attempt(request.attempt)?,
        state: request.expected_state,
        instance_id: request.instance_id.as_str(),
        instance_generation: request.instance_generation,
        target: &request.target,
    };
    let client = store.client().await?;
    let row = sql::query_opt(
        &client,
        "
        UPDATE materializations
        SET state = 'deleted',
            backend_uri = NULL,
            backend_address = NULL,
            rendered_objects = '[]'::jsonb,
            exclusivity_keys = '[]'::jsonb,
            reconcile_owner = NULL,
            reconcile_lease_expires_at_unix_millis = NULL
        WHERE materialization_id = $1
            AND state = $2
            AND instance_id = $3
            AND instance_generation = $4
            AND cluster_id = $5
            AND namespace = $6
            AND reconcile_owner = $7
            AND reconcile_attempt = $8
            AND reconcile_lease_expires_at_unix_millis > (extract(epoch from clock_timestamp()) * 1000)::bigint
        RETURNING materialization_id, instance_id, instance_generation, projection_generation, cluster_id,
            namespace, state, backend_uri, backend_address, rendered_objects,
            exclusivity_keys, reconcile_owner,
            reconcile_lease_expires_at_unix_millis, reconcile_attempt
        ",
        &[
            &lease.materialization_id,
            &materialization_state_to_db(lease.state),
            &lease.instance_id,
            &generation_to_i64(lease.instance_generation)?,
            &lease.target.cluster_id(),
            &lease.target.namespace(),
            &lease.owner,
            &lease.attempt,
        ],
    )
    .await?;
    match row {
        Some(row) => materialization_from_row(&row).map(Some),
        None => lease.refused(&client).await.map(|()| None),
    }
}

/// The claim a reconciliation write names. Each write repeats these fences in
/// its own statement; this explains a refusal.
struct ReconciliationLease<'a> {
    materialization_id: &'a str,
    owner: &'a str,
    attempt: i64,
    state: MaterializationState,
    instance_id: &'a str,
    instance_generation: Generation,
    target: &'a crate::materialization::MaterializationTarget,
}

impl ReconciliationLease<'_> {
    /// `NotFound` when the claimed projection has moved on, `LeaseConflict`
    /// when another claim holds it or the lease has lapsed, and `Ok` when the
    /// lease still holds.
    async fn refused(&self, client: &impl GenericClient) -> StoreResult<()> {
        let row = sql::query_opt(
            client,
            "
            SELECT reconcile_owner, reconcile_attempt,
                operation_deadline_unix_millis <= (extract(epoch from clock_timestamp()) * 1000)::bigint AS expired,
                reconcile_lease_expires_at_unix_millis > (extract(epoch from clock_timestamp()) * 1000)::bigint AS live
            FROM materializations
            WHERE materialization_id = $1
                AND state = $2
                AND instance_id = $3
                AND instance_generation = $4
                AND cluster_id = $5
                AND namespace = $6
            ",
            &[
                &self.materialization_id,
                &materialization_state_to_db(self.state),
                &self.instance_id,
                &generation_to_i64(self.instance_generation)?,
                &self.target.cluster_id(),
                &self.target.namespace(),
            ],
        )
        .await?;
        let Some(row) = row else {
            return Err(StoreError::NotFound {
                resource: "materialization",
            });
        };
        if row.get::<_, Option<&str>>("reconcile_owner") != Some(self.owner)
            || row.get::<_, i64>("reconcile_attempt") != self.attempt
        {
            return Err(StoreError::LeaseConflict {
                message: "materialization reconciliation lease is not currently owned".to_owned(),
            });
        }
        if !row.get::<_, Option<bool>>("live").unwrap_or(false) {
            return Err(StoreError::LeaseConflict {
                message: "materialization reconciliation lease is expired".to_owned(),
            });
        }
        if self.state == MaterializationState::Pending && row.get::<_, bool>("expired") {
            return Err(StoreError::LeaseConflict {
                message: "wake operation deadline expired".into(),
            });
        }
        Ok(())
    }
}

fn inspected_attempt(attempt: u64) -> StoreResult<i64> {
    i64::try_from(attempt).map_err(|_| StoreError::invalid_argument("invalid inspection attempt"))
}

fn stale_inspection() -> StoreError {
    StoreError::LeaseConflict {
        message: "materialization changed or has a live attempt, inspect it again".into(),
    }
}

/// Lock the instance first, as lifecycle transitions do. A released lease
/// still has an attempt number. A replacement can reuse the ID and attempt,
/// but never the projection generation.
async fn lock_inspected(
    tx: &impl GenericClient,
    guard: &crate::materialization::MaterializationGuard,
    parked_only: bool,
) -> StoreResult<(MaterializationRecord, String)> {
    let id = guard.materialization_id.as_str();
    let instance = sql::query_opt(
        tx,
        "
        SELECT i.instance_id, i.state FROM instances i JOIN materializations m USING(instance_id)
        WHERE m.materialization_id = $1 AND i.generation = $2 FOR UPDATE OF i",
        &[&id, &generation_to_i64(guard.instance_generation)?],
    )
    .await?
    .ok_or_else(stale_inspection)?;
    let row = sql::query_opt(tx, "
        SELECT * FROM materializations
        WHERE materialization_id = $1 AND instance_id = $2 AND projection_generation = $3
            AND state = $4 AND state <> 'deleted' AND reconcile_attempt = $5
            AND (reconcile_owner IS NULL OR reconcile_lease_expires_at_unix_millis <= (extract(epoch from clock_timestamp()) * 1000)::bigint)
            AND (NOT $6 OR (state = 'deleting' AND failure_kind = 'permanent' AND reconcile_owner IS NULL))
        FOR UPDATE",
        &[&id, &instance.get::<_, &str>("instance_id"), &generation_to_i64(guard.projection_generation)?,
            &materialization_state_to_db(guard.state), &inspected_attempt(guard.attempt)?, &parked_only]).await?.ok_or_else(stale_inspection)?;
    Ok((materialization_from_row(&row)?, instance.get("state")))
}

pub(crate) async fn force_delete_materialization(
    store: &PostgresStore,
    request: ForceDeleteMaterializationRequest,
) -> StoreResult<Option<MaterializationRecord>> {
    validate_operator_audit(&request.operator, &request.reason)?;
    let mut client = store.client().await?;
    let tx = client.transaction().await.map_err(map_postgres_error)?;
    let (record, state) = lock_inspected(&tx, &request.expected, false).await?;
    let changed = sql::execute(&tx, "
        UPDATE materializations SET state = 'deleted', backend_uri = NULL, backend_address = NULL,
            rendered_objects = '[]'::jsonb, exclusivity_keys = '[]'::jsonb,
            reconcile_owner = NULL, reconcile_lease_expires_at_unix_millis = NULL
        WHERE materialization_id = $1 AND projection_generation = $2 AND state = $3 AND reconcile_attempt = $4",
        &[&record.id.as_str(), &generation_to_i64(record.projection_generation)?,
          &materialization_state_to_db(record.state), &inspected_attempt(request.expected.attempt)?]).await?;
    if changed != 1 {
        return Err(stale_inspection());
    }
    let settled = match state.as_str() {
        "waking" => Some("failed"),
        "running" | "draining" => Some("cold"),
        _ => None,
    };
    if let Some(settled) = settled {
        let id = record.instance_id.as_str();
        sql::execute(
            &tx,
            "UPDATE instances SET state = $2, generation = generation + 1 WHERE instance_id = $1",
            &[&id, &settled],
        )
        .await?;
        if state == "draining" {
            super::lifecycle_ops::activate_deferred_wake(&tx, id).await?;
        }
    }
    audit_recovery(
        &tx,
        &record,
        &request.expected,
        None,
        &request.operator,
        &request.reason,
    )
    .await?;
    tx.commit().await.map_err(map_postgres_error)?;
    crate::runtime_work::signal_lifecycle_work();
    Ok(Some(record))
}

pub(crate) async fn force_release_exclusivity_key(
    store: &PostgresStore,
    request: ForceReleaseExclusivityKeyRequest,
) -> StoreResult<ForceReleaseExclusivityKeyResult> {
    validate_operator_audit(&request.operator, &request.reason)?;
    if request.key_name.trim().is_empty() || request.key_value.trim().is_empty() {
        return Err(StoreError::invalid_argument(
            "force-release key name and value are required",
        ));
    }
    let mut client = store.client().await?;
    let tx = client.transaction().await.map_err(map_postgres_error)?;
    let (record, _) = lock_inspected(&tx, &request.expected, true).await?;
    if record.target != request.target {
        return Err(stale_inspection());
    }
    let changed = sql::execute(
        &tx,
        "
        UPDATE materializations
        SET exclusivity_keys = COALESCE((
            SELECT jsonb_agg(key) FROM jsonb_array_elements(exclusivity_keys) AS key
            WHERE (key->>'name', key->>'value') <> ($3, $4)
        ), '[]'::jsonb)
        WHERE materialization_id = $1 AND projection_generation = $2 AND state = 'deleting'
            AND reconcile_attempt = $5 AND failure_kind = 'permanent' AND reconcile_owner IS NULL
            AND EXISTS (SELECT FROM materialization_key_reservations r
                WHERE r.materialization_id = $1 AND r.key_name = $3 AND r.key_value = $4)",
        &[
            &record.id.as_str(),
            &generation_to_i64(record.projection_generation)?,
            &request.key_name,
            &request.key_value,
            &inspected_attempt(request.expected.attempt)?,
        ],
    )
    .await?;
    if changed != 1 {
        return Err(stale_inspection());
    }
    audit_recovery(
        &tx,
        &record,
        &request.expected,
        Some(&request.key_name),
        &request.operator,
        &request.reason,
    )
    .await?;
    tx.commit().await.map_err(map_postgres_error)?;
    Ok(ForceReleaseExclusivityKeyResult {
        updated_materializations: 1,
        affected_materializations: vec![record],
    })
}

async fn audit_recovery(
    tx: &impl GenericClient,
    record: &MaterializationRecord,
    expected: &crate::materialization::MaterializationGuard,
    key_name: Option<&str>,
    operator: &str,
    reason: &str,
) -> StoreResult<()> {
    let operation = if key_name.is_some() {
        "force_release_exclusivity_key"
    } else {
        "force_delete_materialization"
    };
    sql::execute(
        tx,
        "
        INSERT INTO materialization_operator_audit_events (
            operation, materialization_id, cluster_id, namespace, key_name, operator, reason,
            instance_generation, projection_generation, state, attempt
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)",
        &[
            &operation,
            &record.id.as_str(),
            &record.target.cluster_id(),
            &record.target.namespace(),
            &key_name,
            &operator,
            &reason,
            &generation_to_i64(expected.instance_generation)?,
            &generation_to_i64(record.projection_generation)?,
            &materialization_state_to_db(record.state),
            &inspected_attempt(expected.attempt)?,
        ],
    )
    .await?;
    Ok(())
}

fn lease_ttl_millis(ttl: Duration) -> StoreResult<i64> {
    if ttl > crate::materialization::MAX_RECONCILIATION_LEASE_TTL {
        return Err(StoreError::invalid_argument(
            "materialization reconciliation lease TTL exceeds 24 hours",
        ));
    }
    // The bound above keeps this value, and the database's sum, inside a bigint.
    let millis = ttl.as_millis() as i64;
    if millis == 0 {
        return Err(StoreError::invalid_argument(
            "materialization reconciliation lease TTL must be at least one millisecond",
        ));
    }
    Ok(millis)
}

fn validate_lease_owner(owner: &str) -> StoreResult<()> {
    if owner.trim().is_empty() {
        return Err(StoreError::invalid_argument(
            "materialization reconciliation owner is required",
        ));
    }
    Ok(())
}

fn previous_generation(generation: Generation) -> StoreResult<Generation> {
    generation
        .get()
        .checked_sub(1)
        .map(Generation::new)
        .ok_or_else(|| StoreError::invalid_argument("generation has no predecessor"))
}

fn validate_operator_audit(operator: &str, reason: &str) -> StoreResult<()> {
    if operator.trim().is_empty() || reason.trim().is_empty() {
        return Err(StoreError::invalid_argument(
            "operator and reason are required for force materialization operations",
        ));
    }
    Ok(())
}

pub(super) async fn upsert_materialization(
    client: &impl GenericClient,
    request: &RecordMaterializationRequest,
) -> StoreResult<MaterializationRecord> {
    let id = materialization_id(&request.instance_id, &request.target)?;
    let instance_id = request.instance_id.as_str();
    let instance_generation = generation_to_i64(request.instance_generation)?;
    let projection_generation = generation_to_i64(request.projection_generation)?;
    let cluster_id = request.target.cluster_id();
    let namespace = request.target.namespace();
    let state = materialization_state_to_db(request.state);
    let backend_uri = request.backend.as_ref().map(|backend| backend.uri());
    let backend_address = request
        .backend
        .as_ref()
        .and_then(|backend| backend.address())
        .map(|address| address.to_string());
    let rendered_objects = rendered_objects_to_json(&request.rendered_objects);
    let exclusivity_keys = rendered_exclusivity_keys_to_json(&request.exclusivity_keys);
    let materialization_id = id.as_str();

    let row = sql::query_opt(client, "
            INSERT INTO materializations (
                materialization_id,
                instance_id,
                instance_generation,
                cluster_id,
                namespace,
                state,
                backend_uri,
                rendered_objects,
                exclusivity_keys,
                projection_generation,
                backend_address
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
            ON CONFLICT (instance_id, cluster_id, namespace)
            DO UPDATE SET
                materialization_id = EXCLUDED.materialization_id,
                instance_generation = EXCLUDED.instance_generation,
                projection_generation = EXCLUDED.projection_generation,
                state = EXCLUDED.state,
                backend_uri = EXCLUDED.backend_uri,
                backend_address = EXCLUDED.backend_address,
                rendered_objects = EXCLUDED.rendered_objects,
                exclusivity_keys = EXCLUDED.exclusivity_keys,
                reconcile_owner = NULL,
                reconcile_lease_expires_at_unix_millis = NULL
            WHERE materializations.projection_generation <= EXCLUDED.projection_generation
            RETURNING materialization_id, instance_id, instance_generation, projection_generation, cluster_id,
                namespace, state, backend_uri, backend_address, rendered_objects,
                exclusivity_keys, reconcile_owner,
                reconcile_lease_expires_at_unix_millis, reconcile_attempt
            ",
            &[
                &materialization_id,
                &instance_id,
                &instance_generation,
                &cluster_id,
                &namespace,
                &state,
                &backend_uri,
                &rendered_objects,
                &exclusivity_keys,
                &projection_generation,
                &backend_address,
            ],).await?;

    let Some(row) = row else {
        return Err(StoreError::LeaseConflict {
            message: "a newer projection already exists for this target".into(),
        });
    };

    materialization_from_row(&row)
}

async fn load_active_materialization_from_client(
    client: &impl GenericClient,
    request: &LoadActiveMaterializationRequest,
) -> StoreResult<Option<MaterializationRecord>> {
    let instance_id = request.instance_id.as_str();
    let cluster_id = request.target.cluster_id();
    let namespace = request.target.namespace();
    let row = sql::query_opt(client, "
            SELECT materialization_id, instance_id, instance_generation, projection_generation, cluster_id,
                namespace, state, backend_uri, backend_address, rendered_objects,
                exclusivity_keys, reconcile_owner,
                reconcile_lease_expires_at_unix_millis, reconcile_attempt
            FROM materializations
            WHERE instance_id = $1
                AND cluster_id = $2
                AND namespace = $3
                AND state <> 'deleted'
            ",
            &[&instance_id, &cluster_id, &namespace],).await?;

    row.as_ref().map(materialization_from_row).transpose()
}

fn lease_attempt(attempt: u64) -> StoreResult<i64> {
    i64::try_from(attempt)
        .ok()
        .filter(|value| *value > 0)
        .ok_or_else(|| {
            StoreError::invalid_argument("lease attempt must be a positive signed 64-bit integer")
        })
}
