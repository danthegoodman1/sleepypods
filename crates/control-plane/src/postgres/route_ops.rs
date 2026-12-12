use std::collections::{HashMap, HashSet};

use deadpool_postgres::{GenericClient, Transaction};

use crate::{
    route::{
        CreateRouteBindingRequest, DeleteRouteBindingRequest, GetRouteBindingRequest, HostRules,
        ResolveHostRulesRequest, RouteBindingRecord, RouteEntry, RouteKind, RouteRule,
        HOST_RULE_OVERHEAD_BYTES, MAX_HOST_RULES, MAX_HOST_RULES_BYTES,
    },
    store::{StoreError, StoreResult},
};

use super::{
    connection::PostgresStore,
    error::map_postgres_error,
    mapping::{
        route_binding_from_row, route_binding_row_from_row, route_host_kind_to_db,
        route_identity_key,
    },
    sql,
};

pub(crate) async fn create_route_binding(
    store: &PostgresStore,
    request: CreateRouteBindingRequest,
) -> StoreResult<RouteBindingRecord> {
    let mut client = store.client().await?;
    let transaction = client.transaction().await.map_err(map_postgres_error)?;
    let binding = RouteBindingRecord {
        id: request.route_binding_id,
        instance_id: request.instance_id,
        identity: request.identity,
    };
    match insert_route_bindings(&transaction, std::slice::from_ref(&binding)).await {
        Ok(()) => {
            transaction.commit().await.map_err(map_postgres_error)?;
            return Ok(binding);
        }
        Err(StoreError::AlreadyExists { .. }) => {}
        Err(error) => return Err(error),
    }
    transaction.rollback().await.map_err(map_postgres_error)?;
    // A binding holds this ID or this identity. The binding under this ID is
    // the one the request describes when it names the same instance and identity.
    match load_route_binding_record(&client, binding.id.as_str()).await? {
        Some(stored) if stored == binding => Ok(stored),
        _ => Err(StoreError::AlreadyExists {
            resource: "route binding",
        }),
    }
}

pub(crate) async fn get_route_binding(
    store: &PostgresStore,
    request: GetRouteBindingRequest,
) -> StoreResult<Option<RouteBindingRecord>> {
    let client = store.client().await?;

    load_route_binding_record(&client, request.route_binding_id.as_str()).await
}

pub(crate) async fn delete_route_binding(
    store: &PostgresStore,
    request: DeleteRouteBindingRequest,
) -> StoreResult<bool> {
    let client = store.client().await?;
    let route_binding_id = request.route_binding_id.as_str();
    let deleted = sql::execute(
        &client,
        "DELETE FROM route_bindings WHERE route_binding_id = $1",
        &[&route_binding_id],
    )
    .await?;

    Ok(deleted > 0)
}

// One statement reads every applicable binding, its instance and the target's
// ready backend from the same MVCC snapshot. The order is the ranking
// `HostRules` keeps: exact host, longer suffix, longer path prefix.
pub(crate) const HOST_RULES_SQL: &str = "
    SELECT bindings.route_binding_id, bindings.instance_id, bindings.identity_kind,
        bindings.host_kind, bindings.host, bindings.path_prefix,
        instances.state, instances.generation, ready.backend_uri, ready.backend_address,
        ready.projection_generation
    FROM route_bindings bindings JOIN instances USING (instance_id)
    LEFT JOIN LATERAL (
        SELECT backend_uri, backend_address, projection_generation FROM materializations
        WHERE instance_id = bindings.instance_id
            AND instance_generation = instances.generation
            AND cluster_id = $4 AND namespace = $5 AND state = 'ready'
        LIMIT 1
    ) ready ON true
    WHERE bindings.identity_kind = $1
        AND ((bindings.host_kind = 'exact' AND bindings.host = $2)
            OR (bindings.host_kind = 'wildcard_suffix' AND bindings.host = ANY($3::text[])))
    ORDER BY (bindings.host_kind = 'exact') DESC, octet_length(bindings.host) DESC,
        COALESCE(octet_length(bindings.path_prefix), 0) DESC, bindings.route_binding_id
    LIMIT $6
";

pub(crate) async fn resolve_host_rules(
    store: &PostgresStore,
    request: ResolveHostRulesRequest,
) -> StoreResult<HostRules> {
    let client = store.client().await?;
    let host = request.host.as_str();
    let suffixes: Vec<&str> = proper_suffixes(host).collect();
    let rows = sql::query(
        &client,
        HOST_RULES_SQL,
        &[
            &route_kind_to_db(request.kind),
            &host,
            &suffixes,
            &request.target.cluster_id(),
            &request.target.namespace(),
            &(MAX_HOST_RULES as i64 + 1),
        ],
    )
    .await?;
    if rows.len() > MAX_HOST_RULES {
        return Err(StoreError::invalid_argument(format!(
            "more than {MAX_HOST_RULES} route bindings apply to host {host}"
        )));
    }
    let rules = rows
        .iter()
        .map(|row| {
            let route = route_binding_row_from_row(row)?;
            let state: String = row.get("state");
            let backend_uri: Option<String> = row.get("backend_uri");
            let backend_address: Option<String> = row.get("backend_address");
            let projection_generation: Option<i64> = row.get("projection_generation");
            Ok(RouteRule {
                identity: route.identity,
                entry: RouteEntry {
                    route_binding_id: route.id,
                    instance_id: route.instance_id,
                    instance_state: super::mapping::instance_state_from_db(&state)?,
                    instance_generation: super::mapping::generation_from_i64(
                        row.get("generation"),
                    )?,
                    backend: super::mapping::backend_endpoint_from_row(
                        backend_uri,
                        backend_address,
                    )?,
                    projection_generation: projection_generation
                        .map(super::mapping::generation_from_i64)
                        .transpose()?,
                },
            })
        })
        .collect::<StoreResult<Vec<_>>>()?;
    Ok(HostRules::ranked(rules))
}

fn route_kind_to_db(kind: RouteKind) -> &'static str {
    match kind {
        RouteKind::Http => "http",
        RouteKind::Sni => "sni",
    }
}

/// The proper suffixes of `host`, longest first: the names whose wildcard
/// bindings apply to it.
fn proper_suffixes(host: &str) -> impl Iterator<Item = &str> {
    host.match_indices('.').map(|(index, _)| &host[index + 1..])
}

/// Single and bundled creates use the same write. The supplied records
/// already contain the canonical values and remain in request order.
pub(super) async fn insert_route_bindings(
    transaction: &Transaction<'_>,
    bindings: &[RouteBindingRecord],
) -> StoreResult<()> {
    if bindings.is_empty() {
        return Ok(());
    }
    let mut ids = Vec::with_capacity(bindings.len());
    let mut instances = Vec::with_capacity(bindings.len());
    let mut keys = Vec::with_capacity(bindings.len());
    let mut kinds = Vec::with_capacity(bindings.len());
    let mut host_kinds = Vec::with_capacity(bindings.len());
    let mut hosts = Vec::with_capacity(bindings.len());
    let mut paths = Vec::with_capacity(bindings.len());
    for binding in bindings {
        let identity = &binding.identity;
        ids.push(binding.id.as_str());
        instances.push(binding.instance_id.as_str());
        keys.push(route_identity_key(identity));
        kinds.push(route_kind_to_db(identity.kind()));
        host_kinds.push(route_host_kind_to_db(identity.host().kind()));
        hosts.push(identity.host().as_str());
        paths.push(identity.path_prefix().map(|path| path.as_str()));
    }

    // Serialize before inserting, so competing bundles cannot hold unique
    // keys while waiting for this lock. Each subsequent statement gets a
    // fresh READ COMMITTED snapshot. Concurrent deletes only free space.
    sql::execute(
        transaction,
        "SELECT pg_advisory_xact_lock('route_bindings'::regclass::oid::bigint)",
        &[],
    )
    .await?;
    sql::execute(
        transaction,
        "
        INSERT INTO route_bindings (
            route_binding_id, instance_id, identity_key, identity_kind, host_kind, host, path_prefix
        )
        SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[],
                             $5::text[], $6::text[], $7::text[])",
        &[&ids, &instances, &keys, &kinds, &host_kinds, &hosts, &paths],
    )
    .await?;
    for kind in [RouteKind::Http, RouteKind::Sni] {
        check_host_rule_room(transaction, kind, bindings).await?;
    }
    Ok(())
}

// Keep the common exact-host query indexable even with a generic plan.
// Only a new wildcard requires finding every bound name below its suffix.
macro_rules! host_loads {
    ($descendants:literal) => {
        concat!(
            "SELECT host_kind, host, count(*) AS rules,
                sum(octet_length(route_binding_id) + octet_length(instance_id)
                    + octet_length(host) + COALESCE(octet_length(path_prefix), 0)) AS text_bytes
             FROM route_bindings
             WHERE identity_kind = $1 AND (
                (host_kind = 'exact' AND host = ANY($2::text[]))
                OR (host_kind = 'wildcard_suffix' AND host = ANY($3::text[]))",
            $descendants,
            ") GROUP BY host_kind, host"
        )
    };
}

/// Check each affected name against the final transaction state. For an
/// unbound name the largest set is immediately below a wildcard suffix.
/// Include all wildcard ancestors, even if no rule on them changed.
async fn check_host_rule_room(
    transaction: &Transaction<'_>,
    kind: RouteKind,
    bindings: &[RouteBindingRecord],
) -> StoreResult<()> {
    let mut exact_hosts = HashSet::new();
    let mut suffixes = HashSet::new();
    let mut roots = HashSet::new();
    for route in bindings
        .iter()
        .filter(|route| route.identity.kind() == kind)
    {
        let host = route.identity.host();
        suffixes.extend(proper_suffixes(host.as_str()));
        if host.is_wildcard() {
            roots.insert(host.as_str());
            suffixes.insert(host.as_str());
        } else {
            exact_hosts.insert(host.as_str());
        }
    }
    if exact_hosts.is_empty() && roots.is_empty() {
        return Ok(());
    }
    let kind = route_kind_to_db(kind);
    let exact_hosts: Vec<_> = exact_hosts.into_iter().collect();
    let suffixes: Vec<_> = suffixes.into_iter().collect();
    let rows = if roots.is_empty() {
        sql::query(
            transaction,
            host_loads!(""),
            &[&kind, &exact_hosts, &suffixes],
        )
        .await?
    } else {
        // Hosts never contain '%' or backslash. An underscore is literal.
        let patterns: Vec<_> = roots
            .iter()
            .filter(|root| !proper_suffixes(root).any(|ancestor| roots.contains(ancestor)))
            .map(|root| format!("%.{}", root.replace('_', r"\_")))
            .collect();
        sql::query(
            transaction,
            host_loads!(" OR host LIKE ANY($4::text[])"),
            &[&kind, &exact_hosts, &suffixes, &patterns],
        )
        .await?
    };

    #[derive(Clone, Copy)]
    struct Load {
        rules: usize,
        bytes: usize,
    }
    let mut exact: HashMap<String, Load> = HashMap::new();
    let mut wildcards: HashMap<String, Load> = HashMap::new();
    for row in rows {
        let names = if row.get::<_, &str>("host_kind") == "exact" {
            &mut exact
        } else {
            &mut wildcards
        };
        let rules = row.get::<_, i64>("rules") as usize;
        let bytes = row.get::<_, i64>("text_bytes") as usize + rules * HOST_RULE_OVERHEAD_BYTES;
        names.insert(row.get("host"), Load { rules, bytes });
    }
    let check = |name: &str, own: Load, names: &str| {
        let load = proper_suffixes(name)
            .filter_map(|suffix| wildcards.get(suffix))
            .fold(own, |total, load| Load {
                rules: total.rules + load.rules,
                bytes: total.bytes + load.bytes,
            });
        let names = format!("{names} {name}");
        if load.rules > MAX_HOST_RULES {
            return Err(StoreError::invalid_argument(format!(
                "the route binding would give {names} more than {MAX_HOST_RULES} route rules"
            )));
        }
        if load.bytes > MAX_HOST_RULES_BYTES {
            return Err(StoreError::invalid_argument(format!(
                "the route binding would give {names} route rules over {MAX_HOST_RULES_BYTES} bytes"
            )));
        }
        Ok(())
    };
    for (name, own) in exact {
        check(&name, own, "host")?;
    }
    for (name, own) in &wildcards {
        check(name, *own, "the names under")?;
    }
    Ok(())
}

async fn load_route_binding_record(
    client: &impl GenericClient,
    route_binding_id: &str,
) -> StoreResult<Option<RouteBindingRecord>> {
    let row = sql::query_opt(
        client,
        "
            SELECT route_binding_id, instance_id, identity_kind, host_kind, host, path_prefix
            FROM route_bindings
            WHERE route_binding_id = $1
            ",
        &[&route_binding_id],
    )
    .await?;

    row.as_ref().map(route_binding_from_row).transpose()
}
