//! Database round trips per lifecycle operation, counted at a relay in front
//! of Postgres once the session has served each operation before.
use super::lifecycle_recovery::{accepted, class, running, target, with_store, LEASE};
use super::*;
use control_plane::{
    api::{pb, StoreBackedProxyApi, StoreBackedSidecarApi},
    KubernetesClientFuture, KubernetesClientResult, KubernetesMaterializer,
    KubernetesMaterializerClient, KubernetesObject,
};
use pb::{
    proxy_control_plane_server::ProxyControlPlane,
    sidecar_control_plane_server::SidecarControlPlane,
};
use std::sync::Arc;

/// A Kubernetes client whose objects exist and whose reporting Pod is a
/// member of its projection.
#[derive(Clone, Default)]
struct MemberPods;

impl KubernetesMaterializerClient for MemberPods {
    fn apply_object<'a>(
        &'a self,
        object: &'a KubernetesObject,
        _precondition: Option<&'a control_plane::projection::LiveObjectIdentity>,
    ) -> KubernetesClientFuture<
        'a,
        KubernetesClientResult<control_plane::projection::LiveObjectIdentity>,
    > {
        Box::pin(async move {
            Ok(
                control_plane::projection::LiveObjectMetadata::from_rendered_object(object)
                    .identity,
            )
        })
    }
    fn delete_object<'a>(
        &'a self,
        _object: &'a RenderedObjectRef,
        _precondition: &'a control_plane::projection::LiveObjectIdentity,
    ) -> KubernetesClientFuture<'a, KubernetesClientResult<()>> {
        Box::pin(async { Ok(()) })
    }
    fn wait_for_readiness<'a>(
        &'a self,
        _objects: &'a [RenderedObjectRef],
    ) -> KubernetesClientFuture<'a, KubernetesClientResult<BackendEndpoint>> {
        Box::pin(async { Ok(BackendEndpoint::new("http://ready.apps:80").unwrap()) })
    }
    fn verify_idle_member<'a>(
        &'a self,
        _objects: &'a [RenderedObjectRef],
        _identity: &'a control_plane::materializer::IdleMemberIdentity,
    ) -> KubernetesClientFuture<'a, KubernetesClientResult<()>> {
        Box::pin(async { Ok(()) })
    }
}

/// Round trips a proxy's wake of a Cold instance may take.
const WAKE_BUDGET: u64 = 2;
/// Round trips to publish a claimed wake's verified backend.
const COMPLETION_BUDGET: u64 = 1;
/// Round trips a sidecar's accepted idle report may take.
const IDLE_BUDGET: u64 = 3;
/// Round trips the lease check around one Kubernetes mutation may take.
const FENCING_BUDGET: u64 = 7;

/// Round trips `operation` takes on `relay`.
async fn round_trips<T>(
    relay: &postgres_relay::Relay,
    operation: impl std::future::Future<Output = T>,
) -> (u64, T) {
    let before = relay.round_trips();
    let value = operation.await;
    (relay.round_trips() - before, value)
}

/// A single session reuses the statements prepared during warmup.
async fn relayed_store(
    raw: &tokio_postgres::Client,
    latency: Duration,
) -> TestResult<(postgres_relay::Relay, PostgresStore)> {
    let base = std::env::var("SLEEPYPODS_POSTGRES_URL")?;
    let schema: String = raw
        .query_one("SELECT current_schema()::text", &[])
        .await?
        .get(0);
    let relay = postgres_relay::Relay::with_latency(&base, latency).await?;
    let mut cfg =
        PostgresStoreConfig::new(connection_url_with_search_path(&relay.url(&base)?, &schema))?;
    cfg.max_connections = 1;
    Ok((relay, PostgresStore::connect(&cfg).await?))
}

#[tokio::test]
async fn postgres_lifecycle_operations_fit_their_round_trip_budgets() -> TestResult {
    with_store(|store, raw| async move {
        let (relay, relayed) = relayed_store(&raw, Duration::ZERO).await?;
        let relayed: Arc<dyn ControlPlaneStore> = Arc::new(relayed);
        let class = class(&store, "round-trip-class").await?;
        // Each operation has a target of its own, so a claim finds only its row.
        let (wake_target, idle_target, renew_target) = (
            target("round-trip-wake"),
            target("round-trip-idle"),
            target("round-trip-renew"),
        );
        let proxy = StoreBackedProxyApi::new(
            relayed.clone(),
            KubernetesMaterializer::new(MemberPods),
            wake_target,
        );
        let sidecar = StoreBackedSidecarApi::new(
            relayed.clone(),
            KubernetesMaterializer::new(MemberPods),
            idle_target.clone(),
        );

        let mut counts = Vec::new();
        for pass in ["warm", "measured"] {
            let cold = store
                .create_instance(create_instance_request(
                    &format!("round-trip-wake-{pass}"),
                    class.reference.clone(),
                    vec![],
                ))
                .await?
                .instance;
            let (wake, response) = round_trips(
                &relay,
                proxy.wake_instance(tonic::Request::new(pb::ProxyWakeInstanceRequest {
                    instance_id: cold.id.as_str().to_owned(),
                    expected_generation: cold.generation.get(),
                })),
            )
            .await;
            response?;

            let awake =
                running(&store, &class, &idle_target, &format!("round-trip-idle-{pass}")).await?;
            raw.execute(
                "UPDATE materializations SET state_entered_at_unix_millis = state_entered_at_unix_millis - 600000 WHERE materialization_id = $1",
                &[&awake.materialization.id.as_str()],
            )
            .await?;
            let (idle, response) = round_trips(
                &relay,
                sidecar.report_idle(tonic::Request::new(pb::SidecarReportIdleRequest {
                    instance_id: awake.instance.id.as_str().to_owned(),
                    expected_generation: awake.materialization.projection_generation.get(),
                    active_count: 0,
                    pod_uid: "pod-uid".to_owned(),
                })),
            )
            .await;
            let response = response?.into_inner();
            assert!(
                matches!(
                    response.outcome,
                    Some(pb::sidecar_report_idle_response::Outcome::Accepted(_))
                ),
                "{response:?}"
            );

            let pending =
                accepted(&store, &class, &renew_target, &format!("round-trip-renew-{pass}"))
                    .await?;
            let claimed =
                claim_next(&store, MaterializationState::Pending, &renew_target, "driver", LEASE)
                .await?
                .ok_or("no Pending row is due")?;
            assert_eq!(claimed.id, pending.id);
            let (renew, renewed) = round_trips(
                &relay,
                relayed.renew_materialization_reconciliation_lease(
                    RenewMaterializationReconciliationLeaseRequest::new(
                        claimed.id.clone(),
                        "driver",
                        claimed.reconciliation_lease.as_ref().unwrap().attempt,
                        claimed.instance_generation,
                        LEASE,
                        MaterializationState::Pending,
                    ),
                ),
            )
            .await;
            assert!(renewed?);
            let (completion, completed) = round_trips(
                &relay,
                relayed.complete_wake_reconciliation(CompleteWakeReconciliationRequest::new(
                    claimed.id.clone(),
                    "driver",
                    claimed.reconciliation_lease.as_ref().unwrap().attempt,
                    complete_for_reconciled_pending(&claimed, "http://10.0.0.1:80"),
                )),
            )
            .await;
            let completed = completed?;
            assert_eq!(completed.instance.state, InstanceState::Running);
            assert_eq!(completed.materialization.state, MaterializationState::Ready);
            counts.push((pass, wake, idle, renew, completion));
        }
        eprintln!("round trips (wake acceptance, idle report, fencing one mutation, completion): {counts:?}");
        let (_, wake, idle, renew, completion) = counts[1];
        assert!(completion <= COMPLETION_BUDGET, "wake completion took {completion} round trips");
        assert!(wake <= WAKE_BUDGET, "wake acceptance took {wake} round trips");
        assert!(idle <= IDLE_BUDGET, "an idle report took {idle} round trips");
        assert!(
            renew <= FENCING_BUDGET,
            "fencing one mutation took {renew} round trips"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn postgres_claims_a_burst_in_one_round_trip() -> TestResult {
    with_store(|store, raw| async move {
        let (relay, relayed) = relayed_store(&raw, Duration::from_millis(2)).await?;
        let class = class(&store, "burst-class").await?;
        let target = target("burst");
        let claim = || {
            relayed.claim_due_materializations(ClaimMaterializationsRequest::new(
                MaterializationState::Pending,
                target.clone(),
                "driver",
                LEASE,
                64,
            ))
        };
        // Prepare the statement on the same connection as the measured claim.
        assert!(claim().await?.is_empty());
        for index in 0..35 {
            accepted(&store, &class, &target, &format!("burst-{index}")).await?;
        }
        let start = std::time::Instant::now();
        let (trips, rows) = round_trips(&relay, claim()).await;
        eprintln!("35 due wakes, trips={trips}, elapsed={:?}", start.elapsed());
        let claims = rows?;
        assert_eq!(claims.len(), 35);
        for claim in claims {
            let claim = claim?;
            let instance = claim
                .waking_instance
                .ok_or("claim requires a follow-up read")?;
            assert_eq!(instance.id, claim.record.instance_id);
            assert_eq!(instance.generation, claim.record.instance_generation);
            assert_eq!(instance.state, InstanceState::Waking);
            assert!(!claim.operation_remaining.is_zero());
        }
        assert_eq!(trips, 1);
        assert!(claim().await?.is_empty());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn postgres_route_creation_round_trips_stay_bounded_as_bundles_grow() -> TestResult {
    with_store(|store, raw| async move {
        let (relay, relayed) = relayed_store(&raw, Duration::from_millis(1)).await?;
        let class = class(&store, "route-bundle").await?;
        for (name, total) in [("warm", 1), ("single", 1), ("small", 16), ("large", 256)] {
            let routes = (0..total)
                .map(|n| http_identity(&format!("{name}-{n}.example.test"), None))
                .collect();
            let instance = create_instance_request(name, class.reference.clone(), routes);
            let create = async {
                let start = std::time::Instant::now();
                let (trips, result) =
                    round_trips(&relay, relayed.create_instance(instance.clone())).await;
                eprintln!(
                    "bundle {total} ({name}): {trips} trips in {:?}",
                    start.elapsed()
                );
                assert!(
                    name == "warm" || trips <= 10,
                    "{total} routes took {trips} trips"
                );
                let created = result?;
                assert!(created
                    .route_bindings
                    .iter()
                    .map(|route| (&route.id, &route.identity))
                    .eq(instance
                        .route_bindings
                        .iter()
                        .map(|route| (&route.id, &route.identity))));
                Ok::<_, StoreError>(())
            };
            if total == 256 {
                // A direct writer on a distinct suffix contends only on
                // shared database work. Report timing, gate on trip counts.
                let unrelated = async {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    let start = std::time::Instant::now();
                    store
                        .create_instance(create_instance_request(
                            "unrelated",
                            class.reference.clone(),
                            vec![http_identity("unrelated.other.com", None)],
                        ))
                        .await?;
                    eprintln!("independent creation took {:?}", start.elapsed());
                    Ok::<_, StoreError>(())
                };
                tokio::try_join!(create, unrelated)?;
            } else {
                create.await?;
            }
        }
        Ok(())
    })
    .await
}
