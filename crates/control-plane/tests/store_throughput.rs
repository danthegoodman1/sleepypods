//! Lifecycle transitions per second through a latency relay in front of
//! Postgres, with several writers that each cycle one instance through wake
//! and sleep. A local and a remote dispatcher read the change history as they
//! do in production, and a probe route times each create and its delivery to
//! both. The measurement runs when `SLEEPYPODS_STORE_THROUGHPUT_SECONDS`
//! names how long to drive each latency:
//!
//! ```text
//! SLEEPYPODS_POSTGRES_URL=postgres://... SLEEPYPODS_STORE_THROUGHPUT_SECONDS=10 \
//!   cargo test --release -p control-plane --test store_throughput -- --nocapture
//! ```
#[path = "support/postgres_relay.rs"]
mod postgres_relay;
mod support;

use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

use control_plane::{
    materialization::AcceptWakeRequest, BackendEndpoint, BeginSleepRequest,
    ClaimMaterializationsRequest, CompleteWakeReconciliationRequest, CompleteWakeRequest,
    ControlPlaneStore, CreateInstanceRequest, CreateWorkloadClassVersionRequest,
    FinalizeSleepReconciliationRequest, FinalizeSleepRequest, InstanceId, InstanceRecord,
    MaterializationState, MaterializationTarget, PostgresStore, PostgresStoreConfig,
    RecordMaterializationRequest,
};
use control_plane::{
    CreateRouteBindingRequest, OperatorStore, RouteBindingId, RouteHost, RouteIdentity,
};
use tokio::time::sleep;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const WRITERS: [usize; 5] = [1, 8, 16, 32, 64];
const LATENCIES: [Duration; 2] = [Duration::from_micros(500), Duration::from_millis(2)];
const LEASE: Duration = Duration::from_secs(60);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lifecycle_transitions_per_second_through_a_latency_relay() -> TestResult {
    let (Ok(base), Ok(seconds)) = (
        std::env::var("SLEEPYPODS_POSTGRES_URL"),
        std::env::var("SLEEPYPODS_STORE_THROUGHPUT_SECONDS"),
    ) else {
        return Ok(());
    };
    let duration = Duration::from_secs(seconds.parse()?);
    let schema = format!(
        "throughput_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos()
    );
    let (admin, connection) = tokio_postgres::connect(&base, tokio_postgres::NoTls).await?;
    let admin_task = tokio::spawn(connection);
    admin
        .batch_execute(&format!("CREATE SCHEMA {schema}"))
        .await?;
    let result = measure(&base, &schema, duration).await;
    admin
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .await?;
    admin_task.abort();
    result
}

fn with_search_path(url: &str, schema: &str) -> String {
    let separator = if url.contains('?') { '&' } else { '?' };
    format!("{url}{separator}options=-csearch_path%3D{schema}")
}

async fn measure(base: &str, schema: &str, duration: Duration) -> TestResult {
    let direct = PostgresStoreConfig::new(with_search_path(base, schema))?;
    let setup = PostgresStore::connect(&direct).await?;
    let class = support::workload_class();
    setup
        .create_workload_class_version(CreateWorkloadClassVersionRequest::new(class.clone()))
        .await?;
    for (writers, latency) in LATENCIES
        .into_iter()
        .flat_map(|latency| WRITERS.map(|writers| (writers, latency)))
    {
        let relay = postgres_relay::Relay::with_latency(base, latency).await?;
        let mut config = PostgresStoreConfig::new(with_search_path(&relay.url(base)?, schema))?;
        config.max_connections = writers + 2;
        let store: Arc<dyn ControlPlaneStore> = Arc::new(PostgresStore::connect(&config).await?);
        let transitions = Arc::new(AtomicU64::new(0));
        let mut instances = Vec::with_capacity(writers);
        for writer in 0..writers {
            let id = InstanceId::new(format!("writer-{writers}-{}-{writer}", latency.as_micros()))?;
            let instance = store
                .create_instance(CreateInstanceRequest::new(id, class.reference.clone()))
                .await?
                .instance;
            let target = MaterializationTarget::new(format!("writer-{writer}"), "apps")?;
            instances.push((instance, target));
        }
        // The remote replica shares only the database with the writers.
        let remote: Arc<dyn ControlPlaneStore> = Arc::new(
            PostgresStore::connect(&PostgresStoreConfig::new(with_search_path(
                &relay.url(base)?,
                schema,
            ))?)
            .await?,
        );
        let probes = Probes::default();
        let local_lag = Deliveries::default();
        let remote_lag = Deliveries::default();
        let events = Arc::new(AtomicU64::new(0));
        let dispatchers = [
            tokio::spawn(dispatch(
                store.clone(),
                probes.clone(),
                local_lag.clone(),
                events.clone(),
            )),
            tokio::spawn(dispatch(
                remote.clone(),
                probes.clone(),
                remote_lag.clone(),
                Default::default(),
            )),
        ];
        sleep(Duration::from_millis(500)).await;
        events.store(0, Ordering::SeqCst);
        let probe_target = instances[0].0.id.clone();
        let started = Instant::now();
        let deadline = started + duration;
        let probe = tokio::spawn(probe(
            store.clone(),
            probe_target,
            format!("{writers}-{}", latency.as_micros()),
            deadline,
            probes.clone(),
        ));
        let mut running = tokio::task::JoinSet::new();
        for (instance, target) in instances {
            let (store, transitions) = (store.clone(), transitions.clone());
            running.spawn(async move {
                cycle_until(&*store, instance, &target, deadline, &transitions).await
            });
        }
        while let Some(finished) = running.join_next().await {
            finished??;
        }
        let elapsed = started.elapsed().as_secs_f64();
        let count = transitions.load(Ordering::SeqCst);
        let writes = probe.await??;
        sleep(Duration::from_millis(700)).await;
        // Both replicas owe every probe, so a slow one gets time to finish.
        let delivered = tokio::time::timeout(Duration::from_secs(10), async {
            while [&local_lag, &remote_lag]
                .iter()
                .any(|lag| lag.lock().unwrap().len() < writes.len())
            {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        for dispatcher in dispatchers {
            dispatcher.abort();
            let stopped = dispatcher
                .await
                .expect_err("a dispatcher runs until aborted");
            if !stopped.is_cancelled() {
                return Err(stopped.into());
            }
        }
        delivered.map_err(|_| "a dispatcher missed a probe")?;
        eprintln!(
            "{writers} writers, {} ms per round trip: {count} transitions in {elapsed:.1} s, {:.0} per second",
            latency.as_secs_f64() * 1000.0,
            count as f64 / elapsed,
        );
        let local = local_lag.lock().unwrap().clone();
        let remote = remote_lag.lock().unwrap().clone();
        let events = events.load(Ordering::SeqCst);
        eprintln!(
            "    probes sent={} write {} | local push n={} {} | remote push n={} {} | events={events} per transition={:.2}",
            writes.len(),
            percentiles(&writes),
            local.len(),
            percentiles(local.values()),
            remote.len(),
            percentiles(remote.values()),
            events as f64 / count as f64,
        );
    }
    Ok(())
}

/// When each probe route's create started.
type Probes = Arc<Mutex<HashMap<String, Instant>>>;

/// How long each probe took to reach one dispatcher for the first time.
type Deliveries = Arc<Mutex<HashMap<String, Duration>>>;

fn percentiles<'a>(values: impl IntoIterator<Item = &'a Duration>) -> String {
    let mut sorted: Vec<_> = values.into_iter().copied().collect();
    sorted.sort();
    if sorted.is_empty() {
        return "none".into();
    }
    let at = |q: f64| sorted[((sorted.len() - 1) as f64 * q) as usize].as_secs_f64() * 1000.0;
    format!(
        "p50={:.1}ms p95={:.1}ms max={:.1}ms",
        at(0.5),
        at(0.95),
        at(1.0)
    )
}

/// Creates one route every 20 ms and times each create.
async fn probe(
    store: Arc<dyn ControlPlaneStore>,
    instance: InstanceId,
    label: String,
    deadline: Instant,
    probes: Probes,
) -> TestResult<Vec<Duration>> {
    let mut writes = Vec::new();
    while Instant::now() < deadline {
        let id = format!("probe-{label}-{}", writes.len());
        let started = Instant::now();
        // Recorded first, so a push that beats the answer still finds it.
        probes.lock().unwrap().insert(id.clone(), started);
        store
            .create_route_binding(CreateRouteBindingRequest::new(
                RouteBindingId::new(id.clone())?,
                instance.clone(),
                RouteIdentity::Http {
                    host: RouteHost::exact(format!("{id}.test"))?,
                    path: None,
                },
            ))
            .await?;
        writes.push(started.elapsed());
        sleep(Duration::from_millis(20)).await;
    }
    Ok(writes)
}

/// The control plane's dispatcher loop, timing each probe from the start of
/// its create to its delivery here.
async fn dispatch(
    store: Arc<dyn ControlPlaneStore>,
    probes: Probes,
    lag: Deliveries,
    events: Arc<AtomicU64>,
) {
    let mut cursor = store.load_route_change_revision().await.unwrap();
    let signal = store.route_change_signal();
    let mut poll = tokio::time::interval(Duration::from_millis(250));
    loop {
        tokio::select! { _ = signal.notified() => {}, _ = poll.tick() => {} }
        loop {
            let batch = store.load_route_changes(cursor, 1024).await.unwrap();
            assert!(!batch.reset, "the dispatcher fell behind retention");
            let full = batch.events.len() == 1024;
            events.fetch_add(batch.events.len() as u64, Ordering::SeqCst);
            for event in &batch.events {
                if let Some(id) = event["route_binding_id"].as_str() {
                    if let Some(started) = probes.lock().unwrap().get(id) {
                        lag.lock()
                            .unwrap()
                            .entry(id.to_owned())
                            .or_insert_with(|| started.elapsed());
                    }
                }
            }
            cursor = batch.cursor;
            if !full {
                break;
            }
        }
    }
}

/// Wakes and sleeps `instance` until `deadline`. Each cycle is four
/// instance transitions: Cold to Waking to Running to Draining to Cold.
async fn cycle_until(
    store: &dyn ControlPlaneStore,
    mut instance: InstanceRecord,
    target: &MaterializationTarget,
    deadline: Instant,
    transitions: &AtomicU64,
) -> TestResult {
    while Instant::now() < deadline {
        let pending = RecordMaterializationRequest::new(
            instance.id.clone(),
            instance.generation.next(),
            target.clone(),
            MaterializationState::Pending,
        );
        let waking = store
            .accept_wake(AcceptWakeRequest {
                expected_generation: instance.generation,
                pending,
            })
            .await?;
        let claimed = claim(store, MaterializationState::Pending, target).await?;
        let complete = CompleteWakeRequest::new(
            waking.id.clone(),
            waking.generation,
            target.clone(),
            BackendEndpoint::new("http://throughput.apps:80")?,
        );
        let running = store
            .complete_wake_reconciliation(CompleteWakeReconciliationRequest::new(
                claimed.id.clone(),
                "throughput",
                claimed.reconciliation_lease.as_ref().unwrap().attempt,
                complete,
            ))
            .await?
            .instance;
        let draining = store
            .begin_sleep(
                BeginSleepRequest::new(running.id.clone(), running.generation, target.clone())
                    .with_drain_grace_timeout(Duration::ZERO),
            )
            .await?
            .instance;
        let claimed = claim(store, MaterializationState::Deleting, target).await?;
        instance = store
            .finalize_sleep_reconciliation(FinalizeSleepReconciliationRequest::new(
                claimed.id.clone(),
                "throughput",
                claimed.reconciliation_lease.as_ref().unwrap().attempt,
                FinalizeSleepRequest::new(draining.id, draining.generation, target.clone()),
            ))
            .await?
            .instance;
        transitions.fetch_add(4, Ordering::SeqCst);
    }
    Ok(())
}

async fn claim(
    store: &dyn ControlPlaneStore,
    state: MaterializationState,
    target: &MaterializationTarget,
) -> TestResult<control_plane::MaterializationRecord> {
    Ok(store
        .claim_due_materializations(ClaimMaterializationsRequest::new(
            state,
            target.clone(),
            "throughput",
            LEASE,
            1,
        ))
        .await?
        .pop()
        .ok_or("no row is due")??
        .record)
}
