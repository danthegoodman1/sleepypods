use super::*;
use control_plane::api::RouteSubscriptionBroker;
use std::sync::Arc;

#[tokio::test]
async fn postgres_runtime_ordered_notifications_and_retention() -> TestResult {
    let Ok(base) = std::env::var("SLEEPYPODS_POSTGRES_URL") else {
        return Ok(());
    };
    let schema = unique_schema_name();
    let (admin, connection) = tokio_postgres::connect(&base, NoTls).await?;
    let admin_task = tokio::spawn(connection);
    admin
        .batch_execute(&format!("CREATE SCHEMA {schema}"))
        .await?;
    let config = PostgresStoreConfig::new(connection_url_with_search_path(&base, &schema))?;
    let pg = PostgresStore::connect(&config).await?;
    let result = ordered_notifications(pg, &config).await;
    admin
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .await?;
    admin_task.abort();
    result
}

/// Waits until no wake has arrived for 300 ms.
async fn settle(signal: &tokio::sync::Notify) {
    while tokio::time::timeout(Duration::from_millis(300), signal.notified())
        .await
        .is_ok()
    {}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn postgres_racing_readers_share_one_ordered_history() -> TestResult {
    let Ok(base) = std::env::var("SLEEPYPODS_POSTGRES_URL") else {
        return Ok(());
    };
    let schema = unique_schema_name();
    let (admin, connection) = tokio_postgres::connect(&base, NoTls).await?;
    let admin_task = tokio::spawn(connection);
    admin
        .batch_execute(&format!("CREATE SCHEMA {schema}"))
        .await?;
    let config = PostgresStoreConfig::new(connection_url_with_search_path(&base, &schema))?;
    let result = racing_readers(&config).await;
    admin
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .await?;
    admin_task.abort();
    result
}

/// Every writer creates and deletes its own binding while three replicas race
/// to number and read the changes in small pages.
async fn racing_readers(config: &PostgresStoreConfig) -> TestResult {
    const WRITERS: usize = 8;
    const CYCLES: usize = 30;
    const EVENTS: usize = WRITERS * CYCLES * 2;
    let store = Arc::new(PostgresStore::connect(config).await?);
    let class = workload_class("racing-readers", 1);
    store
        .create_workload_class_version(CreateWorkloadClassVersionRequest::new(class.clone()))
        .await?;
    store
        .create_instance(create_instance_request(
            "racing",
            class.reference.clone(),
            vec![],
        ))
        .await?;
    let start = store.load_route_change_revision().await?;

    let mut readers = Vec::new();
    for _ in 0..3 {
        let replica = PostgresStore::connect(config).await?;
        readers.push(tokio::spawn(async move {
            let (mut cursor, mut seen) = (start, Vec::new());
            while seen.len() < EVENTS {
                let batch = replica.load_route_changes(cursor, 7).await.unwrap();
                assert!(!batch.reset, "a reader inside retention never resets");
                assert_eq!(
                    batch.cursor - cursor,
                    batch.events.len() as u64,
                    "revisions have no gaps"
                );
                cursor = batch.cursor;
                seen.extend(batch.events);
            }
            seen
        }));
    }
    let mut writers = tokio::task::JoinSet::new();
    for writer in 0..WRITERS {
        let store = store.clone();
        writers.spawn(async move {
            let id = format!("racing-{writer}");
            for _ in 0..CYCLES {
                store
                    .create_route_binding(create_route_binding_request(
                        &id,
                        "racing",
                        http_identity(&format!("{id}.example.test"), None),
                    ))
                    .await
                    .unwrap();
                assert!(store
                    .delete_route_binding(DeleteRouteBindingRequest::new(
                        RouteBindingId::new(id.clone()).unwrap(),
                    ))
                    .await
                    .unwrap());
            }
        });
    }
    while let Some(writer) = writers.join_next().await {
        writer?;
    }
    let mut histories = Vec::new();
    for reader in readers {
        histories.push(tokio::time::timeout(Duration::from_secs(20), reader).await??);
    }
    assert_eq!(histories[0].len(), EVENTS);
    assert!(
        histories.iter().all(|history| *history == histories[0]),
        "every replica reads the same history"
    );
    for writer in 0..WRITERS {
        let removed: Vec<bool> = histories[0]
            .iter()
            .filter(|event| event["route_binding_id"] == format!("racing-{writer}"))
            .map(|event| event["removed"].as_bool().unwrap())
            .collect();
        assert_eq!(removed, [false, true].repeat(CYCLES), "writer {writer}");
    }
    Ok(())
}

/// A backlog drains in bounded transactions, in order and without gaps. One
/// statement's changes stay together however many there are.
#[tokio::test]
async fn postgres_a_backlog_is_numbered_in_bounded_batches() -> TestResult {
    super::lifecycle_recovery::with_store(|store, raw| async move {
        const BATCH: i64 = 10_000;
        let start = store.load_route_change_revision().await?;
        // 12,000 statements of one change, one of 15,000, then 3,000 of one.
        raw.batch_execute(
            "INSERT INTO route_changes_pending (payloads)
                SELECT jsonb_build_array(jsonb_build_object('n', n)) FROM generate_series(1, 12000) n ORDER BY n;
             INSERT INTO route_changes_pending (payloads)
                SELECT jsonb_agg(jsonb_build_object('n', n) ORDER BY n) FROM generate_series(12001, 27000) n;
             INSERT INTO route_changes_pending (payloads)
                SELECT jsonb_build_array(jsonb_build_object('n', n)) FROM generate_series(27001, 30000) n ORDER BY n;",
        )
        .await?;
        let mut cursor = start;
        let mut seen = Vec::new();
        let mut batches = Vec::new();
        loop {
            let batch = store.load_route_changes(cursor, 1024).await?;
            assert!(!batch.reset);
            assert_eq!(batch.cursor - cursor, batch.events.len() as u64);
            cursor = batch.cursor;
            seen.extend(batch.events.iter().map(|event| event["n"].as_i64().unwrap()));
            let numbered = raw
                .query_one("SELECT revision FROM route_change_revision", &[])
                .await?
                .get::<_, i64>(0)
                - start as i64;
            if batches.last() != Some(&numbered) {
                batches.push(numbered);
            }
            // The dispatcher stops here, so nothing may be left behind.
            if batch.events.len() < 1024 {
                break;
            }
        }
        assert!(seen.into_iter().eq(1..=30_000), "order survives batching");
        assert_eq!(batches, [BATCH, 27_000, 30_000]);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn postgres_numbering_outruns_a_reader_that_writers_outpace() -> TestResult {
    super::lifecycle_recovery::with_store(|store, raw| async move {
        const BATCH: i64 = 10_000;
        const WRITTEN_PER_READ: i64 = 5_000;
        let mut cursor = store.load_route_change_revision().await?;
        for read in 1.. {
            raw.execute(
                "INSERT INTO route_changes_pending (payloads)
                 SELECT jsonb_build_array(jsonb_build_object('n', n)) FROM generate_series(1, $1::bigint) n",
                &[&WRITTEN_PER_READ],
            )
            .await?;
            let batch = store.load_route_changes(cursor, 1024).await?;
            let pending: i64 = raw
                .query_one("SELECT count(*) FROM route_changes_pending", &[])
                .await?
                .get(0);
            assert!(pending <= BATCH + WRITTEN_PER_READ, "{pending} rows pending");
            cursor = batch.cursor;
            if batch.reset {
                break;
            }
            assert!(read < 40, "the reader fell behind without a reset");
        }
        // The reader resumes at the head, within one batch of the last write.
        let resumed = store.load_route_changes(cursor, 1024).await?;
        assert!(!resumed.reset);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn postgres_a_backlog_within_retention_drains_without_a_reset() -> TestResult {
    super::lifecycle_recovery::with_store(|store, raw| async move {
        const RETAINED: usize = 100_000;
        let mut cursors = [store.load_route_change_revision().await?; 3];
        raw.execute(
            "INSERT INTO route_changes_pending (payloads)
             SELECT jsonb_build_array(jsonb_build_object('n', n)) FROM generate_series(1, $1::bigint) n",
            &[&(RETAINED as i64)],
        )
        .await?;
        // Each replica's read may number a batch.
        let mut read = [0; 3];
        for _ in 0..RETAINED.div_ceil(1024) {
            for (cursor, read) in cursors.iter_mut().zip(&mut read) {
                let batch = store.load_route_changes(*cursor, 1024).await?;
                assert!(!batch.reset, "reset after {read} changes");
                *cursor = batch.cursor;
                *read += batch.events.len();
            }
        }
        assert_eq!(read, [RETAINED; 3]);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn postgres_a_numbered_page_survives_a_failed_numbering() -> TestResult {
    super::lifecycle_recovery::with_store(|store, raw| async move {
        let start = store.load_route_change_revision().await?;
        raw.batch_execute(
            "INSERT INTO route_changes_pending (payloads)
                SELECT jsonb_build_array(jsonb_build_object('n', n)) FROM generate_series(1, 2048) n ORDER BY n",
        )
        .await?;
        let first = store.load_route_changes(start, 1024).await?;
        // A backlog that runs ahead of the reader, headed by a change the
        // outbox refuses.
        raw.batch_execute(
            "ALTER TABLE route_change_outbox ADD CONSTRAINT refused CHECK (payload->>'n' <> '0');
             INSERT INTO route_changes_pending (payloads)
                SELECT jsonb_build_array(jsonb_build_object('n', n)) FROM generate_series(0, 10000) n ORDER BY n",
        )
        .await?;
        let second = store.load_route_changes(first.cursor, 1024).await?;
        assert_eq!(second.events.len(), 1024);
        assert_eq!(second.events[0]["n"], 1025);
        assert!(store.load_route_changes(second.cursor, 1024).await.is_err());

        raw.batch_execute("ALTER TABLE route_change_outbox DROP CONSTRAINT refused")
            .await?;
        let third = store.load_route_changes(second.cursor, 1024).await?;
        assert_eq!(third.events[0]["n"], 0);
        Ok(())
    })
    .await
}

async fn ordered_notifications(pg: PostgresStore, config: &PostgresStoreConfig) -> TestResult {
    let class = workload_class("runtime-events", 1);
    pg.create_workload_class_version(CreateWorkloadClassVersionRequest::new(class.clone()))
        .await?;
    let store = Arc::new(pg);
    for id in ["order-a", "order-b"] {
        store
            .create_instance(create_instance_request(
                id,
                class.reference.clone(),
                vec![http_identity(&format!("{id}.example.test"), None)],
            ))
            .await?;
    }
    let initial = store.load_route_changes(0, 1024).await?;
    assert!(!initial.reset);
    assert_eq!(
        initial.events.len(),
        4,
        "bundled instance and route writes both persist intent"
    );
    let cursor = initial.cursor;
    let instances = |changes: &control_plane::runtime_work::DurableRouteChanges| {
        changes
            .events
            .iter()
            .map(|event| event["instance_id"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    // A transaction that has written and not committed holds nothing another
    // writer waits on. The later writer commits first and takes the earlier
    // revision; the open transaction's change is numbered after it commits.
    let (mut first, connection) = tokio_postgres::connect(config.connection_url(), NoTls).await?;
    let first_task = tokio::spawn(connection);
    let tx = first.transaction().await?;
    tx.execute("UPDATE instances SET state = 'waking', generation = generation + 1 WHERE instance_id = 'order-a'", &[]).await?;
    let (second, connection) = tokio_postgres::connect(config.connection_url(), NoTls).await?;
    let second_task = tokio::spawn(connection);
    tokio::time::timeout(
        Duration::from_secs(5),
        second.execute("UPDATE instances SET state = 'waking', generation = generation + 1 WHERE instance_id = 'order-b'", &[]),
    )
    .await
    .map_err(|_| "an open lifecycle transaction stalled another writer")??;
    let visible = store.load_route_changes(cursor, 1024).await?;
    assert_eq!(
        instances(&visible),
        ["order-b"],
        "an uncommitted change is invisible"
    );
    tx.commit().await?;
    let committed = store.load_route_changes(visible.cursor, 1024).await?;
    assert_eq!(
        instances(&committed),
        ["order-a"],
        "a reader caught up before a commit receives it"
    );
    assert_eq!(
        committed.cursor,
        cursor + 2,
        "revisions follow commit order"
    );
    let tx = first.transaction().await?;
    tx.execute("UPDATE instances SET state = 'failed', generation = generation + 1 WHERE instance_id = 'order-a'", &[]).await?;
    tx.rollback().await?;
    assert_eq!(
        store.load_route_change_revision().await?,
        committed.cursor,
        "rollback removes both state and intent"
    );

    // Delivery needs no poll: a store's own write wakes its dispatcher, and
    // numbering that write wakes every other replica's. The first wake is the
    // listener reporting that its connection is ready.
    let replica = PostgresStore::connect(config).await?;
    let (changed, remote) = (store.route_change_signal(), replica.route_change_signal());
    for signal in [&changed, &remote] {
        tokio::time::timeout(Duration::from_secs(5), signal.notified()).await?;
        settle(signal).await;
    }
    store
        .create_route_binding(create_route_binding_request(
            "order-push",
            "order-b",
            http_identity("order-push.example.test", None),
        ))
        .await?;
    tokio::time::timeout(Duration::from_secs(5), changed.notified()).await?;
    store.load_route_changes(committed.cursor, 1024).await?;
    tokio::time::timeout(Duration::from_secs(5), remote.notified()).await?;
    settle(&changed).await;
    let tx = first.transaction().await?;
    tx.execute("UPDATE instances SET state = 'failed', generation = generation + 1 WHERE instance_id = 'order-b'", &[]).await?;
    tx.rollback().await?;
    assert!(
        tokio::time::timeout(Duration::from_millis(300), changed.notified())
            .await
            .is_err(),
        "a rolled-back change wakes nobody"
    );

    // Each dispatcher starts from the revision its caller loaded, so neither
    // replays the history already committed above.
    let anchor = store.load_route_change_revision().await?;
    let left = RouteSubscriptionBroker::new();
    let right = RouteSubscriptionBroker::new();
    let mut left_events = left.subscribe();
    let mut right_events = right.subscribe();
    let (shutdown, receiver) = tokio::sync::watch::channel(false);
    let a = tokio::spawn(control_plane::runtime::dispatch_route_changes(
        store.clone(),
        left,
        anchor,
        receiver.clone(),
    ));
    let b = tokio::spawn(control_plane::runtime::dispatch_route_changes(
        store.clone(),
        right,
        anchor,
        receiver,
    ));

    // Neither publishes anything before the change below, or the assertion that
    // they deliver it would also pass on a dispatcher that simply replayed history.
    for events in [&mut left_events, &mut right_events] {
        assert!(
            tokio::time::timeout(Duration::from_millis(750), events.recv())
                .await
                .is_err(),
            "a starting dispatcher publishes no already-committed history"
        );
    }

    // Independence: one dispatcher reading the outbox never consumes or hides
    // an event from another, so a change after both start reaches both.
    first.execute("UPDATE instances SET state = 'running', generation = generation + 1 WHERE instance_id = 'order-a'", &[]).await?;
    for events in [&mut left_events, &mut right_events] {
        let event = tokio::time::timeout(Duration::from_secs(3), events.recv()).await??;
        assert!(format!("{event:?}").contains("order-a"));
    }
    shutdown.send_replace(true);
    a.await??;
    b.await??;

    // Clock skew must never prune an interior hole that MIN(revision) cannot detect.
    let before = store.load_route_change_revision().await?;
    for state in ["failed", "cold", "waking"] {
        first.execute("UPDATE instances SET state = $1, generation = generation + 1 WHERE instance_id = 'order-b'", &[&state]).await?;
    }
    assert_eq!(store.load_route_change_revision().await?, before + 3);
    first
        .execute(
            "UPDATE route_change_outbox SET created_at_unix_millis = 0 WHERE revision <> $1",
            &[&((before + 2) as i64)],
        )
        .await?;
    store.maintain_runtime_records(1024).await?;
    let preserved = store.load_route_changes(before + 1, 1024).await?;
    assert!(!preserved.reset);
    assert_eq!(
        preserved.events.len(),
        2,
        "old timestamp behind a newer revision is retained"
    );
    assert!(
        store.load_route_changes(0, 1024).await?.reset,
        "prefix retention forces lagging processes to reset"
    );

    // Statement ranges preserve payload count without repeated counter-row updates.
    let baseline = store.load_route_change_revision().await?;
    let started = std::time::Instant::now();
    first.execute("INSERT INTO route_bindings(route_binding_id,instance_id,identity_key,identity_kind,host_kind,host,path_prefix) SELECT 'bulk-' || n, 'order-a', 'bulk-key-' || n, 'http', 'exact', 'bulk-' || n || '.example.test', NULL FROM generate_series(1,100003) n", &[]).await?;
    assert_eq!(store.load_route_change_revision().await?, baseline + 100003);
    assert_eq!(
        first
            .query_one("SELECT count(*) FROM route_change_outbox", &[])
            .await?
            .get::<_, i64>(0),
        100000
    );
    assert!(store.load_route_changes(baseline, 1024).await?.reset);
    let tail = store.load_route_changes(baseline + 100000, 1024).await?;
    assert_eq!(tail.events.len(), 3);
    assert!(tail
        .events
        .iter()
        .all(|event| event["kind"] == "route" && event["removed"] == false));
    first.execute("UPDATE route_bindings SET path_prefix = '/new' WHERE route_binding_id IN ('bulk-1', 'bulk-2')", &[]).await?;
    let updated = store.load_route_changes(baseline + 100003, 1024).await?;
    assert_eq!(updated.events.len(), 2);
    assert!(updated
        .events
        .iter()
        .all(|event| event["path_prefix"] == "/new"));
    first
        .execute(
            "DELETE FROM route_bindings WHERE route_binding_id IN ('bulk-1', 'bulk-2')",
            &[],
        )
        .await?;
    let deleted = store.load_route_changes(updated.cursor, 1024).await?;
    assert_eq!(deleted.events.len(), 2);
    assert!(deleted.events.iter().all(|event| event["removed"] == true));
    eprintln!(
        "phase6 ordered outbox bulk100003/retention/targeted updates passed in {:?}",
        started.elapsed()
    );
    first_task.abort();
    second_task.abort();
    Ok(())
}

#[derive(Clone, Default)]
struct SchedulerKubernetes {
    inner: LifecycleKubernetes,
    behavior: Arc<std::sync::Mutex<BTreeMap<String, &'static str>>>,
    waiting: Arc<std::sync::atomic::AtomicUsize>,
    readiness_cancelled: Arc<std::sync::atomic::AtomicUsize>,
    operation_gate: Option<Arc<tokio::sync::Semaphore>>,
    cleanup_gate: Option<Arc<SupersessionCleanupGate>>,
}

struct ReadinessCancellation(Arc<std::sync::atomic::AtomicUsize>);
impl Drop for ReadinessCancellation {
    fn drop(&mut self) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

struct SupersessionCleanupGate {
    entered: tokio::sync::Notify,
    release: tokio::sync::Semaphore,
}
impl control_plane::KubernetesMaterializerClient for SchedulerKubernetes {
    fn apply_object<'a>(
        &'a self,
        object: &'a control_plane::KubernetesObject,
        condition: Option<&'a control_plane::projection::LiveObjectIdentity>,
    ) -> control_plane::KubernetesClientFuture<
        'a,
        control_plane::KubernetesClientResult<control_plane::projection::LiveObjectIdentity>,
    > {
        Box::pin(async move {
            let json = object.to_kubernetes_json();
            let id = json["metadata"]["labels"]["sleepypods.io/instance-id"]
                .as_str()
                .unwrap_or("");
            let behavior = self.behavior.lock().unwrap().get(id).copied();
            if matches!(
                behavior,
                Some("apply-permanent" | "apply-transient" | "apply-hang")
            ) {
                self.waiting
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                self.operation_gate
                    .as_ref()
                    .expect("apply gate")
                    .acquire()
                    .await
                    .expect("open gate")
                    .forget();
                return Err(if behavior == Some("apply-permanent") {
                    control_plane::KubernetesClientError::new("forbidden stale Pending apply")
                } else {
                    control_plane::KubernetesClientError::transient(
                        "unavailable stale Pending apply",
                    )
                });
            }
            match behavior {
                Some("permanent") => {
                    Err(control_plane::KubernetesClientError::new("forbidden apply"))
                }
                Some("transient") => Err(control_plane::KubernetesClientError::transient(
                    "temporarily unavailable",
                )),
                Some("stale") => Err(control_plane::KubernetesClientError::stale(
                    "request reply lost",
                )),
                _ => self.inner.apply_object(object, condition).await,
            }
        })
    }
    fn delete_object<'a>(
        &'a self,
        object: &'a RenderedObjectRef,
        condition: &'a control_plane::projection::LiveObjectIdentity,
    ) -> control_plane::KubernetesClientFuture<'a, control_plane::KubernetesClientResult<()>> {
        self.inner.delete_object(object, condition)
    }
    fn wait_for_readiness<'a>(
        &'a self,
        objects: &'a [RenderedObjectRef],
    ) -> control_plane::KubernetesClientFuture<
        'a,
        control_plane::KubernetesClientResult<BackendEndpoint>,
    > {
        Box::pin(async move {
            let id = objects.iter().find_map(|object| {
                self.inner
                    .objects
                    .lock()
                    .unwrap()
                    .get(&lifecycle_object_key(object))
                    .and_then(|live| live.labels.get("sleepypods.io/instance-id").cloned())
            });
            let behavior = id.and_then(|id| self.behavior.lock().unwrap().get(&id).copied());
            if behavior == Some("hang") {
                let _cancelled = ReadinessCancellation(self.readiness_cancelled.clone());
                self.waiting
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                std::future::pending::<()>().await;
            }
            self.inner.wait_for_readiness(objects).await
        })
    }
    fn inspect_object<'a>(
        &'a self,
        object: &'a RenderedObjectRef,
    ) -> control_plane::KubernetesClientFuture<
        'a,
        control_plane::KubernetesClientResult<
            control_plane::projection::ProjectionObjectInspection,
        >,
    > {
        self.inner.inspect_object(object)
    }
    fn ensure_no_descendants<'a>(
        &'a self,
        objects: &'a [RenderedObjectRef],
        id: &'a str,
    ) -> control_plane::KubernetesClientFuture<'a, control_plane::KubernetesClientResult<()>> {
        Box::pin(async move {
            if let Some(gate) = &self.cleanup_gate {
                gate.entered.notify_one();
                gate.release.acquire().await.expect("cleanup gate").forget();
            }
            self.inner.ensure_no_descendants(objects, id).await
        })
    }
    fn verify_retained_bindings<'a>(
        &'a self,
        objects: &'a [RenderedObjectRef],
    ) -> control_plane::KubernetesClientFuture<'a, control_plane::KubernetesClientResult<()>> {
        self.inner.verify_retained_bindings(objects)
    }
}

#[tokio::test]
async fn postgres_runtime_fair_scheduling_failure_policy_and_restart() -> TestResult {
    let Ok(base) = std::env::var("SLEEPYPODS_POSTGRES_URL") else {
        return Ok(());
    };
    let schema = unique_schema_name();
    let (admin, connection) = tokio_postgres::connect(&base, NoTls).await?;
    let admin_task = tokio::spawn(connection);
    admin
        .batch_execute(&format!("CREATE SCHEMA {schema}"))
        .await?;
    let config = PostgresStoreConfig::new(connection_url_with_search_path(&base, &schema))?;
    let pg = PostgresStore::connect(&config).await?;
    let result = scheduling(pg, &config).await;
    admin
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .await?;
    admin_task.abort();
    result
}

async fn scheduling(pg: PostgresStore, config: &PostgresStoreConfig) -> TestResult {
    use control_plane::{
        api::{pb, StoreBackedProxyApi},
        KubernetesMaterializer, MaterializationReconciler, MaterializationReconcilerConfig,
    };
    use pb::{
        operator_control_plane_server::OperatorControlPlane,
        proxy_control_plane_server::ProxyControlPlane,
    };
    let class = workload_class("runtime-scheduler", 1);
    pg.create_workload_class_version(CreateWorkloadClassVersionRequest::new(class.clone()))
        .await?;
    let store = Arc::new(pg);
    let (raw, connection) = tokio_postgres::connect(config.connection_url(), NoTls).await?;
    let raw_task = tokio::spawn(connection);
    let client = SchedulerKubernetes::default();
    let materializer = KubernetesMaterializer::new(client.clone());
    let target = MaterializationTarget::new("fair-cluster", "apps")?;
    let driver = |target: MaterializationTarget| {
        MaterializationReconciler::new(
            store.clone(),
            materializer.clone(),
            target,
            MaterializationReconcilerConfig {
                interval: Duration::from_millis(20),
                wake_limit: 2,
                cleanup_limit: 2,
                ..Default::default()
            },
            sleepypods_observability::recorder::ObservabilityRecorder::noop(),
        )
    };
    let accept = |id: String, target: MaterializationTarget| {
        let store = store.clone();
        let class = class.reference.clone();
        let materializer = materializer.clone();
        async move {
            let cold = store
                .create_instance(create_instance_request(&id, class, vec![]))
                .await?
                .instance;
            StoreBackedProxyApi::new(store.clone(), materializer, target.clone())
                .wake_instance(tonic::Request::new(pb::ProxyWakeInstanceRequest {
                    instance_id: id,
                    expected_generation: cold.generation.get(),
                }))
                .await?;
            Ok::<_, Box<dyn Error + Send + Sync>>(
                store
                    .load_active_materialization(LoadActiveMaterializationRequest::new(
                        cold.id, target,
                    ))
                    .await?
                    .unwrap(),
            )
        }
    };
    let instance_state = |id: InstanceId| {
        let store = store.clone();
        async move {
            store
                .get_instance(GetInstanceRequest::new(id))
                .await
                .ok()
                .flatten()
                .map(|instance| instance.state)
        }
    };
    let healthy = accept("healthy-delete".into(), target.clone()).await?;
    transport_support::reconcile_until(driver(target.clone()), || {
        let state = instance_state(healthy.instance_id.clone());
        async move { state.await == Some(InstanceState::Running) }
    })
    .await;
    let ready = store
        .get_instance(GetInstanceRequest::new(healthy.instance_id.clone()))
        .await?
        .unwrap();
    assert_eq!(ready.state, InstanceState::Running);
    for index in 0..8 {
        let id = format!("hanging-{index}");
        client.behavior.lock().unwrap().insert(id.clone(), "hang");
        accept(id, target.clone()).await?;
    }
    let (shutdown, receiver) = tokio::sync::watch::channel(false);
    let running = tokio::spawn(driver(target.clone()).run_until_shutdown(receiver));
    tokio::time::timeout(Duration::from_secs(3), async {
        while client.waiting.load(std::sync::atomic::Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    store
        .request_instance_deletion(control_plane::instance::RequestInstanceDeletion {
            instance_id: ready.id.clone(),
            expected_generation: ready.generation,
        })
        .await?;
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if store
                .get_instance(GetInstanceRequest::new(ready.id.clone()))
                .await
                .unwrap()
                .is_none()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    shutdown.send_replace(true);
    running.await??;
    assert_eq!(
        raw.query_one(
            "SELECT count(*) FROM materializations WHERE reconcile_owner IS NOT NULL",
            &[]
        )
        .await?
        .get::<_, i64>(0),
        0,
        "shutdown releases every attempt it stops"
    );

    // A permanent apply failure ends the wake. A failure that passes, and one
    // whose outcome is unknown, are both retried after a backoff.
    for (behavior, kind) in [
        ("permanent", "permanent"),
        ("transient", "transient"),
        ("stale", "transient"),
    ] {
        let id = format!("failure-{behavior}");
        client.behavior.lock().unwrap().insert(id.clone(), behavior);
        let isolated = MaterializationTarget::new(format!("failure-{behavior}"), "apps")?;
        let pending = accept(id.clone(), isolated.clone()).await?;
        // The failed wake's cleanup runs at once, with no operator and no
        // rescheduling by the test.
        transport_support::reconcile_until(driver(isolated.clone()), || async {
            let Ok(Some(inspection)) = store
                .load_materialization(LoadMaterializationRequest::new(pending.id.clone()))
                .await
            else {
                return false;
            };
            inspection.status.failure_kind.as_deref() == Some(kind)
                && (behavior != "permanent"
                    || inspection.record.state == MaterializationState::Deleted)
        })
        .await;
        let status = store
            .load_materialization(LoadMaterializationRequest::new(pending.id.clone()))
            .await?
            .unwrap()
            .status;
        let diagnostics = control_plane::api::StoreBackedOperatorApi::new(
            store.clone(),
            materializer.clone(),
            isolated.clone(),
        )
        .reconcile_materialization(tonic::Request::new(pb::ReconcileMaterializationRequest {
            instance_id: pending.instance_id.as_str().into(),
            status_only: true,
        }))
        .await?
        .into_inner();
        assert!(diagnostics.found && !diagnostics.attempted);
        assert_eq!(diagnostics.failure_kind, kind);
        assert_eq!(diagnostics.failure_message, status.failure_message);
        assert_eq!(
            diagnostics.operation_deadline_unix_millis,
            status.operation_deadline_unix_millis
        );
        assert_eq!(
            diagnostics.next_attempt_at_unix_millis,
            status.next_attempt_at_unix_millis
        );
        assert_eq!(diagnostics.failure_count, status.failure_count);

        if behavior == "permanent" {
            assert!(
                status.wake_failure_message.contains("forbidden"),
                "wake reason survives cleanup"
            );
            assert_eq!(
                status.failure_count, 0,
                "the failed wake's cleanup starts with a fresh backoff"
            );
            let failed = store
                .get_instance(GetInstanceRequest::new(pending.instance_id.clone()))
                .await?
                .unwrap();
            assert_eq!(failed.state, InstanceState::Failed);
            client.behavior.lock().unwrap().remove(&id);
            StoreBackedProxyApi::new(store.clone(), materializer.clone(), isolated)
                .wake_instance(tonic::Request::new(pb::ProxyWakeInstanceRequest {
                    instance_id: id,
                    expected_generation: failed.generation.get(),
                }))
                .await?;
            continue;
        }
        assert_eq!(status.failure_count, 1);
        assert!(
            status.next_attempt_at_unix_millis
                > SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64
        );
        if behavior == "transient" {
            raw.execute("UPDATE materializations SET next_attempt_at_unix_millis = 0 WHERE materialization_id = $1", &[&pending.id.as_str()]).await?;
            let claimed = claim_next(
                store.as_ref(),
                MaterializationState::Pending,
                &isolated,
                "expired-failure",
                Duration::from_secs(30),
            )
            .await?
            .unwrap();
            let revision = store.load_route_change_revision().await?;
            raw.execute("UPDATE materializations SET reconcile_lease_expires_at_unix_millis = 0 WHERE materialization_id = $1", &[&pending.id.as_str()]).await?;
            assert!(
                !store
                    .record_materialization_failure(
                        control_plane::runtime_work::RecordMaterializationFailure {
                            expected_state: control_plane::MaterializationState::Pending,
                            materialization_id: pending.id.clone(),
                            owner: "expired-failure".into(),
                            attempt: claimed.reconciliation_lease.unwrap().attempt,
                            generation: pending.instance_generation,
                            permanent: true,
                            message: "late publication".into()
                        }
                    )
                    .await?
            );
            assert_eq!(
                store.load_route_change_revision().await?,
                revision,
                "lease-only updates and rejected publication emit no semantic event"
            );
        } else {
            // An unknown outcome leaves ordinary retryable work: the next
            // attempt inspects the object and decides again.
            client.behavior.lock().unwrap().remove(&id);
            raw.execute("UPDATE materializations SET next_attempt_at_unix_millis = 0 WHERE materialization_id = $1", &[&pending.id.as_str()]).await?;
            transport_support::reconcile_until(driver(isolated.clone()), || {
                let state = instance_state(pending.instance_id.clone());
                async move { state.await == Some(InstanceState::Running) }
            })
            .await;
        }
    }
    let deadline_target = MaterializationTarget::new("deadline-target", "apps")?;
    client
        .behavior
        .lock()
        .unwrap()
        .insert("failure-deadline".into(), "hang");
    let deadline = accept("failure-deadline".into(), deadline_target.clone()).await?;
    // Readiness must actually start before this test can claim that deadline
    // cancellation is read-only. A fixed one-second horizon permits setup; the
    // held row delays only failure publication until that same DB deadline.
    let (mut publication_blocker, blocker_connection) =
        tokio_postgres::connect(config.connection_url(), NoTls).await?;
    let mut deadline_connections = tokio::task::JoinSet::new();
    deadline_connections.spawn(blocker_connection);
    let original_deadline:i64=raw.query_one("UPDATE materializations SET operation_deadline_unix_millis = (extract(epoch from clock_timestamp()) * 1000)::bigint + 1000 WHERE materialization_id = $1 RETURNING operation_deadline_unix_millis", &[&deadline.id.as_str()]).await?.get(0);
    let waiting_before = client.waiting.load(std::sync::atomic::Ordering::SeqCst);
    let cancelled_before = client
        .readiness_cancelled
        .load(std::sync::atomic::Ordering::SeqCst);
    let (deadline_shutdown, deadline_stopped) = tokio::sync::watch::channel(false);
    let mut deadline_jobs = tokio::task::JoinSet::new();
    deadline_jobs.spawn(driver(deadline_target.clone()).run_until_shutdown(deadline_stopped));
    tokio::time::timeout(Duration::from_secs(2), async {
        while client.waiting.load(std::sync::atomic::Ordering::SeqCst) == waiting_before {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    let publication_lock = publication_blocker.transaction().await?;
    let locked_at:i64=publication_lock.query_one("SELECT (extract(epoch from clock_timestamp())*1000)::bigint FROM materializations WHERE materialization_id=$1 FOR UPDATE",&[&deadline.id.as_str()]).await?.get(0);
    assert!(
        locked_at < original_deadline,
        "readiness and publication barrier must precede the fixed deadline"
    );
    let expired_at = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let now: i64 = raw
                .query_one(
                    "SELECT (extract(epoch from clock_timestamp())*1000)::bigint",
                    &[],
                )
                .await
                .unwrap()
                .get(0);
            if now >= original_deadline {
                break now;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await?;
    publication_lock.rollback().await?;
    tokio::time::timeout(Duration::from_secs(3), async {
        while instance_state(deadline.instance_id.clone()).await != Some(InstanceState::Failed) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await?;
    deadline_shutdown.send_replace(true);
    tokio::time::timeout(Duration::from_secs(20), deadline_jobs.join_next())
        .await?
        .expect("deadline driver")??;
    assert_eq!(
        client
            .readiness_cancelled
            .load(std::sync::atomic::Ordering::SeqCst),
        cancelled_before + 1,
        "the admitted readiness read is cancelled before terminal publication completes"
    );
    deadline_connections.abort_all();
    while deadline_connections.join_next().await.is_some() {}
    eprintln!("causal readiness deadline: locked_at={locked_at} original_deadline={original_deadline} publication_released_at={expired_at}");
    let diagnostics = control_plane::api::StoreBackedOperatorApi::new(
        store.clone(),
        materializer.clone(),
        deadline_target,
    )
    .reconcile_materialization(tonic::Request::new(pb::ReconcileMaterializationRequest {
        instance_id: deadline.instance_id.as_str().into(),
        status_only: true,
    }))
    .await?
    .into_inner();
    assert_eq!(diagnostics.failure_kind, "deadline");
    assert!(!diagnostics.attempted);
    assert!(!diagnostics.wake_failure_message.is_empty());
    assert_eq!(
        store
            .get_instance(GetInstanceRequest::new(deadline.instance_id))
            .await?
            .unwrap()
            .state,
        InstanceState::Failed
    );
    raw_task.abort();
    eprintln!("phase6 continuous driver advances deletion through >batch hanging wakes; classified failures and retry-after-cleanup passed");
    Ok(())
}

// A Delete accepted during Pending must supersede that exact attempt's reads and
// failure publication. Exercise the production wrapper, APIs and continuous driver;
// no second lifecycle RPC or direct mutation is used to finish deletion.
#[tokio::test]
async fn postgres_runtime_delete_supersedes_pending_attempt() -> TestResult {
    let Ok(base) = std::env::var("SLEEPYPODS_POSTGRES_URL") else {
        return Ok(());
    };
    let schema = unique_schema_name();
    let (admin, connection) = tokio_postgres::connect(&base, NoTls).await?;
    let mut connections = tokio::task::JoinSet::new();
    connections.spawn(connection);
    admin
        .batch_execute(&format!("CREATE SCHEMA {schema}"))
        .await?;
    let url = connection_url_with_search_path(&base, &schema);
    let separator = if url.contains('?') { '&' } else { '?' };
    let config =
        PostgresStoreConfig::new(format!("{url}{separator}application_name=6l-supersession"))?;
    let result = async {
        let pg = PostgresStore::connect(&config).await?;
        let store = Arc::new(pg);
        let (raw, connection) = tokio_postgres::connect(config.connection_url(), NoTls).await?;
        connections.spawn(connection);
        let mut failures = Vec::new();
        for behavior in ["hang", "apply-permanent", "apply-transient", "apply-hang"] {
            if let Err(error) = delete_supersedes_pending_case(store.clone(), &raw, behavior).await
            {
                failures.push(format!("{behavior}: {error}"));
            }
        }
        if let Err(error) = deletion_and_failure_use_one_lock_order(store.clone(), &config).await {
            failures.push(format!("lock-order: {error}"));
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(failures.join("\n").into())
        }
    }
    .await;
    admin
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .await?;
    connections.shutdown().await;
    result
}

/// The reconciliation lease the two hanging supersession cases run on. A hung
/// attempt learns that a Delete superseded it at its next heartbeat, a third of
/// this window, and its successor renews the lease across a database round trip,
/// so the window holds both with room for a loaded database.
const SUPERSESSION_LEASE_TTL: Duration = Duration::from_secs(2);

async fn delete_supersedes_pending_case(
    store: Arc<PostgresStore>,
    raw: &tokio_postgres::Client,
    behavior: &'static str,
) -> TestResult {
    use control_plane::{
        api::{pb, StoreBackedOperatorApi, StoreBackedProxyApi},
        KubernetesMaterializer, MaterializationReconciler, MaterializationReconcilerConfig,
    };
    use pb::{
        operator_control_plane_server::OperatorControlPlane,
        proxy_control_plane_server::ProxyControlPlane,
    };
    let id = format!("supersede-{behavior}");
    let class = workload_class(&id, 1);
    store
        .create_workload_class_version(CreateWorkloadClassVersionRequest::new(class.clone()))
        .await?;
    let cold = store
        .create_instance(create_instance_request(&id, class.reference, vec![]))
        .await?
        .instance;
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let definite_apply = matches!(behavior, "apply-permanent" | "apply-transient");
    let cleanup_gate = definite_apply.then(|| {
        Arc::new(SupersessionCleanupGate {
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Semaphore::new(0),
        })
    });
    let client = SchedulerKubernetes {
        operation_gate: Some(gate.clone()),
        cleanup_gate: cleanup_gate.clone(),
        ..Default::default()
    };
    client.behavior.lock().unwrap().insert(id.clone(), behavior);
    let target = MaterializationTarget::new(&id, "apps")?;
    let materializer = KubernetesMaterializer::new(client.clone());
    StoreBackedProxyApi::new(store.clone(), materializer.clone(), target.clone())
        .wake_instance(tonic::Request::new(pb::ProxyWakeInstanceRequest {
            instance_id: id.clone(),
            expected_generation: cold.generation.get(),
        }))
        .await?;
    let pending = store
        .load_active_materialization(LoadActiveMaterializationRequest::new(
            cold.id.clone(),
            target.clone(),
        ))
        .await?
        .unwrap();
    let driver = MaterializationReconciler::new(
        store.clone(),
        materializer.clone(),
        target.clone(),
        MaterializationReconcilerConfig {
            owner: format!("owner-{behavior}"),
            interval: Duration::from_millis(10),
            // The hanging cases run on a short lease, so a superseded attempt
            // learns of the Delete at its next heartbeat. Definite apply errors
            // finish before the first heartbeat of the long lease, which leaves
            // failure publication to be fenced on its own.
            lease_ttl: if matches!(behavior, "hang" | "apply-hang") {
                SUPERSESSION_LEASE_TTL
            } else {
                Duration::from_secs(30)
            },
            wake_limit: 2,
            cleanup_limit: 2,
        },
        sleepypods_observability::recorder::ObservabilityRecorder::noop(),
    );
    let (shutdown, receiver) = tokio::sync::watch::channel(false);
    let mut jobs = tokio::task::JoinSet::new();
    let driver_started = tokio::time::Instant::now();
    jobs.spawn(driver.run_until_shutdown(receiver));
    let result: TestResult = async {
        // Reaching the callback means the driver claimed the work and drove it
        // to the gate, which is several database round trips.
        tokio::time::timeout(Duration::from_secs(30), async {
            while client.waiting.load(std::sync::atomic::Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .map_err(|error| format!("waiting for {behavior} callback: {error}"))?;
        let before = supersession_snapshot(raw, pending.id.as_str()).await?;
        let waking = store
            .get_instance(GetInstanceRequest::new(cold.id.clone()))
            .await?
            .unwrap();
        if waking.state != InstanceState::Waking {
            return Err(format!("expected Waking, got {waking:?}").into());
        }
        // These are observation budgets, not lifecycle policy. Waiting out a
        // lease, cleaning up objects and sweeping a finalized instance all run
        // at the database's pace, and each case asserts the timing it actually
        // constrains where that timing happens.
        let completion_budget = Duration::from_secs(30);
        let delete_started = tokio::time::Instant::now();
        let completion_deadline = delete_started + completion_budget;
        let accept = async {
            let accepted = StoreBackedOperatorApi::new(store.clone(), materializer, target)
                .delete_instance(tonic::Request::new(pb::DeleteInstanceRequest {
                    instance_id: id.clone(),
                    expected_generation: Some(waking.generation.get()),
                }))
                .await?
                .into_inner();
            if !accepted.accepted {
                return Err("Delete was not accepted".into());
            }
            supersession_snapshot(raw, pending.id.as_str()).await
        };
        let after_accept = if definite_apply {
            tokio::time::timeout_at(completion_deadline, accept).await??
        } else {
            accept.await?
        };
        let finished = tokio::time::timeout_at(
            if definite_apply {
                completion_deadline
            } else {
                tokio::time::Instant::now() + completion_budget
            },
            async {
                // The hung apply stays hung: its attempt loses the lease at the
                // next heartbeat, and cleanup proceeds once that lease expires.
                // Whatever the hung request does later is conditional or
                // creates nothing that runs.
                if behavior != "apply-hang" {
                    gate.add_permits(1);
                }
                if let Some(cleanup_gate) = &cleanup_gate {
                    cleanup_gate.entered.notified().await;
                    let handoff = supersession_snapshot(raw, pending.id.as_str()).await?;
                    let old: serde_json::Value = serde_json::from_str(&before)?;
                    let accepted: serde_json::Value = serde_json::from_str(&after_accept)?;
                    let current: serde_json::Value = serde_json::from_str(&handoff)?;
                    // The real Deleting attempt is held before finalization, so
                    // absence cannot erase a stale failure or lease handoff bug.
                    if old["attempt"] != 1
                        || current["attempt"] != 2
                        || current["state"] != "deleting"
                        || current["instance_state"] != "deleting"
                        || current["instance_generation"] != 2
                        || current["materialization_generation"] != 1
                        || current["owner"] != old["owner"]
                        || current["failure_count"] != 0
                        || !current["failure_kind"].is_null()
                        || current["failure_requires_cleanup"] != false
                        || current["operation_deadline"] != accepted["operation_deadline"]
                    {
                        return Err(format!("invalid supersession handoff: {handoff}").into());
                    }
                    let old_lease_expiry = old["lease_expires"]
                        .as_i64()
                        .ok_or("old attempt has no lease expiry")?;
                    let handoff_at = current["now"]
                        .as_i64()
                        .ok_or("handoff has no database timestamp")?;
                    // A later lease snapshot may already reflect renewal. The
                    // driver's start is a conservative lower bound for its first
                    // heartbeat, independent of any intervening database delay.
                    if tokio::time::Instant::now() >= driver_started + Duration::from_secs(10)
                        || handoff_at >= old_lease_expiry - 20_000
                    {
                        return Err("definite error did not settle before its first heartbeat".into());
                    }
                    eprintln!("6L definite handoff {behavior}: old={before}; current={handoff}; elapsed={:?}", delete_started.elapsed());
                    if behavior == "apply-transient" {
                        // Controlled valid descendant-inspection latency proves
                        // a one-second absence deadline conflates safe handoff
                        // with I/O completion. This does not emulate WAL timing.
                        tokio::time::sleep_until(delete_started + Duration::from_millis(1_100)).await;
                        let held = store
                            .get_instance(GetInstanceRequest::new(cold.id.clone()))
                            .await?
                            .ok_or("instance finalized while cleanup inspection was held")?;
                        if held.state != InstanceState::Deleting || held.generation != Generation::new(2) {
                            return Err("deletion identity changed while cleanup inspection was held".into());
                        }
                    }
                    cleanup_gate.release.add_permits(1);
                }
                loop {
                    if store
                        .get_instance(GetInstanceRequest::new(cold.id.clone()))
                        .await?
                        .is_none()
                    {
                        return Ok::<_, Box<dyn Error + Send + Sync>>(());
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            },
        )
        .await;
        let after = supersession_snapshot(raw, pending.id.as_str()).await?;
        eprintln!(
            "6L supersession {behavior}: before={before}; accepted={after_accept}; after={after}"
        );
        match finished {
            Ok(result) => result?,
            Err(_) => {
                return Err(format!("accepted Delete did not finish within {completion_budget:?}; {after}").into())
            }
        }
        if !client.inner.objects.lock().unwrap().is_empty() {
            return Err("Delete completed while managed objects remain".into());
        }
        Ok(())
    }
    .await;
    // Every failure, including the expected red result, owns cooperative shutdown
    // and joins the driver before schema removal. JoinSet also owns caller abort.
    if let Err(error) = &result {
        eprintln!(
            "6L early {behavior} error={error}; state={}",
            supersession_snapshot(raw, pending.id.as_str())
                .await
                .unwrap_or_else(|error| format!("diagnostic failed: {error}"))
        );
    }
    if result.is_err() {
        let activity = raw.query_one("SELECT COALESCE(json_agg(x), '[]'::json)::text FROM (SELECT pid,state,wait_event_type,wait_event,pg_blocking_pids(pid) AS blockers,left(query,600) AS query FROM pg_stat_activity WHERE application_name='6l-supersession' AND pid<>pg_backend_pid() LIMIT 16) x", &[]).await.map(|row| row.get::<_,String>(0));
        let locks = raw.query_one("SELECT COALESCE(json_agg(x), '[]'::json)::text FROM (SELECT l.pid,l.locktype,l.mode,l.granted,l.relation::regclass::text AS relation,l.transactionid FROM pg_locks l JOIN pg_stat_activity a USING(pid) WHERE a.application_name='6l-supersession' AND a.pid<>pg_backend_pid() LIMIT 64) x", &[]).await.map(|row| row.get::<_,String>(0));
        eprintln!("6L diagnostic {behavior}: applies={} readiness={} activity={activity:?} locks={locks:?}", client.inner.applies.load(std::sync::atomic::Ordering::SeqCst), client.waiting.load(std::sync::atomic::Ordering::SeqCst));
    }
    // Let a still-hung apply return so its job stops with the driver.
    gate.add_permits(1);
    shutdown.send_replace(true);
    let drained = tokio::time::timeout(Duration::from_secs(20), async {
        while let Some(joined) = jobs.join_next().await {
            joined??;
        }
        Ok::<_, Box<dyn Error + Send + Sync>>(())
    })
    .await;
    match drained {
        Ok(result) => result?,
        Err(error) => {
            jobs.shutdown().await;
            return Err(format!("draining {behavior} driver: {error}").into());
        }
    }
    result
}

async fn supersession_snapshot(raw: &tokio_postgres::Client, id: &str) -> TestResult<String> {
    Ok(raw.query_opt("SELECT json_build_object('state', m.state, 'instance_state', i.state, 'instance_generation', i.generation, 'materialization_generation', m.instance_generation, 'now', (extract(epoch from clock_timestamp()) * 1000)::bigint, 'operation_deadline', m.operation_deadline_unix_millis, 'owner', m.reconcile_owner, 'attempt', m.reconcile_attempt, 'lease_expires', m.reconcile_lease_expires_at_unix_millis, 'failure_kind', m.failure_kind, 'failure_count', m.failure_count, 'failure_requires_cleanup', m.failure_requires_cleanup)::text FROM materializations m JOIN instances i USING(instance_id) WHERE materialization_id=$1", &[&id]).await?.map(|row| row.get::<_, String>(0)).unwrap_or_else(|| "absent".into()))
}

async fn deletion_and_failure_use_one_lock_order(
    store: Arc<PostgresStore>,
    config: &PostgresStoreConfig,
) -> TestResult {
    use control_plane::{
        api::{pb, StoreBackedOperatorApi, StoreBackedProxyApi},
        KubernetesMaterializer,
    };
    use pb::{
        operator_control_plane_server::OperatorControlPlane,
        proxy_control_plane_server::ProxyControlPlane,
    };
    let id = "supersede-lock-order";
    let class = workload_class(id, 1);
    store
        .create_workload_class_version(CreateWorkloadClassVersionRequest::new(class.clone()))
        .await?;
    let cold = store
        .create_instance(create_instance_request(id, class.reference, vec![]))
        .await?
        .instance;
    let target = MaterializationTarget::new(id, "apps")?;
    let materializer = KubernetesMaterializer::new(SchedulerKubernetes::default());
    StoreBackedProxyApi::new(store.clone(), materializer.clone(), target.clone())
        .wake_instance(tonic::Request::new(pb::ProxyWakeInstanceRequest {
            instance_id: id.into(),
            expected_generation: cold.generation.get(),
        }))
        .await?;
    let pending = store
        .load_active_materialization(LoadActiveMaterializationRequest::new(
            cold.id.clone(),
            target.clone(),
        ))
        .await?
        .unwrap();
    let claimed = claim_next(
        store.as_ref(),
        MaterializationState::Pending,
        &target,
        "lock-order-owner",
        Duration::from_secs(30),
    )
    .await?
    .unwrap();
    let separator = if config.connection_url().contains('?') {
        '&'
    } else {
        '?'
    };
    let delete_store = Arc::new(
        PostgresStore::connect(&PostgresStoreConfig::new(format!(
            "{}{separator}application_name=6l-delete-order",
            config.connection_url()
        ))?)
        .await?,
    );
    let failure_store = Arc::new(
        PostgresStore::connect(&PostgresStoreConfig::new(format!(
            "{}{separator}application_name=6l-failure-order",
            config.connection_url()
        ))?)
        .await?,
    );
    let (mut blocker, connection) = tokio_postgres::connect(config.connection_url(), NoTls).await?;
    let mut connections = tokio::task::JoinSet::new();
    connections.spawn(connection);
    let (observer, connection) = tokio_postgres::connect(config.connection_url(), NoTls).await?;
    connections.spawn(connection);
    let transaction = blocker.transaction().await?;
    transaction
        .query_one(
            "SELECT instance_id FROM instances WHERE instance_id=$1 FOR UPDATE",
            &[&id],
        )
        .await?;
    let mut jobs = tokio::task::JoinSet::new();
    jobs.spawn(async move {
        let accepted = StoreBackedOperatorApi::new(delete_store, materializer, target)
            .delete_instance(tonic::Request::new(pb::DeleteInstanceRequest {
                instance_id: id.into(),
                expected_generation: Some(1),
            }))
            .await?
            .into_inner()
            .accepted;
        Ok::<_, Box<dyn Error + Send + Sync>>(("delete", accepted))
    });
    wait_for_named_database_lock(&observer, "6l-delete-order").await?;
    jobs.spawn(async move {
        let published = failure_store
            .record_materialization_failure(
                control_plane::runtime_work::RecordMaterializationFailure {
                    expected_state: MaterializationState::Pending,
                    materialization_id: claimed.id,
                    owner: "lock-order-owner".into(),
                    attempt: claimed.reconciliation_lease.unwrap().attempt,
                    generation: claimed.instance_generation,
                    permanent: true,
                    message: "old Pending permanent failure".into(),
                },
            )
            .await?;
        Ok::<_, Box<dyn Error + Send + Sync>>(("failure", published))
    });
    wait_for_named_database_lock(&observer, "6l-failure-order").await?;
    // Both operations queue on the same instance first. A stale failure must not
    // hold the materialization while waiting for our instance lock (deadlock).
    transaction.query_one("SELECT materialization_id FROM materializations WHERE materialization_id=$1 FOR UPDATE NOWAIT", &[&pending.id.as_str()]).await?;
    transaction.commit().await?;
    tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(joined) = jobs.join_next().await {
            let (operation, changed) = joined??;
            if changed != (operation == "delete") {
                return Err(format!("unexpected {operation} result: {changed}").into());
            }
        }
        Ok::<_, Box<dyn Error + Send + Sync>>(())
    })
    .await??;
    let status = store
        .load_materialization(LoadMaterializationRequest::new(pending.id.clone()))
        .await?
        .unwrap()
        .status;
    if status.failure_count != 0 || status.failure_kind.is_some() {
        return Err("queued stale failure poisoned accepted deletion".into());
    }
    if store
        .renew_materialization_reconciliation_lease(
            RenewMaterializationReconciliationLeaseRequest::new(
                pending.id.clone(),
                "lock-order-owner",
                1,
                pending.instance_generation,
                Duration::from_secs(30),
                MaterializationState::Pending,
            ),
        )
        .await?
    {
        return Err("queued stale Pending renewal succeeded".into());
    }
    if !store
        .release_materialization_reconciliation_lease(
            ReleaseMaterializationReconciliationLeaseRequest::new(
                pending.id.clone(),
                "lock-order-owner",
                1,
                pending.instance_generation,
            ),
        )
        .await?
    {
        return Err("exact no-effect superseded lease did not release".into());
    }
    eprintln!("6L deletion/failure instance-first lock ordering: delete accepted, stale failure/renew rejected, exact release succeeded");
    connections.shutdown().await;
    Ok(())
}

async fn wait_for_named_database_lock(client: &tokio_postgres::Client, name: &str) -> TestResult {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if client.query_one("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name=$1 AND wait_event_type='Lock')", &[&name]).await?.get::<_, bool>(0) { return Ok::<_, tokio_postgres::Error>(()); }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }).await??;
    Ok(())
}

#[tokio::test]
async fn postgres_failure_deadline_classification_uses_post_lock_database_time() -> TestResult {
    let Ok(base) = std::env::var("SLEEPYPODS_POSTGRES_URL") else {
        return Ok(());
    };
    let schema = unique_schema_name();
    let (admin, connection) = tokio_postgres::connect(&base, NoTls).await?;
    let mut connections = tokio::task::JoinSet::new();
    connections.spawn(connection);
    admin
        .batch_execute(&format!("CREATE SCHEMA {schema}"))
        .await?;
    let config = PostgresStoreConfig::new(connection_url_with_search_path(&base, &schema))?;
    let store = PostgresStore::connect(&config).await?;
    let mut owned = tokio::task::JoinSet::new();
    owned.spawn(async move { failure_deadline_lock_boundary(store, config).await });
    let result = tokio::time::timeout(Duration::from_secs(10), owned.join_next()).await;
    owned.abort_all();
    while owned.join_next().await.is_some() {}
    let cleanup = admin
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .await;
    drop(admin);
    connections.abort_all();
    while connections.join_next().await.is_some() {}
    cleanup?;
    result?.expect("owned deadline regression")?
}

async fn failure_deadline_lock_boundary(
    store: PostgresStore,
    config: PostgresStoreConfig,
) -> TestResult {
    use control_plane::{
        api::{pb, StoreBackedProxyApi},
        KubernetesMaterializer,
    };
    use pb::proxy_control_plane_server::ProxyControlPlane;
    let class = workload_class("lock-deadline", 1);
    store
        .create_workload_class_version(CreateWorkloadClassVersionRequest::new(class.clone()))
        .await?;
    let cold = store
        .create_instance(create_instance_request(
            "lock-deadline",
            class.reference,
            vec![],
        ))
        .await?
        .instance;
    let target = MaterializationTarget::new("lock-deadline", "apps")?;
    let store = Arc::new(store);
    StoreBackedProxyApi::new(
        store.clone(),
        KubernetesMaterializer::new(SchedulerKubernetes::default()),
        target.clone(),
    )
    .wake_instance(tonic::Request::new(pb::ProxyWakeInstanceRequest {
        instance_id: cold.id.as_str().into(),
        expected_generation: cold.generation.get(),
    }))
    .await?;
    let pending = store
        .load_active_materialization(LoadActiveMaterializationRequest::new(
            cold.id,
            target.clone(),
        ))
        .await?
        .unwrap();
    let claimed = claim_next(
        store.as_ref(),
        MaterializationState::Pending,
        &target,
        "deadline-lock-owner",
        Duration::from_secs(30),
    )
    .await?
    .unwrap();
    let (raw, raw_conn) = tokio_postgres::connect(config.connection_url(), NoTls).await?;
    let (mut blocker, blocker_conn) =
        tokio_postgres::connect(config.connection_url(), NoTls).await?;
    let mut connections = tokio::task::JoinSet::new();
    connections.spawn(raw_conn);
    connections.spawn(blocker_conn);
    // Allow setup on a busy runner. We still observe the blocked writer
    // before expiry and hold the lock until the database clock passes it.
    let setup_millis = 2_000_i64;
    let original_deadline: i64 = raw
        .query_one(
            "UPDATE materializations SET operation_deadline_unix_millis =
             (extract(epoch from clock_timestamp()) * 1000)::bigint + $2
         WHERE materialization_id = $1 RETURNING operation_deadline_unix_millis",
            &[&pending.id.as_str(), &setup_millis],
        )
        .await?
        .get(0);
    let initial_status = store
        .load_materialization(LoadMaterializationRequest::new(pending.id.clone()))
        .await?
        .unwrap()
        .status;
    assert_eq!(
        initial_status.operation_deadline_unix_millis,
        original_deadline
    );
    assert!(initial_status
        .operation_remaining
        .is_some_and(|remaining| remaining > Duration::ZERO
            && remaining <= Duration::from_millis(setup_millis as u64)));
    let blocker_pid: i32 = blocker
        .query_one("SELECT pg_backend_pid()", &[])
        .await?
        .get(0);
    let transaction = blocker.transaction().await?;
    transaction.query_one("SELECT materialization_id FROM materializations WHERE materialization_id=$1 FOR UPDATE",&[&pending.id.as_str()]).await?;
    let writer = store.clone();
    let id = pending.id.clone();
    let attempt = claimed.reconciliation_lease.unwrap().attempt;
    let mut writers = tokio::task::JoinSet::new();
    writers.spawn(async move {
        writer
            .record_materialization_failure(
                control_plane::runtime_work::RecordMaterializationFailure {
                    expected_state: MaterializationState::Pending,
                    materialization_id: id,
                    owner: "deadline-lock-owner".into(),
                    attempt,
                    generation: pending.instance_generation,
                    permanent: false,
                    message: "controlled transient failure waits across deadline".into(),
                },
            )
            .await
    });
    let queued_at=tokio::time::timeout(Duration::from_secs(2),async {
        loop {
            let row=raw.query_one("SELECT (extract(epoch from clock_timestamp())*1000)::bigint, EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))",&[&blocker_pid]).await.unwrap();
            if row.get::<_,bool>(1) {break row.get::<_,i64>(0);}
            tokio::task::yield_now().await;
        }
    }).await?;
    assert!(
        queued_at < original_deadline,
        "failure SELECT must begin before original deadline"
    );
    let released_at = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let now: i64 = raw
                .query_one(
                    "SELECT (extract(epoch from clock_timestamp())*1000)::bigint",
                    &[],
                )
                .await
                .unwrap()
                .get(0);
            if now > original_deadline {
                break now;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await?;
    let expired_status = store
        .load_materialization(LoadMaterializationRequest::new(pending.id.clone()))
        .await?
        .unwrap()
        .status;
    assert_eq!(
        expired_status.operation_deadline_unix_millis,
        original_deadline
    );
    assert_eq!(
        expired_status.operation_remaining,
        Some(Duration::ZERO),
        "expired is explicit zero, never the missing-budget fallback"
    );
    transaction.rollback().await?;
    assert!(writers.join_next().await.unwrap()??);
    let status = store
        .load_materialization(LoadMaterializationRequest::new(pending.id.clone()))
        .await?
        .unwrap()
        .status;
    eprintln!("deadline lock boundary: queued_at={queued_at} original_deadline={original_deadline} released_at={released_at} persisted_kind={:?} persisted_message={:?}",status.failure_kind,status.failure_message);
    assert_eq!(status.failure_kind.as_deref(), Some("deadline"));
    connections.abort_all();
    while connections.join_next().await.is_some() {}
    Ok(())
}

#[tokio::test]
async fn http01_liveness_is_decided_by_the_database_clock() -> TestResult {
    let Ok(base) = std::env::var("SLEEPYPODS_POSTGRES_URL") else {
        return Ok(());
    };
    let schema = unique_schema_name();
    let (admin, connection) = tokio_postgres::connect(&base, NoTls).await?;
    let admin_task = tokio::spawn(connection);
    admin
        .batch_execute(&format!("CREATE SCHEMA {schema}"))
        .await?;
    let config = PostgresStoreConfig::new(connection_url_with_search_path(&base, &schema))?;
    let pg = PostgresStore::connect(&config).await?;
    let result = http01_database_clock(&pg, &config).await;
    admin
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .await?;
    admin_task.abort();
    result
}

// Expiry is written relative to `clock_timestamp()` rather than to this
// process's clock, so the assertions hold whatever the caller's offset is. A
// resolver comparing against its own clock only agrees by coincidence.
async fn http01_database_clock(pg: &PostgresStore, config: &PostgresStoreConfig) -> TestResult {
    let raw = raw_client(config).await?;
    let key = Http01ChallengeKey::new("clock.example.com", "token-clock").expect("valid key");
    pg.put_http01_challenge(
        PutHttp01ChallengeRequest::new(
            key.clone(),
            "key-auth-clock",
            SystemTime::now() + Duration::from_secs(3600),
            SystemTime::now(),
        )
        .expect("valid challenge"),
    )
    .await?;

    let shift = |offset_millis: i64| {
        let raw = &raw;
        async move {
            raw.execute(
                "UPDATE http01_challenges SET expires_at_unix_millis =
                 (extract(epoch from clock_timestamp()) * 1000)::bigint + $1",
                &[&offset_millis],
            )
            .await
        }
    };

    shift(3_600_000).await?;
    assert!(
        pg.resolve_http01_challenge(key.clone()).await?.is_some(),
        "a challenge live on the database clock resolves"
    );

    shift(-1).await?;
    assert!(
        pg.resolve_http01_challenge(key.clone()).await?.is_none(),
        "a challenge expired on the database clock stops resolving"
    );

    // Background collection has no instant of its own and must use the same clock.
    shift(3_600_000).await?;
    pg.maintain_runtime_records(1024).await?;
    assert!(
        pg.resolve_http01_challenge(key.clone()).await?.is_some(),
        "collection leaves a challenge that is live on the database clock"
    );

    shift(-1).await?;
    pg.maintain_runtime_records(1024).await?;
    assert_eq!(
        raw.query_one("SELECT count(*) FROM http01_challenges", &[])
            .await?
            .get::<_, i64>(0),
        0,
        "collection removes a challenge expired on the database clock"
    );

    Ok(())
}
