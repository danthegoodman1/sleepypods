//! Burst wake measurement on the stateless platform.
//!
//! A burst creates that many cold instances, each with one exact-host route,
//! and sends one request to each at the same moment. One watch per namespace
//! for each of Secrets, Deployments, Pods and EndpointSlices timestamps, on
//! this process's monotonic clock, the points every wake passes: its first
//! object created, workload scaled up, Pod created, Pod ready and a ready
//! endpoint. A poll that starts at the ready endpoint finds Running, and the
//! first response byte ends the wake. The gate fails on a request that is not
//! served or an instance that does not reach Running; it reports latency
//! without judging it.

#[path = "support/http_once.rs"]
mod http_once;
#[path = "support/stateless_platform.rs"]
mod stateless_platform;
#[allow(dead_code)]
#[path = "support/wake_latency.rs"]
mod wake_latency;

use std::{
    collections::HashMap,
    env,
    error::Error,
    fmt::Debug,
    net::SocketAddr,
    sync::{Arc, Barrier, Mutex},
    time::{Duration, Instant},
};

use control_plane::{
    api::pb::{
        operator_control_plane_client::OperatorControlPlaneClient, route_identity,
        CreateInstanceRequest, CreateWorkloadClassVersionRequest, DeleteInstanceRequest,
        GetInstanceRequest, HttpRouteIdentity, InstanceRoute, InstanceState as PbInstanceState,
        RouteHost, RouteHostKind, RouteIdentity, WorkloadClassVersionRef, WorkloadSleepPolicy,
        WorkloadValueSchema,
    },
    render_instance_scoped_name, InstanceId,
};
use futures_util::StreamExt;
use k8s_openapi::api::{
    apps::v1::Deployment,
    core::v1::{Event, Node, Pod, Secret, Service},
    discovery::v1::EndpointSlice,
};
use kube::{
    api::{ListParams, LogParams, WatchEvent, WatchParams},
    Api, Client, Resource,
};
use serde::de::DeserializeOwned;
use stateless_platform::{
    connect_operator, manifest_template, prometheus_counter, AuthenticatedChannel, E2eConfig,
    WORKLOAD_NAME,
};
use tokio::{sync::Notify, task::JoinHandle, time::sleep};
use tonic::Code;
use wake_latency::{INSTANCE_LABEL, RUNNING_POLL, SAMPLE_DEADLINE, SERVICE_NAME_LABEL};

type TestResult<T> = Result<T, Box<dyn Error + Send + Sync>>;
type Operator = OperatorControlPlaneClient<AuthenticatedChannel>;
/// A request's send time and the time its first response byte arrived.
type Sent = (Instant, Result<Instant, String>);

const CLASS_ID: &str = "stateless-wake-burst";
const SIZES_ENV: &str = "SLEEPYPODS_E2E_WAKE_BURST_SIZES";
const DEFAULT_SIZES: &str = "1,10,25,50";
/// Time for port-forward to open its streams for the connections made before
/// a burst, so the burst's requests travel connections that already reach
/// frontline.
const CONNECT_SETTLE: Duration = Duration::from_secs(1);
/// How long the watches and Running polls may trail the last first byte.
const MARK_SETTLE: Duration = Duration::from_secs(10);
const TEARDOWN_DEADLINE: Duration = Duration::from_secs(180);
/// The pause after a burst's objects are gone, so the controllers' queues are
/// empty when the next burst starts.
const QUIET: Duration = Duration::from_secs(5);
/// Diagnostics name at most this many failed wakes.
const DIAGNOSED_WAKES: usize = 8;
/// Kernel keys a burst leaves free for the rest of the host.
const KERNEL_KEY_HEADROOM: u64 = 15;

/// Kube-controller-manager flags that bound EndpointSlice publication, with
/// the defaults Kubernetes applies when a flag is unset.
const CONTROLLER_MANAGER_FLAGS: [(&str, &str); 6] = [
    ("kube-api-qps", "20"),
    ("kube-api-burst", "30"),
    ("concurrent-endpoint-slice-syncs", "5"),
    ("endpointslice-updates-batch-period", "0s"),
    ("concurrent-deployment-syncs", "5"),
    ("concurrent-replicaset-syncs", "5"),
];

/// The outcomes frontline records for its WakeInstance calls.
const WAKE_CALL_OUTCOMES: [&str; 5] =
    ["started", "already_running", "rejected", "timeout", "error"];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires scripts/test-kind-e2e-wake-burst.sh or an equivalent kind deployment"]
async fn stateless_wake_burst_through_deployed_platform() -> TestResult<()> {
    if env::var("SLEEPYPODS_KIND_E2E_WAKE_BURST").as_deref() != Ok("1") {
        eprintln!("skipping wake burst because SLEEPYPODS_KIND_E2E_WAKE_BURST=1 is not set");
        return Ok(());
    }

    control_plane::install_rustls_crypto_provider();

    let config = E2eConfig::from_env()?;
    let kube = Client::try_default().await?;
    let mut operator = connect_operator(&config.operator_endpoint, &config.operator_token).await?;
    report_cluster(&kube).await?;
    operator
        .create_workload_class_version(CreateWorkloadClassVersionRequest {
            class_id: CLASS_ID.to_owned(),
            version: 1,
            value_schema: Some(WorkloadValueSchema {
                fields: Default::default(),
                allow_extra: false,
            }),
            template: Some(manifest_template(&config)),
            // Instances stay awake until the driver deletes them.
            sleep_policy: Some(WorkloadSleepPolicy {
                idle_timeout_ms: 900_000,
                idle_retry_backoff_ms: 500,
                drain_grace_timeout_ms: 500,
                idle_timeout_override: None,
            }),
            exclusivity_keys: vec![],
        })
        .await?;
    let mut platform = Platform {
        config,
        kube,
        operator,
    };

    // An unreported wake first, so the one-wake burst does not pay for the
    // platform's first use. Its Pod gives what each of the class's Pods takes.
    let warmup = platform.targets(0, 1);
    let keys_before = KernelKeys::read();
    platform.burst("warmup", &warmup).await?;
    let keys_after = KernelKeys::read();
    let mut requests = platform.pod_requests().await?;
    if let (Some(before), Some(after)) = (keys_before, keys_after) {
        requests.kernel_keys = after.used.saturating_sub(before.used);
    }
    eprintln!(
        "wake-burst: class Pod takes cpu_millicores={} memory_mib={} kernel_keys={}",
        requests.cpu_millicores,
        requests.memory_bytes / (1024 * 1024),
        requests.kernel_keys
    );
    platform.teardown(&warmup).await?;

    let mut summaries = Vec::new();
    for (round, requested) in (1..).zip(burst_sizes()?) {
        let capacity = Capacity::read(&platform.kube).await?;
        let size = capacity.fit(requested, requests);
        if size == 0 {
            return Err(format!("the node has no room for a burst of {requested}").into());
        }
        let label = size.to_string();
        let targets = platform.targets(round, size);
        let wakes = platform.burst(&label, &targets).await?;
        let summary = summarize(size, &wakes);
        summary.iter().for_each(|line| eprintln!("{line}"));
        summaries.extend(summary);
        platform.teardown(&targets).await?;
    }
    eprintln!("wake-burst: all bursts");
    summaries.iter().for_each(|line| eprintln!("{line}"));
    Ok(())
}

struct Platform {
    config: E2eConfig,
    kube: Client,
    operator: Operator,
}

/// A cold instance with one exact-host HTTP route and its rendered Service.
#[derive(Clone, Debug)]
struct Target {
    instance_id: String,
    host: String,
    service_name: String,
}

/// The points one wake passed, as this driver observed them.
#[derive(Clone, Copy, Debug, Default)]
struct Marks {
    /// The instance's first object, its sidecar token Secret, was created.
    first_object: Option<Instant>,
    workload_scaled: Option<Instant>,
    pod_created: Option<Instant>,
    pod_ready: Option<Instant>,
    endpoint_ready: Option<Instant>,
}

impl Marks {
    fn missing(&self) -> Vec<&'static str> {
        [
            ("first object", self.first_object),
            ("workload scale-up", self.workload_scaled),
            ("Pod creation", self.pod_created),
            ("Pod readiness", self.pod_ready),
            ("ready endpoint", self.endpoint_ready),
        ]
        .into_iter()
        .filter(|(_, mark)| mark.is_none())
        .map(|(name, _)| name)
        .collect()
    }
}

/// What the watches have seen, shared with the Running polls.
struct Board {
    marks: Mutex<HashMap<String, Marks>>,
    endpoint_ready: HashMap<String, Notify>,
    instance_by_service: HashMap<String, String>,
}

impl Board {
    fn new(targets: &[Target]) -> Self {
        Self {
            marks: Mutex::new(
                targets
                    .iter()
                    .map(|target| (target.instance_id.clone(), Marks::default()))
                    .collect(),
            ),
            endpoint_ready: targets
                .iter()
                .map(|target| (target.instance_id.clone(), Notify::new()))
                .collect(),
            instance_by_service: targets
                .iter()
                .map(|target| (target.service_name.clone(), target.instance_id.clone()))
                .collect(),
        }
    }

    /// Records the first time a wake reached a point, and says whether this
    /// call recorded it.
    fn mark(
        &self,
        instance_id: &str,
        at: Instant,
        point: fn(&mut Marks) -> &mut Option<Instant>,
    ) -> bool {
        let mut marks = self.marks.lock().expect("marks lock");
        match marks.get_mut(instance_id).map(point) {
            Some(slot @ None) => {
                *slot = Some(at);
                true
            }
            _ => false,
        }
    }

    fn marks(&self, instance_id: &str) -> Marks {
        self.marks.lock().expect("marks lock")[instance_id]
    }

    fn complete(&self) -> bool {
        self.marks
            .lock()
            .expect("marks lock")
            .values()
            .all(|marks| marks.missing().is_empty())
    }
}

/// One wake, split at the points this driver observes.
#[derive(Clone, Copy, Debug)]
struct Wake {
    /// Request sent to first response byte.
    total: Duration,
    /// Workload scaled up to Pod ready: the Pod's own start.
    pod_start: Duration,
    /// Workload scaled up to Pod created: the Deployment and ReplicaSet
    /// controllers.
    scale_to_pod_created: Duration,
    /// Pod created to Pod ready: scheduling, container start and the first
    /// passing readiness probe.
    pod_created_to_ready: Duration,
    /// Request sent to the first object created: route resolution in
    /// frontline, wake acceptance and the reconciler's claim.
    request_to_apply: Duration,
    /// Request sent to scale-up, including time before the first object.
    request_to_scale: Duration,
    /// First object created to workload scaled up: the reconciler's apply.
    apply: Duration,
    /// Pod ready to a ready EndpointSlice endpoint: Kubernetes publication.
    pod_ready_to_endpoint: Duration,
    /// Ready endpoint to instance Running: detection and completion.
    endpoint_to_running: Duration,
    /// Instance Running to first byte: route delivery, the parked request's
    /// release and the first proxied response.
    running_to_first_byte: Duration,
}

impl Wake {
    /// The latency added on top of the Pod's own start.
    fn added(&self) -> Duration {
        self.total.saturating_sub(self.pod_start)
    }
}

/// A phase's name and how to read it from a wake.
type Phase = (&'static str, fn(&Wake) -> Duration);

/// The phases a summary reports, in the order it reports them.
const PHASES: [Phase; 11] = [
    ("added", Wake::added),
    ("pod_ready_to_endpoint", |wake| wake.pod_ready_to_endpoint),
    ("endpoint_to_running", |wake| wake.endpoint_to_running),
    ("request_to_apply", |wake| wake.request_to_apply),
    ("apply", |wake| wake.apply),
    ("request_to_scale", |wake| wake.request_to_scale),
    ("running_to_first_byte", |wake| wake.running_to_first_byte),
    ("pod_start", |wake| wake.pod_start),
    ("scale_to_pod_created", |wake| wake.scale_to_pod_created),
    ("pod_created_to_ready", |wake| wake.pod_created_to_ready),
    ("total", |wake| wake.total),
];

impl Platform {
    /// Fresh instances for one burst, named by the burst's round.
    fn targets(&self, round: usize, size: usize) -> Vec<Target> {
        (0..size)
            .map(|index| {
                let instance_id = format!("burst-{round}-{index}");
                Target {
                    host: format!("{instance_id}.burst.sleepypods.test"),
                    service_name: render_instance_scoped_name(
                        WORKLOAD_NAME,
                        &InstanceId::new(instance_id.clone()).expect("a valid instance id"),
                    ),
                    instance_id,
                }
            })
            .collect()
    }

    /// Creates the targets cold, wakes them all with one request each sent at
    /// the same moment, and returns each wake's phases.
    async fn burst(&mut self, label: &str, targets: &[Target]) -> TestResult<Vec<Wake>> {
        for target in targets {
            self.operator
                .create_instance(CreateInstanceRequest {
                    instance_id: target.instance_id.clone(),
                    workload_class: Some(WorkloadClassVersionRef {
                        class_id: CLASS_ID.to_owned(),
                        version: 1,
                    }),
                    values: Default::default(),
                    routes: vec![InstanceRoute {
                        route_binding_id: format!("{}-route", target.instance_id),
                        identity: Some(RouteIdentity {
                            kind: Some(route_identity::Kind::Http(HttpRouteIdentity {
                                host: Some(RouteHost {
                                    kind: RouteHostKind::Exact as i32,
                                    host: target.host.clone(),
                                }),
                                path_prefix: None,
                            })),
                        }),
                    }],
                })
                .await?;
        }

        let board = Arc::new(Board::new(targets));
        let namespace = self.config.namespace.as_str();
        let _watches = [
            follow(
                Api::<Secret>::namespaced(self.kube.clone(), namespace),
                INSTANCE_LABEL,
                observe(&board, |board, at, secret: &Secret| {
                    if let Some(instance_id) = instance_of(secret) {
                        board.mark(instance_id, at, |marks| &mut marks.first_object);
                    }
                }),
            )
            .await?,
            follow(
                Api::<Deployment>::namespaced(self.kube.clone(), namespace),
                INSTANCE_LABEL,
                observe(&board, |board, at, deployment: &Deployment| {
                    if let Some(instance_id) = instance_of(deployment) {
                        if wake_latency::deployment_scaled_up(deployment) {
                            board.mark(instance_id, at, |marks| &mut marks.workload_scaled);
                        }
                    }
                }),
            )
            .await?,
            follow(
                Api::<Pod>::namespaced(self.kube.clone(), namespace),
                INSTANCE_LABEL,
                observe(&board, |board, at, pod: &Pod| {
                    if let Some(instance_id) = instance_of(pod) {
                        board.mark(instance_id, at, |marks| &mut marks.pod_created);
                        if wake_latency::pod_is_ready(pod) {
                            board.mark(instance_id, at, |marks| &mut marks.pod_ready);
                        }
                    }
                }),
            )
            .await?,
            follow(
                Api::<EndpointSlice>::namespaced(self.kube.clone(), namespace),
                SERVICE_NAME_LABEL,
                observe(&board, |board, at, slice: &EndpointSlice| {
                    let instance_id = slice
                        .meta()
                        .labels
                        .as_ref()
                        .and_then(|labels| labels.get(SERVICE_NAME_LABEL))
                        .and_then(|service| board.instance_by_service.get(service));
                    if let Some(instance_id) = instance_id {
                        if wake_latency::slice_has_ready_endpoint(slice)
                            && board.mark(instance_id, at, |marks| &mut marks.endpoint_ready)
                        {
                            board.endpoint_ready[instance_id].notify_one();
                        }
                    }
                }),
            )
            .await?,
        ];

        // Each instance's poll starts at its ready endpoint, so polls run
        // only between that point and Running.
        let polls = targets
            .iter()
            .map(|target| {
                let board = board.clone();
                let mut operator = self.operator.clone();
                let instance_id = target.instance_id.clone();
                tokio::spawn(async move {
                    board.endpoint_ready[&instance_id].notified().await;
                    poll_running(&mut operator, instance_id).await
                })
            })
            .collect::<Vec<_>>();
        let mut polls = AbortOnDrop(polls);

        let calls_before = self.frontline_wake_calls().await?;
        let addr = self.config.frontline_addr;
        let hosts = targets
            .iter()
            .map(|target| target.host.clone())
            .collect::<Vec<_>>();
        let requests = tokio::task::spawn_blocking(move || send_burst(addr, hosts))
            .await
            .map_err(|error| format!("burst request task failed: {error}"))??;
        let last_byte = requests
            .iter()
            .filter_map(|(_, first_byte)| first_byte.as_ref().ok().copied())
            .max();

        // Failure messages start with the instance id and a space, which
        // the diagnostics match on.
        let mut failures = Vec::new();
        let mut running = HashMap::new();
        let settle = last_byte.unwrap_or_else(Instant::now) + MARK_SETTLE;
        for (target, poll) in targets.iter().zip(polls.0.iter_mut()) {
            match tokio::time::timeout_at(settle.into(), poll).await {
                Ok(Ok(Ok(at))) => {
                    running.insert(target.instance_id.clone(), at);
                }
                Ok(Ok(Err(error))) => failures.push(format!("{} {error}", target.instance_id)),
                Ok(Err(error)) => failures.push(format!(
                    "{} Running poll failed: {error}",
                    target.instance_id
                )),
                Err(_) => failures.push(format!(
                    "{} did not reach Running within {MARK_SETTLE:?} of the burst's last response",
                    target.instance_id
                )),
            }
        }
        while !board.complete() && Instant::now() < settle {
            sleep(Duration::from_millis(20)).await;
        }
        let calls_after = self.frontline_wake_calls().await?;

        let mut wakes = Vec::new();
        for (index, (target, (sent, first_byte))) in targets.iter().zip(&requests).enumerate() {
            let first_byte = match first_byte {
                Ok(at) => *at,
                Err(error) => {
                    failures.push(format!(
                        "{} request was not served: {error}",
                        target.instance_id
                    ));
                    continue;
                }
            };
            let marks = board.marks(&target.instance_id);
            let missing = marks.missing();
            if !missing.is_empty() {
                failures.push(format!(
                    "{} was served but this driver never observed its {}",
                    target.instance_id,
                    missing.join(", ")
                ));
                continue;
            }
            // The poll that saw Running can trail the first byte, which
            // frontline sends only after Running.
            let Some(running) = running
                .get(&target.instance_id)
                .map(|running| (*running).min(first_byte))
            else {
                continue;
            };
            let at = |mark: Option<Instant>| mark.expect("every mark is present");
            let first_object = at(marks.first_object);
            let workload_scaled = at(marks.workload_scaled);
            let pod_created = at(marks.pod_created);
            let pod_ready = at(marks.pod_ready);
            let endpoint_ready = at(marks.endpoint_ready);
            let wake = Wake {
                total: first_byte.saturating_duration_since(*sent),
                pod_start: pod_ready.saturating_duration_since(workload_scaled),
                scale_to_pod_created: pod_created.saturating_duration_since(workload_scaled),
                pod_created_to_ready: pod_ready.saturating_duration_since(pod_created),
                request_to_apply: first_object.saturating_duration_since(*sent),
                apply: workload_scaled.saturating_duration_since(first_object),
                request_to_scale: workload_scaled.saturating_duration_since(*sent),
                pod_ready_to_endpoint: endpoint_ready.saturating_duration_since(pod_ready),
                endpoint_to_running: running.saturating_duration_since(endpoint_ready),
                running_to_first_byte: first_byte.saturating_duration_since(running),
            };
            let mut line = format!(
                "wake-burst: size={label} wake={index} instance={}",
                target.instance_id
            );
            for (name, phase) in PHASES {
                line.push_str(&format!(" {name}_ms={}", phase(&wake).as_millis()));
            }
            eprintln!("{line}");
            wakes.push(wake);
        }

        let sends = requests.iter().map(|(sent, _)| *sent);
        let spread = sends
            .clone()
            .max()
            .zip(sends.min())
            .map(|(last, first)| last.saturating_duration_since(first))
            .unwrap_or_default();
        let mut calls = format!(
            "wake-burst: size={label} send_spread_us={} frontline_wake_instance_calls:",
            spread.as_micros()
        );
        for ((outcome, before), after) in WAKE_CALL_OUTCOMES
            .iter()
            .zip(&calls_before)
            .zip(&calls_after)
        {
            calls.push_str(&format!(" {outcome}={}", after - before));
        }
        eprintln!("{calls}");

        if !failures.is_empty() {
            let failed = self.diagnose(targets, &board, &failures).await;
            return Err(format!(
                "burst {label}: {failed} of {} wakes failed; first: {}",
                targets.len(),
                failures[0]
            )
            .into());
        }
        Ok(wakes)
    }

    /// Frontline's WakeInstance call counts, one per `WAKE_CALL_OUTCOMES`
    /// entry.
    async fn frontline_wake_calls(&self) -> TestResult<Vec<f64>> {
        let response = http_once::get_once(
            self.config.frontline_metrics_addr,
            "localhost",
            "/metrics",
            Duration::from_secs(5),
        )
        .await?;
        if response.status() != http::StatusCode::OK {
            return Err(format!("frontline metrics scrape returned {}", response.status()).into());
        }
        WAKE_CALL_OUTCOMES
            .iter()
            .map(|outcome| {
                prometheus_counter(
                    response.body(),
                    "sleepypods_runtime_control_plane_calls_total",
                    &[("operation", "wake_instance"), ("outcome", outcome)],
                )
            })
            .collect()
    }

    /// The CPU and memory one of the class's Pods requests.
    async fn pod_requests(&self) -> TestResult<Requests> {
        let pods = Api::<Pod>::namespaced(self.kube.clone(), &self.config.namespace)
            .list(&ListParams::default().labels(INSTANCE_LABEL))
            .await?;
        let pod = pods.items.first().ok_or("the warm-up wake left no Pod")?;
        Requests::of(pod)
    }

    /// Deletes the targets and waits until their instances and objects are
    /// gone, then pauses so the next burst starts on idle controllers.
    async fn teardown(&mut self, targets: &[Target]) -> TestResult<()> {
        for target in targets {
            let current = self
                .operator
                .get_instance(GetInstanceRequest {
                    instance_id: target.instance_id.clone(),
                })
                .await?
                .into_inner();
            self.operator
                .delete_instance(DeleteInstanceRequest {
                    instance_id: target.instance_id.clone(),
                    expected_generation: Some(current.generation),
                })
                .await?;
        }
        let namespace = self.config.namespace.as_str();
        let by_instance = ListParams::default().labels(INSTANCE_LABEL);
        let deadline = Instant::now() + TEARDOWN_DEADLINE;
        loop {
            let pods = Api::<Pod>::namespaced(self.kube.clone(), namespace)
                .list(&by_instance)
                .await?
                .items
                .len();
            let deployments = Api::<Deployment>::namespaced(self.kube.clone(), namespace)
                .list(&by_instance)
                .await?
                .items
                .len();
            let services = Api::<Service>::namespaced(self.kube.clone(), namespace)
                .list(&by_instance)
                .await?
                .items
                .len();
            let secrets = Api::<Secret>::namespaced(self.kube.clone(), namespace)
                .list(&by_instance)
                .await?
                .items
                .len();
            let mut instances = 0;
            for target in targets {
                match self
                    .operator
                    .get_instance(GetInstanceRequest {
                        instance_id: target.instance_id.clone(),
                    })
                    .await
                {
                    Err(status) if status.code() == Code::NotFound => {}
                    Ok(instance) if instance.get_ref().state == PbInstanceState::Deleted as i32 => {
                    }
                    Ok(_) => instances += 1,
                    Err(status) => return Err(status.into()),
                }
            }
            if pods + deployments + services + secrets + instances == 0 {
                break;
            }
            if Instant::now() >= deadline {
                return Err(format!(
                    "burst teardown did not finish within {TEARDOWN_DEADLINE:?}: \
                     instances={instances} pods={pods} deployments={deployments} \
                     services={services} secrets={secrets}"
                )
                .into());
            }
            sleep(Duration::from_secs(1)).await;
        }
        sleep(QUIET).await;
        Ok(())
    }

    /// Prints what each failed wake reached: its marks, instance state and
    /// Pod status. Returns how many wakes failed.
    async fn diagnose(&mut self, targets: &[Target], board: &Board, failures: &[String]) -> usize {
        for failure in failures {
            eprintln!("wake-burst: failure: {failure}");
        }
        let pods = Api::<Pod>::namespaced(self.kube.clone(), &self.config.namespace);
        let failed = targets
            .iter()
            .filter(|target| {
                failures
                    .iter()
                    .any(|failure| failure.starts_with(&format!("{} ", target.instance_id)))
            })
            .collect::<Vec<_>>();
        for target in failed.iter().take(DIAGNOSED_WAKES) {
            let state = self
                .operator
                .get_instance(GetInstanceRequest {
                    instance_id: target.instance_id.clone(),
                })
                .await
                .map(|instance| {
                    let instance = instance.into_inner();
                    format!(
                        "{:?} generation {}",
                        PbInstanceState::try_from(instance.state)
                            .unwrap_or(PbInstanceState::Unspecified),
                        instance.generation
                    )
                })
                .unwrap_or_else(|status| format!("unreadable: {status}"));
            eprintln!(
                "wake-burst: diagnostics instance={} state={state} missing={:?}",
                target.instance_id,
                board.marks(&target.instance_id).missing()
            );
            let selector = format!("{INSTANCE_LABEL}={}", target.instance_id);
            match pods.list(&ListParams::default().labels(&selector)).await {
                Ok(list) => {
                    for pod in list.items {
                        self.diagnose_pod(&pods, pod).await;
                    }
                }
                Err(error) => eprintln!("wake-burst: diagnostics pods unreadable: {error}"),
            }
        }
        failed.len()
    }

    /// Prints a Pod's conditions, each container's state and last
    /// termination, its Warning events and the last lines a restarted
    /// container wrote before it exited.
    async fn diagnose_pod(&self, pods: &Api<Pod>, pod: Pod) {
        let name = pod.metadata.name.unwrap_or_default();
        let status = pod.status.unwrap_or_default();
        let conditions = status
            .conditions
            .unwrap_or_default()
            .into_iter()
            .filter(|condition| condition.status != "True")
            .map(|condition| condition.type_)
            .collect::<Vec<_>>();
        eprintln!(
            "wake-burst: diagnostics pod={name} phase={:?} not_true={conditions:?}",
            status.phase
        );
        for container in status.container_statuses.unwrap_or_default() {
            let waiting = container
                .state
                .and_then(|state| state.waiting)
                .map(|waiting| {
                    format!(
                        "{} {}",
                        waiting.reason.unwrap_or_default(),
                        waiting.message.unwrap_or_default()
                    )
                });
            let terminated =
                container
                    .last_state
                    .and_then(|state| state.terminated)
                    .map(|terminated| {
                        format!(
                            "{} exit {} {}",
                            terminated.reason.unwrap_or_default(),
                            terminated.exit_code,
                            terminated.message.unwrap_or_default()
                        )
                    });
            eprintln!(
                "wake-burst: diagnostics pod={name} container={} restarts={} waiting={waiting:?} last_terminated={terminated:?}",
                container.name, container.restart_count
            );
            if container.restart_count > 0 {
                let params = LogParams {
                    container: Some(container.name.clone()),
                    previous: true,
                    tail_lines: Some(5),
                    ..LogParams::default()
                };
                match pods.logs(&name, &params).await {
                    Ok(log) => log.lines().for_each(|line| {
                        eprintln!("wake-burst: diagnostics pod={name} previous_log: {line}")
                    }),
                    Err(error) => {
                        eprintln!("wake-burst: diagnostics pod={name} log unreadable: {error}")
                    }
                }
            }
        }
        let events = Api::<Event>::namespaced(self.kube.clone(), &self.config.namespace)
            .list(
                &ListParams::default().fields(&format!("involvedObject.name={name},type=Warning")),
            )
            .await;
        match events {
            Ok(events) => {
                for event in events.items.iter().rev().take(3) {
                    eprintln!(
                        "wake-burst: diagnostics pod={name} event {} x{}: {}",
                        event.reason.as_deref().unwrap_or_default(),
                        event.count.unwrap_or(1),
                        event.message.as_deref().unwrap_or_default()
                    );
                }
            }
            Err(error) => {
                eprintln!("wake-burst: diagnostics pod={name} events unreadable: {error}")
            }
        }
    }
}

/// Polls the instance until it is Running and returns when this driver saw
/// it.
async fn poll_running(operator: &mut Operator, instance_id: String) -> TestResult<Instant> {
    loop {
        let instance = operator
            .get_instance(GetInstanceRequest {
                instance_id: instance_id.clone(),
            })
            .await?
            .into_inner();
        match PbInstanceState::try_from(instance.state) {
            Ok(PbInstanceState::Running) => return Ok(Instant::now()),
            Ok(state @ (PbInstanceState::Failed | PbInstanceState::Deleted)) => {
                return Err(format!("reached {state:?} instead of Running").into())
            }
            _ => sleep(RUNNING_POLL).await,
        }
    }
}

/// Opens one connection per host, waits for port-forward to carry them to
/// frontline, then sends every request at the same moment. Returns each
/// request's send time and first response byte.
fn send_burst(addr: SocketAddr, hosts: Vec<String>) -> TestResult<Vec<Sent>> {
    let streams = hosts
        .iter()
        .map(|_| wake_latency::connect(addr))
        .collect::<TestResult<Vec<_>>>()?;
    std::thread::sleep(CONNECT_SETTLE);
    let barrier = Arc::new(Barrier::new(hosts.len()));
    let threads = streams
        .into_iter()
        .zip(hosts)
        .map(|(stream, host)| {
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                let sent = Instant::now();
                let first_byte = wake_latency::first_byte_on(stream, &host, SAMPLE_DEADLINE)
                    .map_err(|error| format!("{error} after {:?}", sent.elapsed()));
                (sent, first_byte)
            })
        })
        .collect::<Vec<_>>();
    threads
        .into_iter()
        .map(|thread| {
            thread
                .join()
                .map_err(|_| "a burst request thread panicked".into())
        })
        .collect()
}

/// Wraps a per-event function so it shares the board.
fn observe<K>(
    board: &Arc<Board>,
    seen: fn(&Board, Instant, &K),
) -> impl FnMut(Instant, &K) + Send + 'static
where
    K: 'static,
{
    let board = board.clone();
    move |at, object| seen(&board, at, object)
}

fn instance_of<K: Resource>(object: &K) -> Option<&str> {
    object
        .meta()
        .labels
        .as_ref()?
        .get(INSTANCE_LABEL)
        .map(String::as_str)
}

/// Stops a watch when dropped.
struct Follow(JoinHandle<()>);

impl Drop for Follow {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct AbortOnDrop<T>(Vec<JoinHandle<T>>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.iter().for_each(JoinHandle::abort);
    }
}

/// Follows every object of one kind in the namespace that carries `label`,
/// calling `seen` with each added or changed object and the time it arrived.
/// Returns once the watch is open. A watch that ends reopens where it
/// stopped.
async fn follow<K, F>(api: Api<K>, label: &str, mut seen: F) -> TestResult<Follow>
where
    K: Clone + Debug + DeserializeOwned + Resource<DynamicType = ()> + Send + 'static,
    F: FnMut(Instant, &K) + Send + 'static,
{
    let params = WatchParams::default().labels(label).timeout(290);
    let first = api.watch(&params, "0").await?;
    let task = tokio::spawn(async move {
        let mut stream = first.boxed();
        let mut version = "0".to_owned();
        loop {
            while let Some(event) = stream.next().await {
                match event {
                    Ok(WatchEvent::Added(object) | WatchEvent::Modified(object)) => {
                        seen(Instant::now(), &object);
                        if let Some(seen_version) = &object.meta().resource_version {
                            version.clone_from(seen_version);
                        }
                    }
                    Ok(WatchEvent::Deleted(object)) => {
                        if let Some(seen_version) = &object.meta().resource_version {
                            version.clone_from(seen_version);
                        }
                    }
                    Ok(WatchEvent::Bookmark(bookmark)) => {
                        version = bookmark.metadata.resource_version;
                    }
                    Ok(WatchEvent::Error(status)) => {
                        eprintln!("wake-burst: {} watch ended: {status:?}", K::kind(&()));
                        // An expired version starts again from the current state.
                        if status.code == 410 {
                            version = "0".to_owned();
                        }
                        break;
                    }
                    Err(error) => {
                        eprintln!("wake-burst: {} watch failed: {error}", K::kind(&()));
                        break;
                    }
                }
            }
            stream = loop {
                match api.watch(&params, &version).await {
                    Ok(stream) => break stream.boxed(),
                    Err(error) => {
                        eprintln!("wake-burst: {} watch reopen failed: {error}", K::kind(&()));
                        sleep(Duration::from_millis(100)).await;
                    }
                }
            };
        }
    });
    Ok(Follow(task))
}

/// Prints the API server version and the kube-controller-manager flags that
/// bound EndpointSlice publication.
async fn report_cluster(kube: &Client) -> TestResult<()> {
    let version = kube.apiserver_version().await?;
    eprintln!("wake-burst: kubernetes={}", version.git_version);
    let pods = Api::<Pod>::namespaced(kube.clone(), "kube-system")
        .list(&ListParams::default().labels("component=kube-controller-manager"))
        .await?;
    let pod = pods
        .items
        .first()
        .ok_or("no kube-controller-manager Pod in kube-system")?;
    let container = pod
        .spec
        .as_ref()
        .and_then(|spec| spec.containers.first())
        .ok_or("the kube-controller-manager Pod has no container")?;
    let args = container
        .command
        .iter()
        .flatten()
        .chain(container.args.iter().flatten())
        .cloned()
        .collect::<Vec<_>>();
    let mut line = "wake-burst: kube-controller-manager".to_owned();
    for (flag, default) in CONTROLLER_MANAGER_FLAGS {
        match flag_value(&args, flag) {
            Some(value) => line.push_str(&format!(" --{flag}={value}")),
            None => line.push_str(&format!(" --{flag}=unset(default {default})")),
        }
    }
    eprintln!("{line}");
    Ok(())
}

fn flag_value<'a>(args: &'a [String], flag: &str) -> Option<&'a str> {
    let long = format!("--{flag}");
    args.iter().enumerate().find_map(|(index, arg)| {
        if let Some(value) = arg.strip_prefix(&format!("{long}=")) {
            Some(value)
        } else if *arg == long {
            args.get(index + 1).map(String::as_str)
        } else {
            None
        }
    })
}

fn burst_sizes() -> TestResult<Vec<usize>> {
    let sizes = env::var(SIZES_ENV).unwrap_or_else(|_| DEFAULT_SIZES.to_owned());
    sizes
        .split(',')
        .map(|size| {
            size.trim()
                .parse::<usize>()
                .ok()
                .filter(|size| *size > 0)
                .ok_or_else(|| format!("{SIZES_ENV} holds {size:?}, not a positive count").into())
        })
        .collect()
}

/// What a Pod takes from the node.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Requests {
    cpu_millicores: u64,
    memory_bytes: u64,
    /// Kernel keys its containers hold against this user's quota. A rootless
    /// container runtime gives every container a session keyring charged to
    /// the user that runs it; a rootful runtime charges none to this user.
    kernel_keys: u64,
}

impl Requests {
    /// What a Pod's containers request together.
    fn of(pod: &Pod) -> TestResult<Self> {
        let mut total = Self::default();
        for container in pod.spec.iter().flat_map(|spec| &spec.containers) {
            let requests = container
                .resources
                .as_ref()
                .and_then(|resources| resources.requests.as_ref());
            if let Some(cpu) = requests.and_then(|requests| requests.get("cpu")) {
                total.cpu_millicores += (quantity(&cpu.0)? * 1000.0).ceil() as u64;
            }
            if let Some(memory) = requests.and_then(|requests| requests.get("memory")) {
                total.memory_bytes += quantity(&memory.0)?.ceil() as u64;
            }
        }
        Ok(total)
    }
}

/// The schedulable nodes' allocatable Pods, CPU and memory, what the Pods
/// already on them hold, and this user's kernel keys.
#[derive(Debug)]
struct Capacity {
    nodes: usize,
    pods: u64,
    pods_in_use: u64,
    allocatable: Requests,
    requested: Requests,
    keys: Option<KernelKeys>,
}

impl Capacity {
    async fn read(kube: &Client) -> TestResult<Self> {
        let nodes = Api::<Node>::all(kube.clone())
            .list(&ListParams::default())
            .await?
            .items
            .into_iter()
            .filter(|node| {
                !node
                    .spec
                    .as_ref()
                    .and_then(|spec| spec.unschedulable)
                    .unwrap_or(false)
            })
            .collect::<Vec<_>>();
        let mut capacity = Capacity {
            nodes: nodes.len(),
            pods: 0,
            pods_in_use: 0,
            allocatable: Requests::default(),
            requested: Requests::default(),
            keys: KernelKeys::read(),
        };
        let mut names = Vec::new();
        for node in &nodes {
            let allocatable = node
                .status
                .as_ref()
                .and_then(|status| status.allocatable.as_ref())
                .ok_or("a node reports no allocatable resources")?;
            let get = |name: &str| -> TestResult<f64> {
                quantity(
                    &allocatable
                        .get(name)
                        .ok_or_else(|| format!("a node reports no allocatable {name}"))?
                        .0,
                )
            };
            capacity.pods += get("pods")? as u64;
            capacity.allocatable.cpu_millicores += (get("cpu")? * 1000.0) as u64;
            capacity.allocatable.memory_bytes += get("memory")? as u64;
            names.push(node.metadata.name.clone().unwrap_or_default());
        }
        for pod in Api::<Pod>::all(kube.clone())
            .list(&ListParams::default())
            .await?
            .items
        {
            let on_node = pod
                .spec
                .as_ref()
                .and_then(|spec| spec.node_name.as_ref())
                .is_some_and(|node| names.contains(node));
            let finished = matches!(
                pod.status
                    .as_ref()
                    .and_then(|status| status.phase.as_deref()),
                Some("Succeeded" | "Failed")
            );
            if on_node && !finished {
                capacity.pods_in_use += 1;
                let requests = Requests::of(&pod)?;
                capacity.requested.cpu_millicores += requests.cpu_millicores;
                capacity.requested.memory_bytes += requests.memory_bytes;
            }
        }
        Ok(capacity)
    }

    /// The largest burst up to `requested` that the nodes can schedule, given
    /// each Pod's requests. Prints what limits it.
    fn fit(&self, requested: usize, per_pod: Requests) -> usize {
        let mut size = requested as u64;
        let mut limit = "none";
        let mut bound = |room: u64, name| {
            if room < size {
                size = room;
                limit = name;
            }
        };
        bound(self.pods.saturating_sub(self.pods_in_use), "pods");
        let free = self
            .allocatable
            .cpu_millicores
            .saturating_sub(self.requested.cpu_millicores);
        if let Some(room) = free.checked_div(per_pod.cpu_millicores) {
            bound(room, "cpu");
        }
        let free = self
            .allocatable
            .memory_bytes
            .saturating_sub(self.requested.memory_bytes);
        if let Some(room) = free.checked_div(per_pod.memory_bytes) {
            bound(room, "memory");
        }
        if let Some(keys) = self.keys {
            let free = keys.max.saturating_sub(keys.used + KERNEL_KEY_HEADROOM);
            if let Some(room) = free.checked_div(per_pod.kernel_keys) {
                bound(room, "kernel_keys");
            }
        }
        let (keys_used, keys_max) = self.keys.map_or((0, 0), |keys| (keys.used, keys.max));
        eprintln!(
            "wake-burst: capacity nodes={} allocatable_pods={} pods_in_use={} \
             allocatable_cpu_millicores={} requested_cpu_millicores={} \
             allocatable_memory_mib={} requested_memory_mib={} \
             kernel_keys_used={keys_used} kernel_keys_max={keys_max} \
             requested_burst={requested} burst={size} limited_by={limit}",
            self.nodes,
            self.pods,
            self.pods_in_use,
            self.allocatable.cpu_millicores,
            self.requested.cpu_millicores,
            self.allocatable.memory_bytes / (1024 * 1024),
            self.requested.memory_bytes / (1024 * 1024),
        );
        size as usize
    }
}

/// This user's kernel key count and quota.
#[derive(Clone, Copy, Debug, PartialEq)]
struct KernelKeys {
    used: u64,
    max: u64,
}

impl KernelKeys {
    /// Reads `/proc/key-users`; a host without it has no quota to report.
    fn read() -> Option<Self> {
        let status = std::fs::read_to_string("/proc/self/status").ok()?;
        let uid = status
            .lines()
            .find_map(|line| line.strip_prefix("Uid:"))?
            .split_whitespace()
            .next()?
            .to_owned();
        Self::parse(&std::fs::read_to_string("/proc/key-users").ok()?, &uid)
    }

    /// Finds the user's `qnkeys/maxkeys` field in `/proc/key-users`.
    fn parse(key_users: &str, uid: &str) -> Option<Self> {
        let line = key_users.lines().find(|line| {
            line.trim_start()
                .strip_prefix(uid)
                .is_some_and(|rest| rest.starts_with(':'))
        })?;
        let (used, max) = line.split_whitespace().nth(3)?.split_once('/')?;
        Some(Self {
            used: used.parse().ok()?,
            max: max.parse().ok()?,
        })
    }
}

/// A Kubernetes quantity in its base unit: cores for CPU, bytes for memory.
fn quantity(value: &str) -> TestResult<f64> {
    let value = value.trim();
    let split = value
        .find(|c: char| !(c.is_ascii_digit() || matches!(c, '.' | '+' | '-')))
        .unwrap_or(value.len());
    let (number, suffix) = value.split_at(split);
    let number = number.parse::<f64>()?;
    let binary = |power: i32| 1024_f64.powi(power);
    let scale = match suffix {
        "" => 1.0,
        "n" => 1e-9,
        "u" => 1e-6,
        "m" => 1e-3,
        "k" => 1e3,
        "M" => 1e6,
        "G" => 1e9,
        "T" => 1e12,
        "P" => 1e15,
        "E" => 1e18,
        "Ki" => binary(1),
        "Mi" => binary(2),
        "Gi" => binary(3),
        "Ti" => binary(4),
        "Pi" => binary(5),
        "Ei" => binary(6),
        exponent if exponent.starts_with(['e', 'E']) => 10_f64.powi(exponent[1..].parse()?),
        other => return Err(format!("quantity {value:?} has unknown suffix {other:?}").into()),
    };
    Ok(number * scale)
}

/// One line per phase: its median, 95th percentile and worst across the
/// burst's wakes.
fn summarize(size: usize, wakes: &[Wake]) -> Vec<String> {
    PHASES
        .iter()
        .map(|(name, phase)| {
            let mut values = wakes
                .iter()
                .map(|wake| phase(wake).as_millis())
                .collect::<Vec<_>>();
            values.sort_unstable();
            format!(
                "wake-burst: size={size} summary wakes={} phase={name} median_ms={} p95_ms={} worst_ms={}",
                wakes.len(),
                percentile(&values, 0.5),
                percentile(&values, 0.95),
                values.last().copied().unwrap_or_default(),
            )
        })
        .collect()
}

/// The nearest-rank percentile of sorted values.
fn percentile(sorted: &[u128], fraction: f64) -> u128 {
    if sorted.is_empty() {
        return 0;
    }
    let rank = (fraction * sorted.len() as f64).ceil().max(1.0) as usize;
    sorted[rank.min(sorted.len()) - 1]
}

#[test]
fn percentile_is_nearest_rank() {
    let values = (1..=50).collect::<Vec<u128>>();
    assert_eq!(percentile(&values, 0.5), 25);
    assert_eq!(percentile(&values, 0.95), 48);
    assert_eq!(percentile(&[7], 0.95), 7);
    assert_eq!(percentile(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10], 0.95), 10);
    assert_eq!(percentile(&[], 0.5), 0);
}

#[test]
fn quantities_parse_to_base_units() {
    assert_eq!(quantity("24").unwrap(), 24.0);
    assert_eq!(quantity("250m").unwrap(), 0.25);
    assert_eq!(quantity("110").unwrap(), 110.0);
    assert_eq!(quantity("64Mi").unwrap(), 64.0 * 1024.0 * 1024.0);
    assert_eq!(quantity("131893468Ki").unwrap(), 131_893_468.0 * 1024.0);
    assert_eq!(quantity("1G").unwrap(), 1e9);
    assert_eq!(quantity("1e3").unwrap(), 1000.0);
    assert!(quantity("12parsecs").is_err());
}

#[test]
fn controller_manager_flags_read_both_spellings() {
    let args = [
        "kube-controller-manager",
        "--kube-api-qps=50",
        "--kube-api-burst",
        "100",
        "--concurrent-endpoint-slice-syncs-extra=9",
    ]
    .map(str::to_owned);
    assert_eq!(flag_value(&args, "kube-api-qps"), Some("50"));
    assert_eq!(flag_value(&args, "kube-api-burst"), Some("100"));
    assert_eq!(flag_value(&args, "concurrent-endpoint-slice-syncs"), None);
}

#[test]
fn a_burst_fits_the_pods_a_node_has_room_for() {
    let capacity = Capacity {
        nodes: 1,
        pods: 110,
        pods_in_use: 70,
        allocatable: Requests {
            cpu_millicores: 4000,
            memory_bytes: 8 << 30,
            kernel_keys: 0,
        },
        requested: Requests {
            cpu_millicores: 1000,
            memory_bytes: 1 << 30,
            kernel_keys: 0,
        },
        keys: None,
    };
    assert_eq!(capacity.fit(25, Requests::default()), 25);
    assert_eq!(capacity.fit(50, Requests::default()), 40);
    let per_pod = Requests {
        cpu_millicores: 100,
        memory_bytes: 1 << 30,
        kernel_keys: 0,
    };
    assert_eq!(capacity.fit(50, per_pod), 7);
    let keyed = Capacity {
        keys: Some(KernelKeys { used: 95, max: 200 }),
        ..capacity
    };
    let per_pod = Requests {
        kernel_keys: 3,
        ..Requests::default()
    };
    assert_eq!(keyed.fit(50, per_pod), 30);
    assert_eq!(keyed.fit(50, Requests::default()), 40);
}

#[test]
fn kernel_keys_are_read_for_this_user() {
    let key_users = "    0:   597 596/596 127/1000000 2625/25000000\n \
                     100:     4 4/4 4/200 44/20000\n \
                     1000:    63 63/63 63/200 3003/20000\n";
    assert_eq!(
        KernelKeys::parse(key_users, "1000"),
        Some(KernelKeys { used: 63, max: 200 })
    );
    assert_eq!(
        KernelKeys::parse(key_users, "100"),
        Some(KernelKeys { used: 4, max: 200 })
    );
    assert_eq!(KernelKeys::parse(key_users, "10"), None);
}
