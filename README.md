# SleepyPods

[![CI](https://github.com/danthegoodman1/sleepypods/actions/workflows/ci.yml/badge.svg)](https://github.com/danthegoodman1/sleepypods/actions/workflows/ci.yml)

SleepyPods runs many single-tenant workloads on Kubernetes and keeps only the awake ones in the cluster. A sleeping instance is a row in Postgres. The first request to its hostname recreates its Deployment or StatefulSet, Service, PersistentVolume and PersistentVolumeClaim from a reusable workload class, holds the request until the Pod is ready, and then delivers it. Once the instance goes idle, SleepyPods drains it and deletes those objects again, leaving the provider disk behind its volume in place.

Three Rust services do the work. The control plane keeps lifecycle state in Postgres and drives Kubernetes. Frontline, an always-on proxy, routes by Host, path prefix or TLS SNI and wakes cold instances. A sidecar in each workload Pod proxies its traffic and reports when it goes idle. Frontline serves warm routes from a local cache without calling the control plane. On kind at `720a51f`, the control plane added 134 ms mean to a stateless cold start beyond the Pod's own startup, and 96 ms with a PVC.

The [architecture review](docs/architecture-review-plan.md) tracks the current changes, tests and measurements. The [integration evidence](https://github.com/danthegoodman1/sleepypods/blob/1a472fd/docs/review-evidence/final-integration/README.md) records the original validation's deployed gates, measurements and limits at `1a472fd`. The [operator guide](docs/operator-guide.md) covers the API, deployment and upgrades.

**Status: experimental.** SleepyPods passes its kind gates and its PostgreSQL conformance suite, and has run in tests and benchmarks only.

## Features

**A sleeping instance holds no Kubernetes objects.** Sleep deletes the workload, Service, PVC and PV, and the next wake renders them again from Postgres. The cluster grows with the number of awake instances, whatever the total.

**The first request survives the wake.** For a cold route, Frontline calls `WakeInstance` and parks the request, for up to 130 s by default, while the control plane applies the workload and watches its EndpointSlices for readiness. The pushed rule set that reports the instance Running releases the request, with a 1.5 s refresh as the fallback. Frontline then connects to the ready Pod's address, which answers before kube-proxy has programmed the Service, and falls back to the Service within 250 ms. A wake call that times out or meets an unavailable control plane repeats at 250 ms, doubling to 2 s, so the request outlasts a brief Postgres or control-plane outage. Up to 64 hosts resolve at once, with up to 256 requests waiting on lookups and wakes.

**Idle instances drain, then sleep.** The sidecar counts open requests and connections. After the class's idle timeout passes with none, it reports idle with its Pod UID. The control plane accepts the report only from the current projection's single ready Pod, stops new routing, waits out the class's drain grace, and deletes the objects. A request that arrives during the drain grace returns the instance to Running on the same Pod. Each activation stays up at least 190 s, the longest Frontline's cold-request handoff can take, so a first request still queued there reaches the Pod.

**One class, many tenants.** A `WorkloadClassVersion` is an immutable template: a one-replica Deployment or StatefulSet, the app container, a Service, PV and PVC templates, a value schema and a sleep policy. Each instance pins a version and supplies validated string values. Values bind into the scalars the class author wrote after the manifest parses, so each value lands inside one scalar and the manifest's structure stays the author's. Both create RPCs render the manifest, so the API rejects a class or instance that could not run. Rendered Pods decline the ServiceAccount token, run under the runtime's default seccomp profile and gain no privileges.

**Lifecycle work survives crashes.** A wake, sleep or delete commits its intent and its pending work in one Postgres transaction before the RPC returns. Reconciliation runs under database leases that any control-plane replica can take over, so a restarted control plane resumes work without a new client call. Workloads are created with zero replicas and activated by a UID-conditioned patch, and every patch and delete carries the observed UID and resourceVersion, so a late write cannot reach a newer incarnation. After a Kubernetes fault, a Postgres outage or the loss of a control-plane process, each instance returns to Running or Cold without an operator.

**Proxy caches follow every change.** Frontline caches the complete rule set of each exact host or SNI name it looks up and matches paths locally, so every path on a cached host resolves without a lookup, and a cached wildcard or root rule never hides a more specific one. Every route or lifecycle write records a change in its transaction. The replica that made the write numbers it and wakes the others through Postgres `NOTIFY`, with a 250 ms poll as the fallback, and each replica pushes the new rule set to its subscribers. A stream that ends after lost changes clears the cache, and a 90 s TTL bounds how long a proxy serves a rule set after its stream is gone.

**HTTP, gRPC, WebSocket and any TLS protocol.** Frontline proxies HTTP/1.1, HTTP/2, h2c, gRPC and WebSocket, terminates TLS, and passes TLS through by SNI. The protocol a client speaks is independent of the app's: each workload port is `http1` or `h2c`, so an HTTP/2 browser reaches an HTTP/1.1-only app and a C-core gRPC server receives the `te: trailers` it requires. WebSocket upgrades are relayed as bytes. A libpq 17 client connects to a cold Postgres instance through direct SNI and gets its query answered once the instance wakes.

**Certificates come from the control plane.** Operators publish an issued chain and key through the API. The control plane validates them, encrypts the key in Postgres under an external key ring, and pushes binding changes to Frontline. Frontline fetches a hostname's certificate on its first handshake and keeps up to 1,024 certificates in memory, so a warm handshake makes no RPC. Frontline answers ACME HTTP-01 challenges from the control plane, so issuance works before the first certificate exists.

**Exclusive attachment for external resources.** A class can declare exclusivity keys, such as a disk handle taken from the instance values. The control plane acquires each key before its first Kubernetes write and holds it until cleanup proves the objects absent, so two instances attach a singleton disk one at a time. Crash-injection tests at each lock boundary show recovery resuming the crashed owner's work while a second instance with the same key still conflicts.

## Performance

The stateless and stateful kind gates measure what the control plane adds to a cold request: cold request to first byte, minus the time the Pod took to become ready. Ten samples per run, mean / worst:

| Class | Before the improvement plan | At `720a51f` |
|---|--:|--:|
| Stateless | 2,355 / 2,943 ms | 134 / 629 ms |
| Stateful, with a PVC | 4,780 / 9,896 ms | 96 / 109 ms |

The one stateless sample over 500 ms spent 561 ms between Pod Ready and its EndpointSlice turning ready, which the Kubernetes EndpointSlice controller decides. With a fake Kubernetes client, 100 simultaneous cold instances reach Running within pod start plus 5 s, and three never-ready instances or 50 simultaneous sleeps leave a healthy wake inside the same bound.

On the hot path, a cached route lookup takes 68 ns on one task, 87 ns on 8 and 182 ns on 32 (24 cores), and 10,000 distinct paths on one host cost one lookup and one subscription. Wake acceptance takes 2 Postgres round trips, an idle report 3, and the fencing around one Kubernetes mutation 1. At 0.5 ms per statement, Postgres commits 1,008 lifecycle transitions per second with 8 writers and 7,914 with 64.

These throughput runs, at `1a472fd`, compare each path through a production Frontline or sidecar image with a direct connection to the same backend, on one arm64 machine in Docker. Each workload ran three rounds at concurrency 8 (TCP at 2) with zero failed requests. Proxied throughput as a fraction of direct, lowest to highest round:

| Path | Workload per round | Proxied ÷ direct |
|---|---|--:|
| Frontline HTTP/1.1 | 5,000 requests | 0.93–0.98 |
| Frontline h2c, gRPC-shaped | 50,000 requests | 1.00–1.02 |
| Frontline HTTP/2 over TLS, gRPC-shaped | 50,000 requests | 0.93–1.00 |
| Frontline generated gRPC client | 2,000 calls | 0.85–0.91 |
| Frontline WebSocket | 500 exchanges of 1 MiB | 0.98–1.00 |
| Sidecar HTTP/1.1 | 5,000 requests | 0.90–0.98 |
| Sidecar TCP | 32 streams of 32 MiB | 1.00–1.01 |

The most any HTTP, gRPC or WebSocket path added to p99 was 0.46 ms, and 5.4 ms for a 32 MiB TCP stream. In every round, warm Frontline paths made zero route subscriptions. [final-performance.md](https://github.com/danthegoodman1/sleepypods/blob/1a472fd/docs/review-evidence/final-integration/final-performance.md) has every value and the commands. Since then, Criterion's `proxy_primitives` puts admission at 29 ns, accounting at 24 ns and a WebSocket round trip at 10.8 µs, down from 286 ns, 266 ns and 27.4 µs.

At `1a472fd`, in Frontline's handshake benchmark, a warm TLS 1.3 handshake with P-256 and h2 took a median of 220 µs over three runs: 9.6% faster than the static-certificate lookup it replaced. Through three cycles of certificate rotation, sleep and wake, each of two Frontline processes peaked at 17.9 MiB sampled RSS. With 16 certificate streams watching 1,024 hostnames each, the slowest instance read took 9.2 ms and the slowest route subscription 26 ms ([results](https://github.com/danthegoodman1/sleepypods/blob/1a472fd/docs/review-evidence/dynamic-certificates/phase7/README.md)).

Lifecycle gates on kind, against the production images:

| Gate | Result |
|---|---|
| Control-plane restart | Wake, sleep, deletion and route reassignment recover across a restart. Postgres stopped for 30 s during a wake and again during a drain, and the kind API server stopped for 20 s: each instance reaches Running or Cold with one transition, no operator RPC and no control-plane restart, and the waiting cold request is served |
| Lifecycle races | Concurrent wakes, deletion during wake and drain, a wake during drain grace, failed-wake retry, stale idle reports, replica drift and route reassignment all pass |
| Protocols | HTTP/1.1, HTTP/2 and WebSocket clients reach an `http1` app and an `h2c` app with the client's host; a grpcio server serves unary and streaming calls |
| TLS | Termination, SNI passthrough and the dynamic certificate lifecycle pass with an `h2` client |
| Stateful | Data written before sleep survives the re-wake |

### Trade-offs

- **One Pod per instance.** Automatic sleep relies on one sidecar's idle report, so each instance runs exactly one replica: a `Recreate` Deployment or a one-Pod StatefulSet. Scale by adding instances. An HPA or external scaling on a managed workload keeps it awake.
- **Cold starts wait on Kubernetes.** A cold request waits for scheduling, image pull, volume binding and readiness. Frontline holds it for up to 130 s; the wake itself continues under a ten-minute operation deadline.
- **A minimum awake time.** Each activation stays up at least the longer of 190 s and the class's idle timeout after it turns Ready, even when its only request finished at once.
- **Frontline dials Pods.** Pod-first connects need a network path from Frontline to Pod IPs. Without one, each new route revision costs one attempt of up to 250 ms before Frontline uses the Service.
- **Cleanup holds keys until it succeeds.** An instance keeps its exclusivity keys until cleanup proves its objects and their Pods absent. Cleanup retries at a capped backoff with no deadline, and `sleepypods_materialization_oldest_nonterminal_age_seconds` drives the alert; only an ownership conflict waits for an operator under the [projection recovery contract](docs/projection-safety.md).
- **Generated gRPC.** A generated gRPC client kept 85–91% of its direct throughput through Frontline, the lowest of the measured paths.
- **Static volumes.** Managed PVs use `Retain` and static binding. SleepyPods renders PV and PVC manifests and leaves creating, snapshotting and deleting provider disks to external tooling.
- **Scope.** Each control plane materializes into one cluster and namespace. HTTP/3, multi-cluster forwarding, routing on headers or ALPN, and an operator CLI are future work.

## Quick start

The stateless kind gate builds the three production images, starts a kind cluster with Postgres, deploys the control plane and Frontline, walks one instance through creation, a single cold request, hot traffic, idle sleep and a re-wake, and reports the wake latency. It needs Docker, kind, kubectl and Rust.

```console
./scripts/test-kind-e2e-stateless.sh
SLEEPYPODS_KIND_KEEP_CLUSTER=1 SLEEPYPODS_KIND_E2E_KEEP_NAMESPACE=1 ./scripts/test-kind-e2e-stateless.sh   # leave it running
```

Operators call `OperatorControlPlane` from [`control_plane.proto`](crates/sleepypods-api/proto/sleepypods/controlplane/v1/control_plane.proto) over native gRPC or gRPC-Web, with `Authorization: Bearer <operator-token>`. A class, and an instance with its route, as request shapes:

```text
CreateWorkloadClassVersion({
  class_id: "web", version: 1,
  value_schema: {fields: {"image": {required: true}}},
  template: {
    workload: {kind: WORKLOAD_KIND_DEPLOYMENT, name: {parts: [{literal: "web"}]},
      app_container: {name: "app", image: {parts: [{instance_value: "image"}]},
        ports: [{name: "http", container_port: 8080}]}},
    sidecar: {name: "sleepypods-sidecar", image: {parts: [{literal: "sleepypods/sidecar:latest"}]}, listen_port: 15000},
    service: {name: {parts: [{literal: "web"}]}, ports: [{name: "http", port: 80, target_port: 8080}]}
  },
  sleep_policy: {idle_timeout_ms: 300000, idle_retry_backoff_ms: 5000, drain_grace_timeout_ms: 30000}
})

CreateInstance({
  instance_id: "tenant-a",
  workload_class: {class_id: "web", version: 1},
  values: {"image": "registry.example/web:2026-06-24"},
  routes: [{route_binding_id: "tenant-a-app",
    identity: {http: {host: {kind: ROUTE_HOST_KIND_EXACT, host: "app.example.com"}, path_prefix: "/"}}}]
})
```

Repeating an identical create returns the stored resource; any other request for an existing ID returns `AlreadyExists`. `CreateRouteBinding` adds routes later.

```console
curl -H 'Host: app.example.com' http://<frontline>/   # wakes tenant-a, then returns its response
```

The root `Dockerfile` builds each binary into a distroless image that runs as UID 65532:

```console
docker build --build-arg BIN=control-plane -t sleepypods/control-plane .   # or frontline, sidecar
```

## Configuration

Each binary reads its configuration from the environment. The main variables, with defaults:

| Variable | Default | Effect |
|---|---|---|
| `SLEEPYPODS_POSTGRES_URL` | required | The control plane's store. |
| `SLEEPYPODS_CLUSTER_ID`, `SLEEPYPODS_NAMESPACE` | required | The cluster and namespace this control plane materializes into. |
| `SLEEPYPODS_CONTROL_PLANE_LISTEN_ADDR` | required | Proxy and sidecar services. Workloads reach this listener. |
| `SLEEPYPODS_CONTROL_PLANE_OPERATOR_LISTEN_ADDR` | required | Operator service. Keep it on a network Pods have no route to. |
| `SLEEPYPODS_OPERATOR_GRPC_WEB_LISTEN_ADDR` | off | gRPC-Web for the operator's unary RPCs, over the control plane's TLS identity when TLS is configured. |
| `SLEEPYPODS_OPERATOR_GRPC_WEB_ALLOWED_ORIGINS` | empty | Comma-separated browser origins the gRPC-Web listener serves. |
| `SLEEPYPODS_CONTROL_PLANE_AUTH_MODE` | required | `static-bearer-token`, with distinct `SLEEPYPODS_CONTROL_PLANE_OPERATOR_TOKEN`, `_PROXY_TOKEN` and `_SIDECAR_TOKEN`; or `no-auth` for local tests. |
| `SLEEPYPODS_CONTROL_PLANE_TLS_CERT_FILE`, `_KEY_FILE` | off | Native platform TLS. Certificate RPCs require it. |
| `SLEEPYPODS_CERTIFICATE_SEALING_KEYS_FILE` | — | Key ring that encrypts certificate private keys in Postgres. Back it up apart from the database. Startup fails when a key in use is missing. |
| `SLEEPYPODS_OPERATION_TIMEOUT_MS` | 600000 | Deadline for a wake. An expired wake fails and queues cleanup. |
| `SLEEPYPODS_RECONCILER_WAKE_LIMIT`, `_CLEANUP_LIMIT` | 256, 64 | Wakes and cleanups one replica drives at once. |
| `SLEEPYPODS_CONTROL_PLANE_SUBSCRIPTION_LIFETIME_MS` | 60000 | Proxy subscription streams end in order after this, and the proxy registers its hosts again on a new stream; at most 600000. |
| `SLEEPYPODS_CONTROL_PLANE_POSITIVE_ROUTE_CACHE_TTL_MS` | 90000 | How long a proxy serves a host's rule set with no word from the control plane; at most 900000, and at least the subscription lifetime plus 10000. |
| `SLEEPYPODS_FRONTLINE_LISTEN_ADDR` | required | Frontline's HTTP listener. |
| `SLEEPYPODS_CONTROL_PLANE_ENDPOINT` | required | The control plane, as Frontline reaches it. |
| `SLEEPYPODS_FRONTLINE_TLS_TERMINATION_LISTEN_ADDR` | off | TLS termination with certificates from the control plane. |
| `SLEEPYPODS_FRONTLINE_TLS_PASSTHROUGH_LISTEN_ADDR` | off | TLS passthrough by SNI. |
| `SLEEPYPODS_ROUTE_CACHE_CAPACITY` | 1024 | Hosts with routes Frontline caches, and as many hosts without. |
| `SLEEPYPODS_FRONTLINE_ROUTE_TIMEOUT_MS` | 130000 | How long a cold request waits for its instance. Added to the larger of the setup and upstream header timeouts, it must stay within 190 s. |
| `SLEEPYPODS_FRONTLINE_WAKE_INSTANCE_TIMEOUT_MS` | 5000 | Deadline for one wake RPC. |
| `SLEEPYPODS_PROXY_KEEPALIVE_IDLE_TIMEOUT_MS` | 90000 | How long an idle HTTP/1.1 connection to Frontline or the sidecar waits for its next request. |
| `SLEEPYPODS_DRAIN_GRACE_TIMEOUT_MS` | 30000 | How long Frontline drains open connections on shutdown. |
| `SLEEPYPODS_{CONTROL_PLANE,FRONTLINE,SIDECAR}_METRICS_LISTEN_ADDR` | off | Prometheus `/metrics` for each binary. |

The control plane renders each sidecar's configuration into its Pod. Each workload class sets its own sleep policy: `idle_timeout_ms`, `idle_retry_backoff_ms`, `drain_grace_timeout_ms`, and optional bounds for a per-instance idle-timeout override. The [operator guide](docs/operator-guide.md#installation-and-configuration) lists every variable, the admission limits and the Kubernetes permissions the control plane needs.

## Compared with Knative Serving

| | SleepyPods | Knative Serving |
|---|---|---|
| Idle workload | Deleted, with its Service, PV and PVC | Deployment scaled to zero; its objects stay in the cluster |
| Source of truth | Postgres, written through the control-plane API | Kubernetes custom resources |
| Workload | One-replica Deployment or StatefulSet per instance | Deployment per Revision |
| Scaling | Zero or one Pod per instance | Zero to many Pods, autoscaled on concurrency, RPS or CPU |
| Cold request | Frontline holds it until the instance is Ready, up to 130 s | The activator buffers it until a Pod is ready |
| Protocols | HTTP/1.1, HTTP/2, h2c, gRPC and WebSocket; TLS termination; TLS passthrough by SNI for any protocol | HTTP/1.1, HTTP/2, gRPC and WebSocket on one container port |
| Volumes | Static PV and PVC per instance, rendered on wake and deleted on sleep | PVCs behind a feature flag |
| Tenants | Instances of one immutable class version, each with its own values | One Service manifest per workload |
| Certificates | Published through the API, encrypted in Postgres, cached in Frontline | Issued through cert-manager |

## Documentation

- [Operator guide](docs/operator-guide.md): the resource model, the API, certificates, configuration, upgrades and limits.
- [Operator runbook](docs/operator-runbook.md): metrics, structured logs and diagnosis.
- [Production north star](docs/production-north-star.md): the architecture, its principles and the instance state machine.
- [Proxy protocol contract](docs/proxy-protocol-contract.md): how Frontline and the sidecar handle each protocol, Pod-first connects, activation and idle sleep.
- [Projection safety](docs/projection-safety.md): conditional Kubernetes writes, inert creates and automatic recovery.
- [Postgres store contract](docs/postgres-store-contract.md): route resolution, lifecycle transactions, lease fencing and ordered change notifications.
- [Proxy hot-path budgets](docs/proxy-hot-path-budgets.md): benchmarks, load smokes and their regression thresholds.
- [Contributor and agent guide](docs/contributor-guide.md): the repo map, invariants and the gate each kind of change needs.
- The [architecture review plan](docs/architecture-review-plan.md) records the current work and its measurements. The [improvement plan](docs/improvement-plan.md) covers the preceding release.
- [Codebase review and remediation plan](docs/review-remediation-plan.md), [development plan](docs/development-plan.md) and [dynamic certificate delivery plan](docs/dynamic-certificates-plan.md): earlier milestone history.
- [Integration evidence](https://github.com/danthegoodman1/sleepypods/blob/1a472fd/docs/review-evidence/final-integration/README.md): the original validation's deployed gates, measurements and limits, with logs, at `1a472fd`.

## Development

```console
cargo test --workspace                                   # unit, transport and lifecycle tests
./scripts/test-postgres-store.sh                         # store conformance against a disposable PostgreSQL 17
./scripts/test-kind-e2e-stateless.sh                     # one of the scripts/test-kind-e2e-*.sh gates
./scripts/soak-kind-full-wake-sleep.sh                   # repeated wake/sleep cycles, then a leaked-object check
SLEEPYPODS_FRONTLINE_LOAD_SMOKE_STRICT_BUDGETS=1 ./scripts/smoke-frontline-load.sh   # Frontline against direct connections
./scripts/smoke-sidecar-load.sh                          # the sidecar's HTTP path; smoke-sidecar-tcp-load.sh for TCP
cargo bench -p frontline --bench route_lookup            # warm route-cache lookups
./scripts/check-criterion-regressions.py                 # warn at 15% slower, fail at 25%
./scripts/test-dependency-boundaries.py                  # keep Frontline and the sidecar free of control-plane and Kubernetes crates
```

| Path | Contents |
|---|---|
| `crates/control-plane/` | the operator, proxy and sidecar APIs, the Postgres store, manifest rendering, the Kubernetes materializer and the wake, sleep and delete state machines |
| `crates/frontline/` | the host-keyed route cache, the subscription stream, wake coordination and parked requests, Pod-first forwarding, HTTP-01, the certificate cache and the HTTP, TLS and SNI listeners |
| `crates/sidecar/` | the workload-local HTTP and TCP proxy, the instance claim check, idle detection and `ReportIdle` |
| `crates/proxy-core/` | shared proxy primitives: the accept loop, ClientHello and SNI parsing, the Pod route and its instance claim, accounting, drain, timeouts and hot-path benchmarks |
| `crates/sleepypods-api/` | the protobuf, generated clients and services, shared ID and value types, routing and certificate contracts, and transport authentication |
| `crates/sleepypods-certificate/` | certificate, key, chain and hostname validation shared by publication and Frontline |
| `crates/sleepypods-observability/` | metric and event vocabulary, the process-wide recorder and the Prometheus exporter |
| `scripts/` | kind gates, soaks, production-image load smokes and benchmark regression checks |
| `docs/` | operator and contributor docs, contracts and plans |

CI runs rustfmt, clippy with warnings as errors, the workspace tests, the dependency-boundary check and the full PostgreSQL store suite against Postgres 17 on the pinned toolchain, on every push and pull request. A second job builds the production images and runs the stateless and routing kind gates.
