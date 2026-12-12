# SleepyPods architecture and reliability plan

Reviewed [main at 631827d](https://github.com/danthegoodman1/sleepypods/commit/631827d747245978669716029755ea0ef602f930) on 2026-12-12. Its tree matches `improvement-plan` at `5ff3d4c`.

## Overarching Goal

Keep each request, Kubernetes mutation and operator action tied to the instance and workload it was intended for, even when names and addresses are reused. Preserve first-request delivery through short outages and keep the cost of creating many routes predictable.

Phase numbers reflect impact. The implementation started with the independent activation change and grouped the schema and wire changes for a coordinated release.

| Priority | Phases | Evidence driving the decision |
| --- | --- | --- |
| Protect tenant boundaries | 1–3 | Another app received the request. A new owner lost its reservation. A scale-up patch named a replacement workload. |
| Keep lifecycle promises | 4–5 | An expired wake succeeded. Continuous signals delayed deletion. A stream interruption dropped 36 of 100 parked requests. |
| Make provisioning predictable | 6–7 | Accepted keys failed at wake. A 256-route instance used 771 database round trips. |

## Implementation results

The [creation benchmark](../crates/control-plane/tests/postgres_store/round_trips.rs)
uses one warmed session and a local PostgreSQL 17 relay with 1 ms of added
latency per round trip. Each row reports the median of five paired runs of
the same test before and after batching, with [PR #21](https://github.com/danthegoodman1/sleepypods/pull/21)
as the comparison point. The test enforces a trip budget and checks response order. Timings are diagnostic.

| Exact routes | Earlier trips | Batched trips | Earlier time | Batched time |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 6 | 6 | 10.37 ms | 10.30 ms |
| 16 | 51 | 6 | 70.32 ms | 11.09 ms |
| 256 | 771 | 6 | 1,070.60 ms | 20.00 ms |

A one-route writer on a separate direct connection and suffix started
100 ms into the 256-route run. Its median end-to-end time fell from
973.38 to 6.55 ms. All five batched creates finished before the second
writer started, so it spent no time waiting for the first writer's lock.
The second-writer timings include all database work and connection setup.
These local measurements depend on machine load and network latency.

Activation also saves one Kubernetes GET per created workload. Recovery
delivered all 100 parked requests in the stream-loss reproduction and
the paused-clock push test released its waiter in under 10 ms. The main
new cost is one confirmation round trip per new managed Service connection.
See the [deployment requirements](operator-guide.md#store-schema-and-lifecycle-apis).

The [Frontline image smoke](../scripts/smoke-frontline-load.sh) ran against
main and this stack in five alternating pairs with eight workers, 1,000
requests per HTTP or gRPC mode, 250 WebSocket sessions of 256 KiB, and one
fake-control-plane cold request per run. Each column shows a median. These
runs used the ordinary smoke thresholds on a local machine during kind tests.

| Path | Main requests/s | Stack requests/s | Main p99 | Stack p99 |
| --- | ---: | ---: | ---: | ---: |
| HTTP/1.1 | 19,629 | 19,138 | 0.845 ms | 0.864 ms |
| h2c gRPC-shaped | 24,058 | 24,097 | 0.513 ms | 0.487 ms |
| TLS h2 gRPC-shaped | 21,173 | 21,269 | 0.597 ms | 0.619 ms |
| Generated gRPC | 10,656 | 10,527 | 1.485 ms | 1.494 ms |
| WebSocket sessions | 1,511 | 1,501 | 5.999 ms | 6.425 ms |

Both builds had zero failed requests and zero extra warm-cache subscriptions.
The median fake cold request took 1.002 ms on main and 1.105 ms with the
stack. Each used one wake and one backend request. The stack gives the cold
target a separate connection pool. Neither build met the stricter 0.75
direct-throughput target for the two gRPC-shaped modes on this host. Their
ratios were 0.650 and 0.571 on main and 0.678 and 0.575 on the stack.
See the [release thresholds](proxy-hot-path-budgets.md#production-image-load-budget-gates).

## Implementation Principles

- Keep the three services. Frontline can route locally while Postgres owns lifecycle transitions and the sidecar observes active work. Pass existing identities across these boundaries so each component can validate the action it takes.
- Distinguish the workload's stable projection generation from the instance revision that changes on lifecycle transitions. Reuse those identities across boundaries. Reject missing or stale preconditions before doing work.
- Keep the [projection safety guarantees](projection-safety.md), including zero-replica creation, conditional writes and reservation retention until proven absence or an audited override. Preserve bounded admission, no request replay and zero warm route RPCs.
- Coordinate wire changes across the three binaries. Bundle baseline schema changes into one release under the [existing empty-database upgrade policy](operator-guide.md#store-schema-and-lifecycle-apis). Settle old writers and retire old proxies, caches and sidecars before reusing identities. Document any new API limits and reject incompatible clients explicitly.

## Testing Strategy

- On a clean export of main, the workspace run reported 1,022 passed and 22 ignored. The separate [Postgres gate](../scripts/test-postgres-store.sh) ran all 46 tests successfully against Postgres 17. These counts overlap. The original findings came from temporary tests in an isolated source copy. Line links point to the reviewed revision. The ledgers record the subsequent implementation and deployed checks.
- Turn each reproduction into a failing regression in the named harness before changing behavior. Use paused Tokio time for scheduling, two real database sessions for races and loopback listeners for byte delivery. Record passing test names and artifacts in each ledger as work lands.
- Rerun the workspace and affected integration gates per phase. For protocol changes run the production-image gates and compare [proxy budgets](proxy-hot-path-budgets.md). For store changes run the complete Postgres inventory, including replay, lock order and round-trip tests.

## Phase 1 — Verify the workload on every managed connection

**Goal**

A stale route may fail within its setup budget. It must never deliver client bytes to a different instance or a later projection of the same ID.

**Finding**

[Service resolution](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/control-plane/src/kube_materializer.rs#L583) records a ClusterIP or DNS name. The 90-second default route TTL can outlast that Service. [Frontline](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/frontline/src/forward.rs#L154) only builds a Pod route when a Pod address is present. The [claim](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/proxy-core/src/pod_route.rs#L134) checks the instance ID alone, and the [Service fallback](proxy-protocol-contract.md#pod-address-first) skips it. With A's Pod refusing connections and A's cached Service address pointed at B's loopback sidecar, **B served A's HTTP/1.1, HTTP/2 and WebSocket requests**. Code inspection showed that [SNI passthrough](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/frontline/src/tls.rs#L159) also sends the ClientHello directly to the Service.

**Scope**

- Carry one managed backend value from the [route snapshot](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/control-plane/src/postgres/route_ops.rs#L86) and wake reply through [ReadyBackend](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/frontline/src/wake.rs#L41). Require instance ID, projection generation, Running revision and Service address. Only the Pod address is optional. Key the connection pool and failed-Pod cache by identity and revision. Confine any URI encoding needed by the pool to the connector.
- Have the managed sidecar report its own ID and rendered projection generation in a versioned handshake. Verify both on new Pod and Service connections before forwarding client bytes. Share this logic across HTTP, WebSocket and passthrough. Consume the handshake at the TCP sidecar and preserve raw TCP on a separate listener if needed. Reject unknown versions without a plaintext retry. This check assumes trusted sidecars and does not authenticate arbitrary peers.
- Retire the [caller-supplied backend generation floor](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/sleepypods-api/proto/sleepypods/controlplane/v1/control_plane.proto#L112). [Frontline omits it](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/frontline/src/control_plane.rs#L67), but the proxy API accepted `i64::MAX` and the next normal [revive](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/control-plane/src/postgres/lifecycle_ops.rs#L322) failed with bigint overflow. Use the Running revision for freshness, including deferred wakes and revivals. Keep the projection stable through revival. Version this change, reserve retired field numbers and remove the redundant allocator.

**Completion gate**

Wrong targets receive zero client bytes. If a Pod connection fails, Frontline still reaches a matching Service within the original setup budget, with at most 250 ms spent on the Pod. Preserve pool reuse, cache expiry and route reassignment behavior.

**Testing plan**

Repeat the address swap with a different ID, a newer projection of the same ID, a missing Pod and an old pooled connection. Check the maximum legacy floor, delete/recreate, deferred wake and revival during grace. Run the kind protocol, gRPC, TLS and libpq SNI gates with matching peers and mismatched versions.

### Status ledger

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Scope | 1A — One managed target | `ReadyBackend` carries required instance, projection and revision fields. `PodRoute::origin` isolates the Hyper pools by those fields and addresses. |
| Complete | Work | 1B — Verify every connection | `read_instance_claim`, `PodRoute::verify` and the [v2 wire contract](proxy-protocol-contract.md#pod-address-first) cover Pod and Service setup. Managed TCP consumes the claim before connecting to the app. |
| Complete | Work | 1C — Server-owned freshness | Reserved the legacy wake floor and ready endpoint tags. `baseline-managed-backends` removes the counter. The store contract describes coordinated deployment. |
| Complete | Test | Address reuse and lifecycle | The listener matrix rejected stale Pod, fallback and Service-only targets. The managed TCP test rejected old versions and mismatches. The 46-test Postgres gate passed with the maximum retired wake floor. |
| Complete | Gate | Isolation and successful fallback | Listener and passthrough tests verify zero client bytes on a mismatch. Deployed protocols, gRPC-Web, libpq SNI and five paired Frontline image runs passed the ordinary gates. See the load results above for the stricter thresholds. |

## Phase 2 — Bind recovery actions to the inspected owner

**Goal**

An operator can override exactly the reservation or materialization they inspected. A stale request cannot affect its successor.

**Finding**

[Force release](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/control-plane/src/postgres/materialization_ops.rs#L892) selects owners for update, then searches for the key again in a second statement. Pause after an empty first lookup, commit a new wake reserving the key on another connection, then resume. The store reported **zero owners selected, one row updated**. The new owner's key disappeared. This took one call. [Force delete](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/control-plane/src/postgres/materialization_ops.rs#L792) also accepts a reusable materialization ID without an expected generation.

**Scope**

- Return the target, instance ID, projection generation, instance revision, state and attempt from one consistent [status read](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/control-plane/src/api/server.rs#L365). Keep live Kubernetes observations explicitly best effort. Require the inspected values on [both force requests](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/sleepypods-api/proto/sleepypods/controlplane/v1/control_plane.proto#L608).
- Lock instance then materialization. Check the exact owner, state, attempt and, for key release, the full key in the write. An absent or changed owner gives a no-op or conflict. Derive the response and audit record from that same locked row, omitting raw key values. Keep force calls single-attempt.
- Limit standalone key release to stopped, parked cleanup. Refuse a live claim and prevent wake completion from restoring keys from its old copy of the inventory. Keep the operator's obligation to verify detachment and quiesce old work before either override.

**Completion gate**

Only the expected owner can lose a reservation. The affected identities, count and audit agree with the mutation. Normal cleanup still holds keys until absence is proven.

**Testing plan**

Add a pause-and-forward mode to the [Postgres relay](../crates/control-plane/tests/support/postgres_relay.rs). Repeat the empty lookup race, transfer ownership, revive or recreate between inspection and action, and lose a commit reply. Exercise valid overrides, active leases and deferred wakes.

### Status ledger

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Scope | 2A — Inspected identity | `load_materialization` returns one joined snapshot. Both RPCs require its `MaterializationGuard`, documented in the operator guide and runbook. |
| Complete | Work | 2B — Conditional recovery | `lock_inspected` locks the instance and exact projection. `audit_recovery` records its guard. Wake completion no longer accepts inventory. |
| Complete | Test | Replacement and retry races | `postgres_retry_boundaries_preserve_real_replacements` tests committed response loss followed by stale explicit retries. `postgres_force_delete_leaves_a_wakeable_instance` checks the audit columns. |
| Complete | Gate | Reservation safety | The 51-test Postgres inventory covered crash boundaries, live lease rejection, parked release, exact audit counts and stale retries after a replacement. The deployed projection drift check also held cleanup at a finalizer. |

## Phase 3 — Activate the workload returned by Kubernetes

**Goal**

Scale up only the object created by this attempt and remove one API call from a successful wake.

**Finding**

The [Kubernetes client](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/control-plane/src/kube_materializer.rs#L186) discards the create response. The [materializer](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/control-plane/src/materializer.rs#L300) reads by name and accepts any present object. A fake API returned UID `original` on POST, then a foreign owner with UID `other` on GET. The real client sent a scale-up PATCH conditioned on `other`. This simulates out-of-band replacement while the driver still owns its lease.

**Scope**

- Return the created UID through the Kubernetes client, retry wrapper and lease wrapper. Use it directly for activation after the usual lease renewal. Keep the UID-only activation condition so controller status updates can proceed.
- Missing UID, an ambiguous write or a stale precondition must return to full ownership inspection. Keep UID and resourceVersion checks for ordinary updates and deletes.

**Completion gate**

The successful workload path performs a zero-replica POST then a PATCH for its returned UID. No replacement receives a successful activation from the old create.

**Testing plan**

Cover Deployment and StatefulSet replacement, a status-only change, a lost POST reply, missing UID and lease loss before activation.

### Status ledger

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Scope | 3A — Preserve create identity | `KubernetesMaterializerClient::apply_object` returns `LiveObjectIdentity` through retry and lease wrappers. |
| Complete | Work | 3B — Conditional activation | `materializer.rs` passes the create result into activation. Absent UID and resourceVersion yield a stale result in `kube_materializer.rs`. |
| Complete | Test | Replacement and lost response | `activation_uses_the_post_response_even_if_the_name_is_reused` passed for Deployment and StatefulSet, including incomplete responses. |
| Complete | Gate | One fewer call and safe activation | Conditional client tests recorded POST then PATCH, with no GET. The deployed projection drift and StatefulSet finalizer test passed. |

## Phase 4 — Enforce wake deadlines and guarantee deletion progress

**Goal**

Decide wake success against database time and give deletion finalization regular service under sustained load.

**Findings**

- [Wake completion](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/control-plane/src/postgres/materialization_ops.rs#L449) checks the lease but omits the operation deadline. Claim Pending, set the stored deadline to database time minus 1 ms and complete under the live lease. Postgres published Running and Ready. The [local timeout](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/control-plane/src/reconciler.rs#L509) still polls work for up to 15 seconds while stopping it.
- [Deletion finalization](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/control-plane/src/reconciler.rs#L313) runs on periodic scans. A biased select places the timer after completions and signals. With a 5 ms fake claim delay and a work signal every 5 ms for 10 virtual seconds, only the startup scan finalized deletions. Two more calls followed in two quiet seconds.

**Scope**

- Follow [failure recording](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/control-plane/src/postgres/runtime_work.rs#L206). Lock instance then materialization, sample database time after both waits and guard success on the exact live lease and unexpired wake deadline. An expired wake follows Failed and Deleting with reservations intact. Lease loss leaves the decision to the next owner.
- Honor cancellation through final inspection and completion retries. Allow a dispatched mutation to settle. Keep cleanup free of a wake deadline.
- Check whether finalization is due on every successful scan path, regardless of which event woke the driver. Process bounded batches of 32 alongside wake and cleanup claims. Preserve shutdown priority and database outage backoff.

**Completion gate**

No wake authorized at or after expiry becomes Running. With a healthy store, due deletions progress on the next scan under continuous signals and job completions.

**Testing plan**

Hold each database lock across lease or deadline expiry, compare with a timely completion and lose a successful commit reply. Delay final inspection past cancellation. Run more than two deletion batches alongside healthy wakes, then repeat across a store outage.

### Status ledger

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Scope | 4A — Durable deadline | `complete_wake_reconciliation` acquires both locks before its guarded update. `postgres_completions_and_deletion_share_one_lock_order` crossed all three lock/expiry combinations. |
| Complete | Work | 4B — Stop pending steps | `reconcile_pending` uses the fenced inspector and checks cancellation on each completion attempt. |
| Complete | Work | 4C — Fair finalization | `run_until_shutdown` checks due time before each scan. `continuous_signals_cannot_starve_deletion_batches` drained 96 deletions alongside a wake. |
| Complete | Test | Expiry, shutdown and sustained load | 35 reconciler tests passed. `postgres_cleanup_retries_until_it_succeeds_and_a_failed_wake_ends` rejected late completion and verified subsequent failure cleanup. |
| Complete | Gate | Timely wake and deletion | The Postgres lock matrix and paused-clock continuous signal test passed. The fresh-driver and 30-second database outage recovery cases also passed in the 51-test inventory. |

## Phase 5 — Keep admitted requests alive through subscription churn

**Goal**

Use the existing 64 concurrent lookups and 256 waiter slots efficiently during recovery. Give a pushed answer priority over a slow refresh.

**Findings**

- Park one request on each of 100 Waking hosts in batches of ten. [Fail the stream](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/frontline/src/route.rs#L1002) and make all hosts Running before the 250 ms reconnect. [Admission](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/frontline/src/route.rs#L1192) rejected **36 already waiting requests** as saturated within 1 ms.
- Hold the [fallback refresh](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/frontline/src/route.rs#L579) and push Running at 1.51 seconds. A new request hit immediately. The parked request waited another 4.989 seconds for the refresh timeout.
- The [wire contract](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/sleepypods-api/proto/sleepypods/controlplane/v1/control_plane.proto#L168) allows reuse of an unsubscribed ID. Hold A's lookup, unsubscribe, start B with the same ID and finish A first. The [server](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/control-plane/src/api/route_subscriptions.rs#L324) emitted A's rules for B and discarded B's answer. This used an in-process gRPC client exercising the contract.

**Scope**

- Let the Frontline actor queue recovery once per host within the admitted waiter bound. Share lookups, service queued hosts fairly, discard cancelled waiters and keep each original deadline. Preserve immediate rejection for excess new work.
- Keep listening for push, failure, cancellation and timeout while refreshing. Discard superseded results. Coalesce or bound unsent messages when the stream stalls.
- Give each server registration a private identity. Check it on queued work and completion before changing state or sending a reply. Remove obsolete queue entries on unsubscribe.

**Completion gate**

All 100 admitted requests reach the correct instance before their original deadlines in the reproduction. A valid push releases parked work immediately. Unsubscribed work cannot change a later registration. All queues stay bounded.

**Testing plan**

Use 64, 65, 100 and 256 hosts, repeated stream loss, a blocked sender, cancellation, route reassignment and both lookup completion orders. Check peak concurrency, queue size, final response identity and prompt rejection of excess fresh demand.

### Status ledger

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Scope | 5A — Bounded recovery | `route.rs` queues recovery within existing waiter permits, prunes cancelled replies and drops queued subscribe/unsubscribe pairs. |
| Complete | Work | 5B — Push during refresh | `running_push_releases_a_waiter_during_a_held_refresh` verifies immediate delivery before the refresh completes. |
| Complete | Work | 5C — Subscription lifetime | `route_subscriptions.rs` checks the lookup task ID on completion and prunes unsubscribed queued IDs. |
| Complete | Test | Burst, backpressure and ID reuse | 49 route and 53 proxy transport tests passed, including 64/65/100/256 parked hosts and both ID reuse completion orders. |
| Complete | Gate | Delivery within bounds | The 64/65/100/256-host tests and 70-host shared recovery with cancellation passed. Held refresh delivered in under 10 ms of virtual time. Deployed bursts delivered 1, 10, 16 and 16 wakes, with the last two sizes capped by available kernel keys. |

## Phase 6 — Make accepted route and disk keys storable

**Goal**

Make creation and first wake agree on which inputs the platform supports, independent of how well their bytes compress.

**Finding**

Concatenate the 32-character hexadecimal MD5 values of decimal strings 1 through 128. Replace the first byte with `/` for a valid [4,096-byte path](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/sleepypods-api/src/route.rs#L12). The route index entry took 4,136 bytes against a 2,704-byte limit on the test database. As a [volume handle](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/control-plane/src/workload.rs#L74), the original string passed the operator create RPC, then the first wake returned Internal. The reservation index entry took 4,128 bytes. Both the [route index](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/control-plane/migrations/0001_baseline.sql#L58) and the [reservation index](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/control-plane/migrations/0001_baseline.sql#L166) include the full text.

**Scope**

- Preserve the published byte limits. Index fixed-width digests of the canonical [route identity](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/control-plane/src/postgres/mapping.rs#L455) and the full reservation tuple of cluster, namespace, key name and value. Use an unambiguous encoding, retain exact values and verify full equality on conflict and release. Refuse distinct colliding values safely.
- Validate default and supplied values identically. Check rendered keys during [creation](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/control-plane/src/instance.rs#L93) and wake. Set explicit byte limits for remaining directly indexed [class and binding IDs](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/sleepypods-api/src/ids.rs#L86) and reject oversize requests with InvalidArgument before writing.

**Completion gate**

Valid boundary inputs resolve and wake successfully. Invalid inputs leave no partial records. Conflicting reservations remain mutually exclusive and exact repeated creates stay idempotent.

**Testing plan**

Run the operator and store paths with compressible and incompressible values, UTF-8 byte boundaries, defaults and combined templates. Force a digest collision in a fixture and race identical reservations. Verify baseline installation and rejection of the preceding schema.

### Status ledger

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Scope | 6A — Bounded index keys | `baseline-bounded-keys` indexes SHA-256 of the route key and each reservation component. Conflicts check the full tuple. Release still checks the exact inspected owner, name and value. |
| Complete | Work | 6B — Consistent validation | Resource IDs and targets have UTF-8 byte bounds. `validate_value_text` runs on defaults, supplied values and rendered keys. `validate_values_against` checks the finished keys before insert. |
| Complete | Test | Width and collision matrix | `postgres_wide_keys_survive_operator_create_route_resolution_and_wake` and `postgres_digest_collisions_never_reuse_or_misidentify_an_owner` passed for long, competing and forced colliding inputs. The migration test rejects `baseline-managed-backends`. |
| Complete | Gate | Supported inputs survive persistence | All 48 Postgres tests passed. Oversized inputs left no instances. Exact retries returned the original binding, racing claims had one winner, and colliding keys left the owner unchanged. |

## Phase 7 — Batch route creation under one capacity check

**Goal**

Keep database round trips roughly constant as the route list grows, while retaining atomic creates and complete host rule sets.

**Finding**

[Instance creation](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/control-plane/src/postgres/instance_ops.rs#L278) loops over bindings. Each [insert](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/control-plane/src/postgres/route_ops.rs#L177) takes the same transaction-wide advisory lock and reads capacity again. Each statement also appends to the [pending change list](https://github.com/danthegoodman1/sleepypods/blob/631827d747245978669716029755ea0ef602f930/crates/control-plane/migrations/0001_baseline.sql#L303). With one warmed connection and 1 ms injected relay latency, 1, 16 and 256 distinct exact hosts took **6, 51 and 771 round trips**. The last took 2.33 s. A direct one-route create on another connection and suffix, begun 100 ms later, took 2.23 s. These are local measurements.

**Scope**

- Use one insert path for single and bundled creates. Take the capacity lock once before route inserts, bulk insert in one statement and check the final affected rule sets in a subsequent statement with a fresh snapshot. Preserve response order, exact repeat semantics and transactional outbox delivery.
- Group each affected host and wildcard suffix once. Include unbound names under nested wildcards and reuse the current count and byte accounting. Keep the single lock until measurements justify more concurrency.

**Completion gate**

Target at most ten round trips on a warmed connection for each measured bundle size. Confirm that the unrelated create finishes before the 256-route baseline would have completed, and report how long it waited for the lock. Preserve the 256-rule and 1 MiB limits under concurrent writes.

**Testing plan**

Repeat the latency experiment and record counts and elapsed times for both writers. Compare mixed wildcard and exact bundles against the reference matcher, including concurrent near-limit writes, duplicate IDs, rollback, retries and committed change delivery.

### Status ledger

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Scope | 7A — One insert per bundle | `insert_route_bindings` takes one transaction lock and uses one `unnest` insert for both creation paths. `postgres_route_creation_round_trips_stay_bounded_as_bundles_grow` also checks response order. |
| Complete | Work | 7B — Check final host loads | `check_host_rule_room` aggregates loads per binding host and protocol after the insert. `mixed_bundles_match_the_reference_for_exact_and_unbound_hosts` checks the affected sets against the Rust matcher. |
| Complete | Test | Scaling and consistency | `overlapping_bundles_share_one_limit_and_only_the_winner_reaches_the_outbox` passed with two writers, exact replay, duplicate IDs and rollback. Existing count and byte boundary tests passed. |
| Complete | Gate | Bounded trips and atomicity | Five paired runs measured 6/51/771 → 6/6/6 round trips. The median unrelated create fell from 973.38 to 6.55 ms and started after the batch committed in all five new runs. All 51 Postgres cases passed. |
