# One EngineGroup per LeaderWorkerSet

## Summary

Run one IRO Deployment in each serving namespace. Its elected manager creates one `EngineGroup` for each
enrolled LeaderWorkerSet (LWS). Each replica has its own recovery state inside that object. If a worker
fails in decode replica D0, IRO can shrink D0 and serve on its survivors while LWS replaces the worker.
Adding the replacement interrupts D0 again. By default IRO waits for a verified peer before taking
that second interruption.

**Status.** The [experimental implementation][draft] exercises this proposal with a patched engine
and routing gates. Start in Observe. The [qualification checks](#qualification-and-rollout) cover
the conditions for enabling recovery.

![One manager watches two LWS resources. The decode EngineGroup tracks both D0 and D1.](../figures/lws-enginegroups.svg)

## Motivation

A single LWS can run several independent copies of an engine. The autoscaler changes how many copies
should run. A worker failure changes which members of one copy can serve. Those changes can overlap.

**Goals.** Keep the workload controllers in charge of replica count, expose service during repair
and let a new manager [resume a provable action][restart] or [hold a disputed one][budgets].

**Non-goals.** This proposal covers LWS only. It leaves model placement, autoscaling and reconstruction
after leader loss to the workload owner. It cannot guarantee that requests in flight survive a fault.

## Proposal

A cluster administrator installs the namespaced `EngineGroup` CRD once. Each namespace has a ServiceAccount,
a Role and a leader-election Lease. The manager reads workload objects and Pods, maintains EngineGroups
and emits Events. The observation Role has read-only Pod access. The live Role adds Pod patch and
`create` on `pods/eviction`. Restrict enrollment and checkpoint writes to trusted principals. A namespaced
Role alone cannot restrict Pod patches to the members of an enrolled workload.

### Enrollment and settings

An operator opts a DisaggregatedSet into recovery by annotating it. IRO finds child LWS resources by
owner reference and UID, then reads each role. For a standalone LWS, put the annotations on the LWS
and add `iro.llm-d.ai/role: decode`. The model name selects the target for generation probes.

```yaml
metadata:
  annotations:
    iro.llm-d.ai/mode: Recover
    iro.llm-d.ai/model: deepseek
```

`Observe` reports engine observations. `Recover` enables actions on eligible decode replicas when live
recovery is enabled on the manager. Prefill stays in `Observe`. The namespace ConfigMap supplies shared
settings. Enrollment follows the workload, so a rollout needs no edit to this ConfigMap.

The owner annotation `iro.llm-d.ai/allow-single-replica-drain: "true"` permits a planned
gap only on a settled single-replica workload outside rollout. The default is false. An invalid
value blocks planned growth. Recheck it before closing. Removing permission cannot undo a close.

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: iro-config
data:
  routeProofTTL: "60s"
  confirmWindow: "2s"
  observationInterval: "3s"
  progressInterval: "500ms"
  maxConcurrentGrowthPerSet: "1"
```

### The EngineGroup API

IRO creates the object with the name and namespace of the LWS and sets the LWS as its controller owner.
The immutable spec binds both UIDs and the role. For standalone LWS resources, both references name
the LWS. The elected reconciler owns recovery decisions in `/status`. If it misses proof of exit,
a trusted status writer may record independently verified isolation of the original Pod UIDs
in `retirement.isolatedPodUIDs`. A missing Pod alone cannot establish isolation.

This excerpt shows D0 after IRO confirms the loss of rank 3 and saves the drain. D1 still serves.
The example abbreviates IDs and omits the roster and conditions.

```yaml
apiVersion: iro.llm-d.ai/v1alpha1
kind: EngineGroup
metadata:
  name: ds-decode
  namespace: serving
spec:
  setRef: {name: deepseek, uid: s1}
  lwsRef: {name: ds-decode, uid: l1}
  role: decode
status:
  mode: Recover
  observedReplicas: 2
  availableReplicas: 1
  replicas:
    - leaderPodUID: pod-a7
      leaderPodName: ds-decode-0
      groupIndex: 0
      groupKey: d0
      revision: r1
      size: 4
      faulted: [3]
      pendingAction:
        kind: Drain
        id: drain-a
        removing: 3
        startedAt: "2026-12-01T10:00:00.000000Z"
        deadline: "2026-12-01T10:03:00.000000Z"
```

`status.replicas` is keyed by `leaderPodUID`. A replacement leader gets a new entry even if its name
and index match an old one. A replacement worker rejoins the same leader's entry. Retiring entries keep
their commands and claims but contribute zero to the active counts.

| Condition | When true | When evidence is incomplete |
| --- | --- | --- |
| `Available` | At least one active replica has a current verified route | Unknown if none qualify and any route is unverified |
| `FullCapacity` | Every desired replica serves at full membership on the settled revision | Withhold during scaling, rollout or stale verification |
| `Blocked` | At least one replica needs intervention or is waiting on a prerequisite | Report a reason on that replica |

A replica waiting for a replacement can be available and blocked. At settled zero, both service
conditions are false with reason `ScaledToZero`. In Observe, service is unknown. Full membership
does not measure throughput.

**Recovery checkpoint.** Each replica records `membershipEpoch` and `rosterDigest`.
The pending action binds the expected epoch and target digest to the participating slots.
`incidentDeadline` and `attemptsRemaining` survive step renewal. The verified `routeID`
has a proof interval from `routeProof.startedAt` to `routeProof.expiresAt`. An EngineGroup's
own generation does not track owner or annotation changes. Re-read enrollment and settings
before each effect. Keep raw samples and timing histories out of status.

### Manual and automatic scaling

A user or HorizontalPodAutoscaler changes `DisaggregatedSetRoleScaler/scale` for an externally scaled
role. Its workload controllers reconcile the LWS and Pods. For a standalone LWS, the LWS is the scale target.
IRO never changes the desired replica count or the number of Pods per replica.

| Settled state of ds-decode | LWS replicas | Pods | EngineGroups | Active status entries |
| --- | ---: | ---: | ---: | ---: |
| Initial | 2 | 8 | 1 | 2 |
| Manual scale-up | 4 | 16 | 1 | 4 |
| Autoscaler scale-down | 1 | 4 | 1 | 1 |
| Manual stop | 0 | 0 | 1 | 0 |

Scaling to zero preserves the EngineGroup UID. Continue retirement checks until no command, participant
or claim remains. When a rollout creates a second LWS, each revision owns its own EngineGroup.
The set UID scopes the growth limit across both revisions.

## Design details

### A worker dies while another replica serves

D0 and D1 each have four data-parallel ranks, one per Pod. Use LWS `restartPolicy: None` and
`startupPolicy: LeaderCreated`. Each new Pod starts with its gate closed and a launcher that waits
for admission. D1 has enough spare capacity for this example. In-flight requests can fail at the fault.

![D0 serves on three ranks between two drains. Growth waits for D1.](../figures/lws-drains.svg)

Rank 3 keeps its slot number throughout recovery. Only the replacement's identity changes.

| Evidence from D0 | Next action | Ordinary traffic to D0 |
| --- | --- | --- |
| Rank 3 confirmed terminal | Save the drain, withdraw the route and wait for idle | Stops as each gate closes |
| Survivors idle | Pause the ranks that need it, then shrink | Closed |
| Survivors commit the new roster | Verify direct generation and the private route, then publish | Three ranks after promotion |
| Reduced service verified again | Request eviction of the excluded Pod with UID and version preconditions | Three ranks while LWS replaces it |
| Standby qualified and D1 verified | Reserve growth, drain D0 and prepare the join | Closed during the second drain |
| Four ranks commit the same roster | Repeat verification, publish and release the claim | Four ranks after promotion |

[example lws-worker-loss]: ../scenarios/lws-worker-loss.json

The vLLM adapter uses `/v1/fault_tolerance/status` and `/health` for observations and
`/v1/fault_tolerance/apply` for commands. LWS owns Pod creation. IRO submits a
[policy/v1 eviction][eviction] only for the excluded worker after checking the owner chain,
terminal identity, closed gate and reduced service again. On a disruption budget refusal, keep serving
and retry with backoff. Never fall back to a direct delete. A new Pod in the slot ends the old request.
A disruption budget protects evictions. IRO must separately enforce its limit on planned gate closures.

### What the manager can decide

1. **Discover.** Watches on the LWS, Pods, EngineGroup, optional parent and `iro-config` enqueue the
   LWS name. Verify the parent UID and declared role, the leader's controller chain and each worker's
   owning StatefulSet and leader UID. Labels locate candidates. A conflicting binding blocks adoption.
2. **Confirm.** Read the same Pod UID, container and engine instance as terminal twice. Start the
   confirmation window when the first terminal read **finishes**. Start the second read after that
   window. An intervening unknown, identity change or manager restart resets confirmation. A timeout,
   failed generation or missing Pod alone cannot authorize shrink.
3. **Plan.** A pure function takes the checkpoint, observations, settings, time and a proposed ID.
   It returns at most one next action per replica. Keep engine-specific diagnosis in the driver
   and Pod operations in the workload adapter. Conditions and Events describe the result.
4. **Commit.** Save intent and participants before any effect. Combine changed rows into one
   `resourceVersion`-conditional status write. Discard proposed dispatches on conflict. On a lost
   response, read back the checkpoint. Revalidate live ownership, enrollment, settings, rollout,
   identities and the committed version before acting. Stop dispatch on loss of leadership.

For a new LWS, bootstrap only a complete set of closed, compatible launchers. An existing engine must
prove its full initial membership and absence of outstanding commands before adoption.
Treat a missing checkpoint for a running replica as disputed unless the engine proves a pristine bootstrap.
Close admission until the owner recovers the authoritative checkpoint or reconstructs the replica.
Healthy processes alone cannot establish that an excluded slot is safe.

### How a command survives takeover

The elected manager serializes intent. [Leader election][election] cannot recall an in-flight call.
The recipient must check the intended process and membership at the instant it applies the effect.

| Durable fact | Decision after restart |
| --- | --- |
| Leader UID, revision, admitted roster, excluded worker and membership epoch | Reject an old command addressed to a new process or a changed roster |
| Pending ID, operation, input epoch, exact recipients, target roster and deadline | Look up this operation on each recipient |
| Dispatch authorization and receipts | Distinguish an unsent intent from a possibly delivered command |
| Route, drain and growth claim | Resume only the matching change and keep its disruption charged |

The receiver records the ID and immutable arguments before mutation. An identical request returns
its receipt. A different payload under that ID or a stale input epoch cannot mutate the engine.
Check the epoch again when queued work executes. Fence unresolved earlier commands before advancing
the epoch. Retain receipts through takeover or expose an explicit unknown result after state loss.

- **Pause.** Pause only healthy survivors. A rank already parked by fault cleanup can skip Pause.
  If a Pause was issued, require its completion or cancellation barrier before shrinking. A delayed
  Pause must be unable to park the restored roster.
- **Resize.** HTTP acceptance records delivery only. During growth, every survivor must report that
  it has prepared the same join before the launcher may start the pinned standby once. Preparation
  must finish without waiting for the new process. Commit only
  when every target member, including the joiner, reports the same new epoch and exact roster.
- **Uncertain delivery.** A crash after saving `issued` can occur before the first send or halfway
  through fan-out. Retry the identical ID only for a recipient that proves absence and supports
  durable deduplication, after fresh authorization. Otherwise poll receipts. Never infer absence
  from an empty last-command field. A failed or disputed resize keeps the route closed.

Each disruption starts with eight attempts and an absolute deadline of `actionTimeout + growthTimeout`.
Persist the remaining budget across retries and elections. Verified service ends the disruption.
Short request timeouts can trigger another read within that budget. Exhaustion stops new effects,
reports the stalled stage and preserves the original ID and claim. Continue checking for late evidence
and allow exact protective withdrawals. An operator can resume after resolving the original operation
or isolating the old execution. Elapsed time alone never releases a disputed claim.

### When a route can serve

The [llm-d endpoint picker][epp] selects eligible endpoints. Each decode gate also checks admission
locally so a stale picker cannot reopen a closed route. The gate sits ahead of the disaggregated
serving sidecar and counts a request through its final streamed token or cancellation.

| Stage | Required evidence | Normal requests |
| --- | --- | --- |
| Closing | Withdraw advertised ports and write the exact closed stamp to each original gate | May arrive until acknowledged |
| Closed | Gates acknowledge the stamp and reject new work | Rejected |
| Drained | Each gate reports the same boot ID, unchanged admission count and zero in flight on both sides of the engine idle check | Rejected |
| Probe only | Each admitted member passes direct generation, then a private pinned completion | Rejected |
| Published | Commit promotion, open matching gates and advertise eligible ports | Allowed per promoted gate |

A Pod annotation records a request. Wait for the gate to acknowledge it. A restart or a request
that starts and finishes between idle samples invalidates drain proof. Upgrade gates to report
`admissions` before upgrading the manager. On withdrawal, keep checking unreachable gates until they acknowledge closure or
the original execution is isolated. Never patch a successor. Release a successful growth claim only
after the published path passes a fresh routed check.

An ordinary request refused before forwarding receives HTTP 503 with `X-Iro-Admission: rejected`.
The gate strips this marker from upstream responses. On a trusted path, a client can try a different
verified replica once on that explicit refusal. Never replay a partial stream or an ambiguous failure.

The private picker path must reach a probe-only endpoint without adding it to the public candidate
set. Authenticate probes at the gate. Pin only decode, require the expected Pod UID and route ID,
and check the completion and finish reason. Apply the [same revision policy][revision] to prefill and
decode. A candidate can be tested privately before Pod readiness. Keep the public readiness check
closed until promotion. Require a compatible prefill path for a disaggregated probe.
If private selection cannot be isolated, leave automatic publication disabled. Gates promote individually.
A failed promotion withdraws the exact offer, including any gates already open.

Refresh proof on a staggered schedule. Bind it to the LWS and leader UIDs, revision, model,
membership epoch, exact instances and route. Publish the observation time and expiry so readers can
recognize stale status even when IRO stops. A failed check, foreign command, changed binding or
expiry removes peer eligibility immediately. Reprove after takeover. A shared gateway failure
makes progress unknown and suspends planned drains. It cannot by itself justify shrinking a replica
or closing every working route. Use an operator-defined freshness budget measured from probe start.
Refresh before expiry, allowing for the full probe deadline and scheduling delay. If the budget
cannot accommodate both, reject the live profile.

### When to grow

Keep D0 open on three ranks until the launcher verifies the replacement's identity, model, device
layout and transport compatibility with its peers. An idle launcher proves only that the process
has not started. Repeat the check before disruption. If the standby changes before a command can
have escaped, abandon the join and reverify the reduced roster before reopening any closed gate.

1. Save a pending claim without closing traffic. Allow one planned drain per LWS. Read a consistent,
   uncached list of EngineGroups in the namespace and count every pending, admitted and retiring
   claim for the set UID, including this one. If over budget, admitted claims keep their slots.
   Excess pending claimants yield in descending EngineGroup UID order. Relist before admission.
2. Commit admission and drain intent together, conditional on the claimant's version. Recheck
   the budget and live workload before the first close. A lower limit stops new admissions.
   Emergency shrink of an already failed replica can proceed while a sibling grows.
3. Unless the single-replica exception applies, require a distinct active, unclaimed peer on
   the same LWS with recent routed progress and
   no unresolved membership change. Recheck that peer after the authorization write, immediately
   before the first close. A known failed pin or conflicting command disqualifies it even if
   health is green. With no peer, report `WaitingForServingPeer`. Release only an unused claim.
   If a close might still arrive, keep the claim and resolve its original stamp before proceeding.

**Scale protection.** An externally scaled role requires a matching HorizontalPodAutoscaler (HPA)
and a role scaler that still targets the observed count. The HPA minimum must retain the draining
replica and its peer. For example, with ordinals 0 and 1, a minimum of one could remove D1 during
D0's drain. Hash groups require a floor covering the entire LWS. If protection is missing, report
`WaitingForScaleProtection` and keep serving at reduced capacity. Keep the floor stable through
the drain and size the remaining replicas for the load. A peer can still fail.

### Lifecycle and resource limits

| Change | Required behavior |
| --- | --- |
| Scale or roll out | Keep watching and withdrawing unsafe routes. Defer new mutations on unstable bindings. Require the parent and LWS to have observed their generations. |
| Standalone rolling update | With zero surge, allow bootstrap of a leader matching the observed StatefulSet update revision and LWS template so readiness can advance the rollout. |
| Observe or missing settings | Stop forward work. Preserve outstanding commands. Retract a provisional offer by its exact ID. Observation does not undo an issued operation. |
| Leader or second member lost | Isolate the original route. Preserve disputed commands and request workload reconstruction. |
| Unenroll or delete | Stop new work, withdraw owned routes and retire each checkpoint. Keep the manager and its cleanup permissions until retirement completes. |

Create the EngineGroup with its retirement finalizer and a nonblocking LWS controller reference.
[Garbage collection][gc] can start before workers disappear. Direct EngineGroup deletion while the LWS
is live must enter the same cleanup path. Notify the owner before teardown and report any identities
still blocking it. Remove the finalizer only after route withdrawal and settlement or isolation of
all original participants, including joining workers. After [force deletion][force], require independent
isolation evidence. Keep a same-name replacement LWS waiting until the old binding retires.
Never clear a finalizer merely to admit the new owner.

**Bound the checkpoint.** Validate field lengths and reserve space for each replica's largest reachable
transition, including pending and retiring state, before admitting it. Set the byte budget below the
tested storage limit with room for metadata and an overflow condition. Report excess replicas as
unmanaged and keep their gates closed. Continue existing repairs. Never evict unresolved records to fit.
For workloads beyond that envelope, split authoritative checkpoints by leader UID and keep the LWS
summary separate. That extension needs its own conditional growth reservation.

**Bound observation work.** Keep one writer per LWS and a due time per replica. Use the fast interval
only for due recovery work. Stagger healthy checks. Give confirmations and withdrawals reserved
capacity in a bounded pool. Run independent pins concurrently within each proof barrier. Requeue at
the earliest due time with `RequeueAfter`. A timer starts after a pass and provides no latency guarantee.
Limit each turn and rotate unfinished jobs. Keep skipped checkpoints and reject stale results.
Track queue age, oldest proof, claim age and drain duration.

### Qualification and rollout

Start in Observe. Use one recovery writer per workload. Before moving from the
[journal-based controller](../components/journal.md), settle outstanding actions and stop its writer.
Keep unsupported engines in Observe. Gate live recovery on the following tests.

| Inject | Require |
| --- | --- |
| Slow first terminal reply, unknown sample, then turnover | Two independent readings across the full window for the same instance |
| Lost status reply, partial fan-out, delayed Pause, incompatible standby | No duplicate effect, stale pause or admission without preparation |
| Failed last pin, delayed gate projection, gate restart mid-drain | No public request before promotion and no resize on stale drain proof |
| Failed peer during authorization, HPA scale-in after first close | No stale first close. Measure any later gap and preserve the claim |
| Zero replicas, deletion, orphaned worker, same-name replacement | No inherited command. Test admission, RBAC and garbage collection on one control plane |
| Slow large LWS beside a small failing one, near-limit status | Timely confirmation and withdrawal, bounded writes and visible overload |

Repeat under streaming load above and below one survivor's capacity. Measure successful tokens per second,
tail time to first token, failed streams, time to reduced service and sustained full throughput.
Count ordinary client attempts separately from direct and pinned probes.

## Alternatives

| Choice | Trade-off |
| --- | --- |
| User-created EngineGroups and a separate journal, as in [PR #139](https://github.com/llm-d-incubation/llm-d-resiliency/pull/139) | A user can select the workload and engine plugins for each group. Following LWS ownership lets IRO track new revisions automatically and keep the recovery decision in status. |
| One EngineGroup per replica | Each write is smaller and independent. Scaling creates and retires objects, and readers must aggregate them. With one object per LWS the status grows with replica count and a conflict retries the entire update. |
| A dedicated engine observer that emits Events | Push notifications can reduce detection latency. Periodic engine reads are still needed to recover missed changes. One reconciler can perform those reads on a timer and on watch events. |

[restart]: https://github.com/llm-d-incubation/llm-d-resiliency/issues/105
[budgets]: https://github.com/llm-d-incubation/llm-d-resiliency/issues/107
[draft]: https://github.com/llm-d-incubation/llm-d-resiliency/pull/144
[election]: https://pkg.go.dev/k8s.io/client-go/tools/leaderelection
[eviction]: https://kubernetes.io/docs/concepts/scheduling-eviction/api-eviction/
[epp]: https://llm-d.ai/docs/architecture/router/epp
[revision]: https://lws.sigs.k8s.io/docs/concepts/disaggregatedset/llm-d-integration/
[gc]: https://kubernetes.io/docs/concepts/architecture/garbage-collection/
[force]: https://kubernetes.io/docs/concepts/workloads/pods/pod-termination/
