# One EngineGroup per LeaderWorkerSet

## Summary

Run one elected IRO manager per serving namespace. Each enrolled LeaderWorkerSet (LWS) owns one
`EngineGroup`. Its status holds an independent recovery checkpoint for each replica, keyed by the
leader Pod UID. If a worker in decode replica D0 stops answering, IRO investigates D0. Replica D1
keeps its own membership and recovery budget.

Kubernetes runs the Pods. The engine admits requests and coordinates recovery among its processes.
An engine plugin interprets native evidence and proposes the next action. IRO authorizes that action
and records the result. The llm-d endpoint picker (EPP) selects endpoints by advertised port and
native health.

**Status.** The [experimental implementation][draft] is opt-in. The [single-group controller](../README.md)
keeps its existing behavior. Start in `Observe` and [qualify](#qualification-and-rollout) each engine
and routing configuration before enabling recovery. A replica can remain at reduced capacity.

![One namespace manager tracks prefill P0 and decode replicas D0 and D1 in two EngineGroups.](../figures/lws-enginegroups.svg)

## Motivation

Scaling changes the number of copies of an engine. A fault changes which members of one copy can
serve. Both can happen while the elected manager changes. The next manager must be able to
[resume from durable evidence][restart] or [hold an uncertain operation][budgets] without
applying it to a new Pod that happens to have the same name.

This proposal covers LWS. The workload owner controls placement, replica count and reconstruction
after leader loss. Requests in flight can fail during recovery. A successful engine probe cannot
establish end-to-end availability or spare capacity.

## Proposal

A cluster administrator installs the namespaced `EngineGroup` CRD once. Each namespace has a ServiceAccount,
a Role and a leader-election Lease. The manager reads workload objects and Pods, maintains EngineGroups
and emits Events. The observation Role has read-only Pod access. The live Role adds Pod patch and
`create` on `pods/eviction`. Restrict enrollment and checkpoint writes to trusted principals. A namespaced
Role alone cannot restrict Pod patches to the members of an enrolled workload.

### Enrollment and settings

Select one namespace with `--recovery-namespace` and use `--leader-elect`. Keep `--enable-engine-ft`
off for this manager. Name the engine container with `--recovery-container`. The manager also needs
`--enable-live-resize` to act on an eligible decode replica in `Recover`. Prefill stays in `Observe`.
Changing back to observation leaves published ports and outstanding commands in place.

Set the mode and model on the owning DisaggregatedSet, or on the LWS for a standalone deployment.
Set `iro.llm-d.ai/engine` on the LWS itself, via `spec.roles[].metadata.annotations` for a child
LWS. Select `vllm` or `sglang` explicitly. An absent or unknown
selection cannot authorize recovery. For example, a standalone LWS can start with these annotations.

```yaml
metadata:
  annotations:
    iro.llm-d.ai/mode: Observe
    iro.llm-d.ai/model: deepseek
    iro.llm-d.ai/role: decode
    iro.llm-d.ai/engine: vllm
```

Set `llm-d.ai/active-ports: ""` on the **Pod templates** for both leader and workers in a deployment
where IRO will publish membership. An observer cannot open those ports. Plan the transition to live
recovery before shifting traffic to such Pods. Observation sends no credentials, so a protected
engine can appear unreadable. Restrict the public gateway to inference paths and keep engine control
APIs private. The namespace ConfigMap supplies shared limits.

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: iro-config
data:
  healthTTL: "60s"
  confirmWindow: "2s"
  observationInterval: "3s"
  progressInterval: "500ms"
  actionTimeout: "3m"
  growthTimeout: "15m"
  maxConcurrentGrowthPerSet: "1"
```

### The EngineGroup API

IRO creates the object with the name and namespace of the LWS and sets the LWS as its controller owner.
The immutable spec binds both UIDs and the role. For standalone LWS resources, both references name
the LWS. The elected reconciler writes recovery decisions through `/status`.

This excerpt shows a timeout on slot 3 of D0. The entry retains its original membership. D1 has a
separate row. The example abbreviates IDs and omits the rosters, plugin data, other row and conditions.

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
      engine: vllm
      model: deepseek
      version: 1
      unknown: [3]
```

A replacement leader waits for the old binding to retire, then gets its own row even if the name and
index match. A replacement
worker has a new identity within the same leader's row. Retiring rows retain unresolved actions
and claims but contribute zero to active replica counts.

| Condition | Meaning |
| --- | --- |
| `Available` | At least one active replica has current verification of service and the expected advertised ports. |
| `FullCapacity` | All desired replicas have verified full membership on a settled workload. This says nothing about throughput. |
| `Blocked` | A replica reports an obstacle to recovery. Read its reason alongside service status. |

A verified reduced replica can serve while capacity restoration is blocked. At settled zero, both
service conditions are false with reason `ScaledToZero`. In Observe, service is unknown.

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

Scaling to zero preserves the EngineGroup UID. When a rollout creates a second LWS, each revision
owns its own EngineGroup. The set UID scopes the disruption limit across both revisions.

## Design details

### Engine plugin contract

The namespace controller selects one recovery plugin per workload. Every plugin implements
`Observer`, `Planner` and `Verifier`. An engine that accepts recovery commands also implements
`ActionExecutor`.

| Interface | Method | Responsibility |
| --- | --- | --- |
| `Observer` | `Observe` | Read member identities, health and native recovery progress. |
| `Planner` | `Plan` | Derive one decision from the observation and checkpoint without I/O. |
| `Verifier` | `Verify` | Check that the proposed members can serve inference. |
| `ActionExecutor` (optional) | `Dispatch` | Send an authorized command with the saved request ID and check acceptance. |

The vLLM executor sends `pause`, `retry` and `scale_down`. Later observations establish completion.
SGLang handles recovery internally. Its plugin observes and verifies a rejoin without implementing
`ActionExecutor`. If a plugin without an executor proposes a command, IRO reports
`CommandUnsupported` before reserving a disruption or recording the command as issued.
The workload adapter handles Pod eviction and port publication for either engine.

### One reconciliation

![The controller saves status and authorizes engine and workload operations. EPP watches the Pods and reads engine health.](../figures/lws-recovery.svg)

1. **Discover.** Watches and a timer enqueue the LWS name. The workload adapter checks the parent
   UID and role, leader ownership, worker controller chain and revision. Labels locate candidates.
   Each endpoint binds a slot to its Pod UID, container ID, restart count and address. Include gaps
   in slot order. Keep engine-specific interpretation out of discovery.
2. **Observe.** The selected plugin reads the engine. A snapshot carries one sample per slot and
   typed native observations for the plugin. A timeout starts diagnosis. A missing Pod, failed
   completion, stale metric or lost connection alone cannot justify removing a worker.
3. **Confirm.** For a loss-driven removal, require terminal evidence for the same admitted worker
   on separate reads. Start `confirmWindow` when the first read finishes. Start the second read
   after that window. An intervening unknown, identity change or manager restart resets confirmation.
4. **Plan.** Give the plugin the target, snapshot, replica checkpoint and confirmation result.
   Its pure planner returns one decision. Plugins have no
   Kubernetes client and cannot patch routing, evict a Pod or change status.
5. **Authorize.** Check the proposed change against live ownership, enrollment, settings,
   identities and disruption policy. Save intent before an effect. Combine changed rows in a
   `resourceVersion`-conditional status update. Discard proposed dispatches on conflict.
   Recheck authority after saving and stop dispatch on loss of leadership.

| Plugin decision | Shared controller response |
| --- | --- |
| `Wait` or `Block` | Preserve the checkpoint. Reobserve or report the missing prerequisite. |
| `Commit` | Save proven native progress without changing the admitted roster. |
| `Command` | Record the immutable command and authorize `Dispatch` against a fresh observation. |
| `Ready` | Check the proposed roster, run the plugin's `Verify` and reconcile ports through `Publish`. |
| `Replace` | Consider eviction of the exact excluded worker only where safe replacement is supported. |

### How a command survives takeover

The checkpoint binds `engine`, `model` and `version` to the leader, revision, admitted members and any excluded
member. Each plugin decodes its own typed JSON in `engineState` and `pendingAction.payload`. Bound each
to 8192 bytes and reject incompatible state. A plugin selection change cannot reinterpret a command.
Retain durable facts needed for recovery. Keep raw samples and timing histories out of status.

A pending action records its kind, ID, start, deadline, dispatch authorization (`issued`) and any
removing or joining slots. The controller serializes effects per replica. On a lost status response,
reread the object. Save the intent with `issued: true` before sending. Recompute the plan with new
observations and the pre-issue checkpoint. The issuer can withdraw a command it knows it never sent.
[Leader election][election] cannot recall an in-flight call.

| On takeover | Safe decision |
| --- | --- |
| No command recorded | Gather fresh evidence and plan again. |
| Command marked issued, including a crash before the first send or halfway through fan-out | Observe the original operation. A missing receipt cannot justify resending it. |
| Native result matches the operation and participants | Save progress or verify the resulting membership before publishing. |
| Unknown outcome, foreign command, changed identity or stale version | Hold the disputed action. Never redirect it to a successor. |

An incident starts with eight attempts and an absolute deadline set by `growthTimeout`. Each
action is bounded by `actionTimeout` and the remaining incident time. Issuing a command or requesting
replacement consumes an attempt. Publishing ports can require several Pod writes and shares the
deadline. The deadline and `attemptsRemaining` survive action changes and elections. On expiry, hold
the disputed operation and its claim. Elapsed time cannot establish an outcome.

### Routing and admission

The [endpoint picker][epp] learns membership from Pod metadata and filters temporary failures
at request time. List every serving port in the InferencePool. Configure the namespace example
(`deploy/enginegroups/epp-config.yaml`) with router v1.1.0 and `--allow-experimental-plugins=true`.
Run [`endpoint-health-filter`][filter] after role selection and before narrowing the candidates
further. It can skip a failing endpoint without discarding its prefix-cache index.

| Evidence | Routing consequence |
| --- | --- |
| Admitted member temporarily unavailable | Keep its port. The v1.1.0 defaults use three failed scrapes spanning at least ten seconds or five consecutive 502/503 responses. |
| All candidates unhealthy | The filter keeps every candidate. An engine must reject work it cannot serve. |
| Verified membership change | The workload adapter publishes serving ports for admitted identities. Clear excluded ports first. A non-serving participant advertises none. |
| Explicit withdrawal | Write `llm-d.ai/active-ports: ""` on the recorded Pod. An absent annotation can expose every configured port. A malformed value can still select a port. |

The [all-unhealthy fallback][fallback] also applies to a single candidate. The filter can miss
a newly faulted engine or one whose metrics still scrape successfully. An attribute filter can
also [retain a stale healthy sample](../components/routing.md#known-limitation).
The [single-group example](../components/routing.md#the-epp-configuration) requires
`vllm:engine_healthy`, which stock vLLM v0.36.0 lacks. The namespace profile omits that dependency.
Test readiness and native request refusal with the actual deployment. A client reaching the Pod
directly bypasses the picker.

Publication updates one Pod at a time. A confirmed loss during publication cancels the metadata
intent only. Reobserve the partially advertised roster before planning a repair. Keep the incident
budget and any outstanding native command. A timeout alone cannot justify shrink.

Hold recovery when the template lacks an explicit empty value or a live Pod lacks the annotation.
Patch by UID, resource version and current value. Re-read the Pod to establish metadata convergence. A conflict,
foreign value or replacement requires a fresh decision. Pickers can observe writes at different
times. Neither an empty annotation nor a quiet interval proves that an engine has stopped admitting
requests or that streams have finished. Any operation requiring quiescence needs a native mechanism
that establishes it. Otherwise hold the operation.

Use fresh native verification and the expected port values when deciding whether a replica can
cover another. `verifiedAt` and `healthTTL` bound the age of controller evidence. They cannot expire
a cached picker sample. A direct probe bypasses the gateway. Test the public route separately.

### vLLM worker loss

Use vLLM v0.36.0 with `--enable-fault-tolerance`, external load balancing, one data-parallel
rank per Pod and `restartPolicy: None`. [Native scale-down][vllm-ft] requires expert load balancing
with redundant experts. Configure the engine's `--api-key` and the manager's `--vllm-api-key-file`.
Set `engine_recovery_timeout_sec` above the action budget. Its 120-second default can let a parked
engine [exit][ft-timeout] before the default three-minute action deadline.

Here D0 loses a worker. The surviving engines are already waiting for recovery.

| Observation | Decision for D0 |
| --- | --- |
| Rank 3 times out | Keep its membership. Reobserve and let the picker use native health. |
| Rank 3 is confirmed terminal and the survivors can recover | Save a command removing the original rank ID. Check authority again before sending. |
| Every survivor accepts the same `scale_down` request | Check every survivor. HTTP 202 acknowledges receipt only. |
| Survivors complete recovery and pass verification | Record ranks 0 through 2 as admitted, exclude rank 3 and reconcile advertised ports. |
| A new Pod appears in slot 3 | Keep the replacement unadvertised. Its UID and startup state cannot prove a join. |

[example lws-worker-loss]: ../scenarios/lws-worker-loss.json

A completed shrink excludes only the original worker identity pinned by the command. If the Pod
disappeared or a replacement with explicitly empty ports arrived during recovery, IRO can still
record the original exclusion. Never transfer an exclusion or eviction request to a new UID.

The vLLM driver reads `GET /v1/fault_tolerance/status` and direct [`GET /health`][ft-health].
A dead engine status, direct health response of 503 for the identified rank or terminal container
can establish loss. Never substitute a 503 from a readiness probe, proxy or generation request.
A suspicion bit in the engine mask cannot establish loss. IRO sends native commands
to `POST /v1/fault_tolerance/apply`. Scale-down uses one request ID across the survivors and
`removed_dp_ranks` with the original rank numbers. The plugin decides when survivors can participate.
A native [pause][pause] applies to a healthy rank. An engine already waiting for recovery does
not need that step. A `retry` in place requires all participants to be alive. Verify each survivor
with an eight-token completion before accepting service.

The example keeps rank 0. Removing the lowest surviving rank would [require a new store][store]
with a reachable `dp_master_ip` and free `dp_store_port`. The plugin blocks leader loss and any
additional loss after a shrink. It never attempts store transfer.

**Exclusive command ownership.** Restrict FT commands to one recovery writer. In vLLM v0.36.0 a
[successful recovery][vllm-success] pushes a [healthy status][vllm-push] that [replaces the cached
entry][vllm-cache]. The new entry can lack both `ft_state` and `last_ft_request_id`. The API gives
no durable completion receipt tied to the command. Correlate the saved operation with the unchanged
survivors, their transition from waiting to healthy and fresh generation checks. A healthy sample
alone proves neither delivery nor absence. Block on conflicting evidence or ambiguous ownership.
Never reissue a command because the request fields cleared.

**Capacity restoration.** [vLLM #68379][growth] proposes scale-up with external load balancing,
Elastic EP, `nixl_ep` and enough headroom in `--elastic-ep-max-dp-size` at initial startup.
After shrink, all healthy survivors must accept the same `scale_up` ID and target
`new_data_parallel_size` **before** the missing ranks start. Each returning process needs its
original ID, `VLLM_ELASTIC_EP_SCALE_UP_LAUNCH=1` and the lowest surviving
rank's rendezvous address and port. The target must restore at least the original size within
the configured maximum.

The [proposed status API][growth-status] exposes an epoch, but the joiner provides no receipt
linking that epoch to the survivors' request ID. A healthy joiner cannot prove it entered the
intended recovery round. The protocol provides no rollback after a partial commit.

Ordinary LWS replacement can start too early and with the initial launch settings. A Pod annotation
cannot enforce process startup order. Without a supported workload and engine contract for that
sequence, the plugin never sends `scale_up` or proposes eviction. The replica stays reduced until
the workload owner arranges reconstruction.

### SGLang Elastic EP

SGLang v1.0.1 can [recover expert ranks inside the runtime][sglang-runtime] with both
`--elastic-ep-backend mooncake` and `--moe-a2a-backend mooncake` on a fixed deployment
that has never resized. Use at least two nodes, one per Pod. Only the leader advertises a serving
port. The [deployment requirements](../components/engines/sglang.md#deployment) cover startup and
worker recovery mode. IRO sends no recovery commands. It keeps the original roster and reports
service as unverified while the outcome is uncertain. It never records reduced SGLang membership.

The primary's [`GET /server_info`][sglang-info] waits for every data-parallel (DP) rank.
A rank lost during a read can stall that call and subsequent reads, with or without
`--enable-dp-attention-local-control-broadcast`. Check readiness and worker health first.
The [`GET /is_scaling_elastic_ep` endpoint][sglang-api] tracks planned resizing and can stay
false throughout a fault.

A [scheduler entry][sglang-state] with `is_scaling_elastic_ep: true`, `scale_phase: idle`, no
pending size, no error and full effective width can [indicate a mask][sglang-mask]. It cannot
identify a worker. The [DP dispatcher][sglang-dispatch] also rejects draining ranks. Neither
a missing status reply nor an aborted directed request proves a loss.

| Observation | Decision |
| --- | --- |
| The status read stalls after worker loss | Keep the roster. Withhold service verification. |
| A new Pod takes the worker's ordinal | Block the identity change. |
| A later status read shows full width | Keep the replacement outside the roster. A full count cannot prove continuity across Pod UIDs. |

[example lws-elastic-ep]: ../scenarios/lws-elastic-ep.json

IRO can accept [one verified container restart in the same worker Pod](../components/engines/sglang.md#verification)
directly. After confirming the identity change, the driver repeats both status reads and runs the
planner again. Require the same roster, full scheduler evidence and successful directed generation
on every rank. Re-read the live workload after verification.
An earlier mask observation is unnecessary for this path. A changed Pod UID, leader restart or
second changed worker blocks it.

### Planned disruption and eviction

Neither built-in plugin requests planned disruption or eviction. The shared controller enforces
the following checks for any plugin that requests a planned interruption of healthy service.

1. Save a pending claim without interrupting service. Limit planned work to one replica per LWS.
   Count pending, admitted and retiring claims with the same set UID across revisions using an
   uncached namespace list. Use UID order to settle competing pending claims. Recheck the
   `maxConcurrentGrowthPerSet` limit before admission and dispatch.
2. Require a distinct, unclaimed peer on the same settled LWS revision with fresh verification.
   Recheck it before disruption. Only the owner annotation
   `iro.llm-d.ai/allow-single-replica-drain: "true"` permits a planned gap on a settled single
   replica. Invalid settings block the action.
3. For an externally scaled role, check that the role scaler still targets the observed count.
   Require a matching HPA minimum that retains the affected replica and its peer. For example,
   a floor of one lets scale-in remove ordinal 1 while ordinal 0 is recovering. Hash groups need
   a floor covering the whole LWS. Keep the floor stable throughout the interruption.

Defer on a missing peer or insufficient scale protection. Release an unused reservation. Retain
a claim when an effect might have escaped. These checks cannot prevent a peer failing later.

When a plugin can safely request `Replace`, recheck the excluded identity, empty ports and
owner chain. Use a [policy/v1 eviction][eviction] with UID and resource version preconditions.
Respect disruption budget refusals and back off. Never fall back to direct deletion. The budget
protects evictions only. Kubernetes decides when a replacement Pod starts.

### Lifecycle and resource limits

| Change | Required behavior |
| --- | --- |
| Scale or roll out | Defer new mutations on unstable bindings. Check observed generations and revision before acting. |
| Observe or missing settings | Stop forward work. Preserve outstanding commands. Changing mode cannot undo an issued operation. |
| Leader loss or ambiguous membership | Keep the original identities and disputed actions separate from any new leader. Escalate unresolved recovery to the workload owner. |
| Unenroll or delete | Stop new work, withdraw the original advertised ports and retire each checkpoint. Keep cleanup permissions until retirement completes. |

Create the EngineGroup with its retirement finalizer and a nonblocking LWS controller reference.
[Garbage collection][gc] can start before workers disappear. Direct EngineGroup deletion while the LWS
is live must enter the same cleanup path. Never clear a finalizer merely to admit a same-name
replacement. Resolve the original operations and participants. After [force deletion][force], a
missing Pod cannot prove exit. A trusted status writer may record independently verified isolation
of original Pod UIDs in `retirement.isolatedPodUIDs`.

Bound status size before adding new rows. Report excess replicas as unmanaged and keep unresolved
records. Schedule by replica due time in bounded batches. Reserve work for confirmations and
withdrawals. Rotate unfinished jobs and preserve skipped checkpoints. A requeue interval starts
after a pass and provides no latency guarantee.

### Qualification and rollout

Use one recovery writer per workload. Before moving from the [journal-based controller](../components/journal.md),
settle outstanding actions and stop its writer. Keep unqualified combinations in Observe.
Exercise the following cases with the deployed versions before enabling live recovery.

| Inject | Require |
| --- | --- |
| Slow first terminal reply, unknown sample, then turnover | Two independent readings across the full window for the same identity |
| Loss of rank 0 or a second loss after shrink | Block without attempting store transfer or another shrink |
| Lost status reply, partial command delivery, manager takeover | No blind replay or assumption of success |
| Empty versus missing ports, stale healthy sample, delayed picker update | Verify actual endpoint selection and native request refusal during recovery. Measure failed streams. |
| Premature replacement startup or ambiguous native rejoin | No inherited identity or speculative publication |
| Worker restart with stale or partial scheduler replies, a wrong directed rank or a changed leader | Keep the original roster and withhold verification |
| Failed peer during authorization, HPA scale-in | Block unsafe planned work. Measure any later gap and preserve disputed claims. |
| Zero replicas, deletion, orphaned worker, same-name replacement | No inherited command. Check RBAC and garbage collection on one control plane. |
| Slow large LWS beside a small failing one, near-limit status | Timely confirmation and withdrawal, bounded writes and visible overload |

Repeat under streaming load above and below one survivor's capacity. Measure successful tokens per second,
tail time to first token, failed streams and time to verified reduced service. Count client attempts
separately from direct probes. Report time to full capacity only when restoration is supported.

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
[gc]: https://kubernetes.io/docs/concepts/architecture/garbage-collection/
[force]: https://kubernetes.io/docs/concepts/workloads/pods/pod-termination/
[filter]: https://github.com/llm-d/llm-d-router/blob/v1.1.0/pkg/epp/framework/plugins/scheduling/filter/endpointhealth/filter.go#L53-L92
[fallback]: https://github.com/llm-d/llm-d-router/blob/v1.1.0/pkg/epp/framework/plugins/scheduling/filter/endpointhealth/filter.go#L303-L322
[store]: https://github.com/vllm-project/vllm/blob/v0.36.0/vllm/v1/fault_tolerance/engine_core_sentinel.py#L376-L386
[ft-timeout]: https://github.com/vllm-project/vllm/blob/v0.36.0/vllm/v1/fault_tolerance/engine_core_sentinel.py#L600-L630
[ft-health]: https://github.com/vllm-project/vllm/blob/v0.36.0/vllm/entrypoints/serve/instrumentator/health.py#L18-L29
[vllm-ft]: https://docs.vllm.ai/en/v0.36.0/serving/expert_parallel_deployment/
[pause]: https://github.com/vllm-project/vllm/pull/65200
[growth]: https://github.com/vllm-project/vllm/pull/68379
[growth-status]: https://github.com/vllm-project/vllm/blob/dfe3895a136723f16b1163457c872509198fa9d5/vllm/entrypoints/serve/elastic_ep/api_router.py#L86-L114
[vllm-success]: https://github.com/vllm-project/vllm/blob/v0.36.0/vllm/v1/fault_tolerance/engine_core_sentinel.py#L554-L557
[vllm-push]: https://github.com/vllm-project/vllm/blob/v0.36.0/vllm/v1/fault_tolerance/engine_core_sentinel.py#L295-L309
[vllm-cache]: https://github.com/vllm-project/vllm/blob/v0.36.0/vllm/v1/engine/core_client.py#L1296-L1303
[sglang-runtime]: https://github.com/sgl-project/sglang/blob/v1.0.1/python/sglang/srt/model_executor/model_runner.py#L2863-L2885
[sglang-info]: https://github.com/sgl-project/sglang/blob/v1.0.1/python/sglang/srt/entrypoints/http_server.py#L917-L951
[sglang-api]: https://github.com/sgl-project/sglang/blob/v1.0.1/python/sglang/srt/entrypoints/elastic_ep.py
[sglang-state]: https://github.com/sgl-project/sglang/blob/v1.0.1/python/sglang/srt/managers/scheduler_components/internal_state.py#L125-L134
[sglang-mask]: https://github.com/sgl-project/sglang/blob/v1.0.1/python/sglang/srt/elastic_ep/elastic_ep.py#L498-L525
[sglang-dispatch]: https://github.com/sgl-project/sglang/blob/v1.0.1/python/sglang/srt/managers/data_parallel_controller.py#L942-L955
