# LWSRecovery operations

A cluster administrator installs the namespaced `LWSRecovery` CRD once. Each namespace has a ServiceAccount,
a Role and a leader-election Lease. The manager reads LWSs, their parents and Pods, maintains LWSRecoveries
and emits Events. The observation Role has read-only Pod access. The live Role adds Pod patch and
`create` on `pods/eviction`. Restrict enrollment and checkpoint writes to trusted principals. A namespaced
Role alone cannot restrict Pod patches to the members of an enrolled LWS.

## Enrollment and settings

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
  diagnosisTimeout: "75s"
  confirmWindow: "2s"
  observationInterval: "3s"
  progressInterval: "500ms"
  actionTimeout: "3m"
  growthTimeout: "15m"
  maxConcurrentGrowthPerSet: "1"
```

## The LWSRecovery API

IRO creates the object with the name and namespace of the LWS and sets the LWS as its controller owner.
The immutable spec binds both UIDs and the role. For standalone LWS resources, both references name
the LWS. The elected reconciler writes recovery decisions through `/status`.

This excerpt shows a timeout on slot 3 of D0. The entry retains its original membership. D1 has a
separate row. The example abbreviates IDs and omits the rosters, plugin data, other row and conditions.

```yaml
apiVersion: iro.llm-d.ai/v1alpha1
kind: LWSRecovery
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
| `FullCapacity` | All desired replicas have verified full membership on a settled LWS. This says nothing about throughput. |
| `Blocked` | A replica reports an obstacle to recovery. Read its reason alongside service status. |

A verified reduced replica can serve while capacity restoration is blocked. At settled zero, both
service conditions are false with reason `ScaledToZero`. In Observe, service is unknown.

## Manual and automatic scaling

A user or HorizontalPodAutoscaler changes `DisaggregatedSetRoleScaler/scale` for an externally scaled
role. The DisaggregatedSet and LWS controllers reconcile the LWS and Pods. For a standalone LWS, the LWS is the scale target.
IRO never changes the desired replica count or the number of Pods per replica.

| Settled state of ds-decode | LWS replicas | Pods | LWSRecoveries | Active status entries |
| --- | ---: | ---: | ---: | ---: |
| Initial | 2 | 8 | 1 | 2 |
| Manual scale-up | 4 | 16 | 1 | 4 |
| Autoscaler scale-down | 1 | 4 | 1 | 1 |
| Manual stop | 0 | 0 | 1 | 0 |

Scaling to zero preserves the LWSRecovery UID. When a rollout creates a second LWS, each revision
owns its own LWSRecovery. The set UID scopes the disruption limit across both revisions.

## One reconciliation

![The controller saves status and authorizes engine and LWS operations. EPP watches the Pods and reads engine health.](../figures/lws-recovery.svg)

1. **Discover and bind.** Watches and a timer enqueue the LWS name. Read-only discovery checks
   enrollment, parent identity and role, then lists verified leaders. The reconciler creates or
   retires the LWSRecovery. A missing parent pauses decisions. Only an explicit scale to zero
   retires all replicas of an enrolled, live LWS. For each due replica, discovery reads the worker
   ownership chain and revision. It records each slot's Pod UID, container ID, restart count and
   address, preserving gaps. Labels only locate candidates.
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
   A separate disruption policy checks autoscaler protection before reserving growth and again
   before dispatch. Re-read live identities after saving and stop dispatch on loss of leadership.

| Plugin decision | Shared controller response |
| --- | --- |
| `Diagnose` | Persist the first deadline for this replica. Escalate unresolved diagnosis at expiry. |
| `Wait` or `Block` | Preserve the checkpoint. Reobserve or report the missing prerequisite. |
| `Commit` | Save proven native progress without changing the admitted roster. |
| `Command` | Record the immutable command and authorize `Dispatch` against a fresh observation. |
| `Ready` | Check the proposed roster, run the plugin's `Verify` and reconcile ports through `Publish`. |
| `Replace` | Consider eviction of the exact excluded worker only where safe replacement is supported. |

## How a command survives takeover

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

A recovery action starts a separate incident with eight attempts and an absolute deadline set by `growthTimeout`. Each
action is bounded by `actionTimeout` and the remaining incident time. Issuing a command or requesting
replacement consumes an attempt. Publishing ports can require several Pod writes and shares the
deadline. The deadline and `attemptsRemaining` survive action changes and elections. On expiry, hold
the disputed operation and its claim. Elapsed time cannot establish an outcome.

## Routing and admission

The [endpoint picker][epp] learns membership from Pod metadata and filters temporary failures
at request time. List every serving port in the InferencePool. Configure the namespace example
(`deploy/enginegroups/epp-config.yaml`) with router v1.1.0 and `--allow-experimental-plugins=true`.
Run [`endpoint-health-filter`][filter] after role selection and before narrowing the candidates
further. It can skip a failing endpoint without discarding its prefix-cache index.

| Evidence | Routing consequence |
| --- | --- |
| Admitted member temporarily unavailable | Keep its port. The v1.1.0 defaults use three failed scrapes spanning at least ten seconds or five consecutive 502/503 responses. |
| All candidates unhealthy | The filter keeps every candidate. An engine must reject work it cannot serve. |
| Verified membership change | The LWS adapter publishes serving ports for admitted identities. Clear excluded ports first. A non-serving participant advertises none. |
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

## Planned disruption and eviction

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

## Lifecycle and resource limits

| Change | Required behavior |
| --- | --- |
| Scale or roll out | Defer new mutations on unstable bindings. Check observed generations and revision before acting. |
| Observe or missing settings | Stop forward work. Preserve outstanding commands. Changing mode cannot undo an issued operation. |
| Leader loss or ambiguous membership | Keep the original identities and disputed actions separate from any new leader. Escalate unresolved recovery to the LWS owner. |
| Unenroll or delete | Stop new work, withdraw the original advertised ports and retire each checkpoint. Keep cleanup permissions until retirement completes. |

Create the LWSRecovery with its retirement finalizer and a nonblocking LWS controller reference.
[Garbage collection][gc] can start before workers disappear. Direct LWSRecovery deletion while the LWS
is live must enter the same cleanup path. Never clear a finalizer merely to admit a same-name
replacement. Resolve the original operations and participants. After [force deletion][force], a
missing Pod cannot prove exit. A trusted status writer may record independently verified isolation
of original Pod UIDs in `retirement.isolatedPodUIDs`.

Bound status size before adding new rows. Report excess replicas as unmanaged and keep unresolved
records. Schedule by replica due time in bounded batches. Reserve work for confirmations and
withdrawals. Rotate unfinished jobs and preserve skipped checkpoints. A requeue interval starts
after a pass and provides no latency guarantee.

## Qualification and rollout

Use one recovery writer per LWS. Before moving from the [journal-based controller](../components/journal.md),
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

[election]: https://pkg.go.dev/k8s.io/client-go/tools/leaderelection
[eviction]: https://kubernetes.io/docs/concepts/scheduling-eviction/api-eviction/
[epp]: https://llm-d.ai/docs/architecture/router/epp
[gc]: https://kubernetes.io/docs/concepts/architecture/garbage-collection/
[force]: https://kubernetes.io/docs/concepts/workloads/pods/pod-termination/
[filter]: https://github.com/llm-d/llm-d-router/blob/v1.1.0/pkg/epp/framework/plugins/scheduling/filter/endpointhealth/filter.go#L53-L92
[fallback]: https://github.com/llm-d/llm-d-router/blob/v1.1.0/pkg/epp/framework/plugins/scheduling/filter/endpointhealth/filter.go#L303-L322
