# One EngineGroup per LeaderWorkerSet

## Summary

Run one IRO Deployment in each serving namespace. Its elected manager creates one `EngineGroup` for each
enrolled LeaderWorkerSet (LWS). Each replica has its own recovery state inside that object. If a worker
fails in decode replica D0, IRO can repair D0 while D1 serves requests.

![One manager watches two LWS resources. The decode EngineGroup tracks both D0 and D1.](../figures/lws-enginegroups.svg)

## Motivation

A single LWS can run several independent copies of an engine. The autoscaler changes how many copies
should run. A worker failure changes which members of one copy can serve. Those changes can overlap.

**Goals.** Keep the LWS in charge of replica count, expose the service available during repair and let a new
manager determine whether an interrupted command took effect.

**Non-goals.** This proposal covers LWS only. It leaves model placement, autoscaling and reconstruction
after leader loss to the workload owner. It cannot guarantee that requests in flight survive a fault.

## Proposal

A cluster administrator installs the namespaced `EngineGroup` CRD once. Each namespace has a ServiceAccount,
a Role and a leader-election Lease. The manager reads workload objects and Pods, maintains EngineGroups
and emits Events. Live recovery adds permission to patch and delete Pods in that namespace.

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

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: iro-config
data:
  confirmWindow: "2s"
  observationInterval: "3s"
  progressInterval: "500ms"
  maxConcurrentGrowthPerSet: "1"
```

### The EngineGroup API

IRO creates the object with the name and namespace of the LWS and sets the LWS as its controller owner.
The immutable spec binds the workload and its parent. For standalone LWS resources, both references name
the LWS. Only the elected reconciler writes the `/status` subresource.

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

`status.replicas` is a list keyed by `leaderPodUID`. A replacement leader can reuse the name and index but
gets a fresh entry. A replacement worker rejoins its leader's entry. IRO keeps a retiring entry while an
unresolved action could still affect its original participants. Only active replicas contribute to the counts.

In recovery mode, `Available=True` means at least one replica has verified service. `FullCapacity=True`
requires every desired replica at full membership. `Blocked=True` signals a hold on a replica. A replica
waiting too long for a replacement can be both available and blocked. Observation alone cannot prove routing.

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

Scaling to zero preserves the EngineGroup UID. Deleting the LWS retires its EngineGroup. If a rollout
creates a second LWS, each revision owns its own EngineGroup until the old LWS goes away.

## Design details

### How observations reach the controller

1. **Queue the LWS.** Watches on the LWS, its Pods, its EngineGroup, the optional DisaggregatedSet
   and `iro-config` enqueue the LWS namespace and name. IRO filters its own status-only updates.
2. **Read current state.** The workload adapter resolves live ownership and member identities. The kubelet
   reports Pod status, but a running Pod can contain a paused engine. The engine driver reads
   `/v1/fault_tolerance/status` and `/health`. A timeout means unknown.
3. **Decide per replica.** A pure decision function evaluates each observation with that replica's saved
   state. IRO checks any shared growth limit before committing the results.
4. **Save before acting.** The reconciler combines changes in one status update conditional on
   `resourceVersion`. A conflict discards the proposed dispatches and triggers a fresh read.
   Kubernetes Events report transitions for operators.
5. **Schedule the next read.** Engine state can change without a Kubernetes watch event. The reconciler
   returns `RequeueAfter` to controller-runtime, normally 3 seconds in steady state or 500 ms during
   recovery. An empty LWS at zero replicas waits for a watch.

### What survives a manager restart

Two healthy-looking Pods can represent different situations. A worker in slot 3 might already be serving,
or it might be a standby that must stay out of traffic. The current Pod list alone cannot resolve this.

| Replica status | Decision it supports |
| --- | --- |
| `admitted`, `excluded` and the replica binding | Which Pod, container and engine instance may occupy each slot |
| `pendingAction` | Which operation, ID, participants, deadline and acknowledgments to check |
| `pendingAction.issued` and `lastCommandID` | Whether a command may have reached the engine and which receipt to inspect |
| `routeID` and `drainID` | Which route IRO may withdraw and which drain it can continue |
| `growthClaim` | Whether a planned disruption still counts against the set limit |

The writer saves dispatch authorization before sending a resize and checks the live binding, settings and
engine evidence again. If the reply is lost, the next manager checks receipts for the same ID. An uncertain
outcome blocks a second command and retains the claim. A manager restart discards transient confirmation
samples, so IRO confirms an uncommitted fault again. Missing or invalid settings suspend forward actions.

### A worker dies while another replica serves

This example uses one vLLM data-parallel rank per Pod, LWS `restartPolicy: None`, a compatible fault
tolerance API, a launcher that keeps replacements on standby and a gate on each traffic path.
D0 and D1 each start with four ranks. D1 remains available throughout this example.

| D0 observation | IRO action | New requests to D0 |
| --- | --- | --- |
| Same worker confirmed terminal across the confirmation window | Close D0's gates and wait for in-flight work to drain | Closed |
| Survivors idle | Pause healthy survivors and check acknowledgments before `ScaleDown` | Closed |
| Three survivors report the same successful resize | Verify direct generation, reopen gates and verify pinned routing | Three ranks serve after verification |
| Failed worker excluded | Check reduced service again and delete only the failed Pod by UID and resource version | Three ranks serve while LWS replaces it |
| Compatible standby and a serving peer | Reserve growth capacity, drain D0 and issue `ScaleUp` before launching the standby | Closed during the second drain |
| Four ranks agree on membership | Verify direct and routed generation again | Four ranks serve |

[example lws-worker-loss]: ../scenarios/lws-worker-loss.json

The vLLM driver sends pause through `/v1/fault_tolerance/apply`. A survivor that already finished fault
cleanup needs no second pause. The route verifier checks that each probe reached the intended Pod and
route. A single-replica LWS has a service gap during each drain.

### When recovery must wait

- **No serving peer.** With more than one desired replica, IRO checks for a verified sibling on the
  same LWS before starting a planned drain. Otherwise it reports `WaitingForServingPeer` and keeps
  the reduced route. A peer can still fail after the check.
- **Another replica is growing.** IRO allows one planned drain per LWS. It records a pending claim,
  lists claims for the same set UID directly from the API and admits the drain only within the configured
  limit. A pending claim leaves traffic open. Emergency shrink can proceed while a sibling grows.
- **Leader loss or a second confirmed loss.** Withdraw the affected route and block for reconstruction.
  A replacement with the same name cannot inherit the old command.

### Rollout and compatibility

Use a fresh, opt-in installation. Keep one recovery writer per workload. Before moving a workload from
the [journal-based controller](../components/journal.md), finish outstanding actions and stop its writer.
This proposal does not import in-flight journal records. Enable recovery only after the engine, launcher
and router support the required identity and verification checks.

## Alternatives

| Choice | Trade-off |
| --- | --- |
| User-created EngineGroups and a separate journal, as in [PR #139](https://github.com/llm-d-incubation/llm-d-resiliency/pull/139) | A user can select the workload and engine plugins for each group. Following LWS ownership lets IRO track new revisions automatically and keep the recovery decision in status. |
| One EngineGroup per replica | Each write is smaller and independent. Scaling creates and retires objects, and readers must aggregate them. With one object per LWS the status grows with replica count and a conflict retries the entire update. |
| A dedicated engine observer that emits Events | Push notifications can reduce detection latency. Periodic engine reads are still needed to recover missed changes. One reconciler can perform those reads on a timer and on watch events. |
