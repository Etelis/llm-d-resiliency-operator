# Namespace IRO for LeaderWorkerSet

This draft runs one IRO Deployment per namespace. Its elected manager watches every enrolled
DisaggregatedSet and standalone LeaderWorkerSet (LWS) there. It creates one namespaced
[EngineGroup](crds/iro.llm-d.ai_enginegroups.yaml) for each enrolled LWS. The LWS owns the object and gives it its name.

## Choose a profile

| Profile | Engine access | Pod permissions |
| --- | --- | --- |
| [base](base) | Read FT status and health | Read |
| [live](live) | Start opted-in decode replicas, verify traffic and resize membership | Read, patch and delete |

Install the CRD once with cluster administration privileges. Install one profile in each serving namespace.
The manager requires LWS `leaderworkerset.x-k8s.io/v1`. When `disaggregatedset.x-k8s.io/v1` is installed,
IRO watches the parent as well. Restart the manager after installing that API. Keep other recovery
controllers away from the same replicas. The manager rejects combining this mode with `--enable-engine-ft`.

From the repository root, build the image from this checkout and render the observation profile.

```sh
docker build -t iro:local .
kubectl kustomize deploy/enginegroups/base
```

Make the image available on the target nodes or override `iro:local` in your manifests. For namespace
`serving`, the observation profile uses these commands.

```sh
kubectl apply -f deploy/enginegroups/crds/
kubectl -n serving apply -k deploy/enginegroups/base
kubectl -n serving get enginegroups -w
```

### Enroll a model

Put the annotations on the owning DisaggregatedSet. Its controller supplies the child LWS role and
owner reference. For a standalone LWS, put them on that LWS and add `iro.llm-d.ai/role: decode`.

```yaml
metadata:
  annotations:
    iro.llm-d.ai/mode: Observe
    iro.llm-d.ai/model: deepseek
```

One controller reconciles the LWS namespace and name. It watches the LWS, its EngineGroup,
member Pods, the optional parent and `iro-config`. Pod readiness changes come from the kubelet.
The reconciler also reads `/v1/fault_tolerance/status` and `/health` because a running Pod can
change engine state without a Kubernetes update. `RequeueAfter` schedules the next check.
The defaults are 3 seconds during normal service and 500 milliseconds during recovery. Confirming
a terminal worker requires fresh observations of the same instance at least 2 seconds apart.
An unavailable endpoint leaves the engine state unknown. Events report transitions for operators.

The base assumes unauthenticated observation. For keyed engines, mount a Secret and set `--vllm-api-key-file`.
Keep the engine container name `engine` or set `--recovery-container`.

Manual and automatic scaling stay with the workload controllers. For example, these are the
settled counts for one enrolled LWS with four Pods per replica.

| LWS replicas | Pods | EngineGroups | Entries in `status.replicas` |
| --- | --- | --- | --- |
| 2 | 8 | 1 | 2 |
| 4 | 16 | 1 | 4 |
| 1 | 4 | 1 | 1 |
| 0 | 0 | 1 | 0 |

During a scale change, a replica with a verified route can remain available while the LWS
and parent status catch up. The controller keeps checking engine health and can withdraw a
lost route. It reports `WaitingForWorkload` when forward recovery needs a stable workload.

During an in-place rolling update of a standalone LWS, a new replica may need to serve before
the next one can roll. IRO checks that the LWS and leader StatefulSet have observed their
generations and agree on the desired count. The leader Pod must match the StatefulSet update
revision and the LWS template revision. Use zero surge for this path. Deployment-backed
leaders and LWS resources managed by a DisaggregatedSet wait for the full LWS revision.
When a DisaggregatedSet creates a new LWS for a rollout, the old and new LWS each own an
EngineGroup until the old LWS is removed.

If `WaitingForWorkload` persists, compare the LWS replica counts and observed generation,
then check the leader StatefulSet revision. An older replica can wait indefinitely if the new
revision never becomes ready. Resolve the rollout or roll back the owner template before
expecting repair to advance on that replica.

IRO never changes the desired replicas or group size. A replacement leader gets a fresh entry.
A replacement worker rejoins its existing entry. Retirement retains a disputed command until
its original participants are gone. Deleting the LWS retires its EngineGroup.

Removing enrollment suspends an active checkpoint. Set `Observe` to pause recovery while retaining visibility.
A live manager keeps authenticated reads only for matching, previously admitted gated decode ranks.
Other observation targets get unauthenticated probes. An inaccessible rank reports unknown.
Pausing recovery does not undo a drain or a dispatched command. IRO can still withdraw a provisional route.
Re-enable `Recover` on the same owner to continue from the checkpoint. Keep the live Role until cleanup finishes.

### Read the group

`kubectl get eg` shows observed and serving replica counts. At the LWS level,
`Available=True` means at least one replica provides verified service. `FullCapacity=True`
requires all desired replicas to serve at full size. `Blocked=True` flags a hold on any replica.
In observation mode IRO makes no routing guarantee. Each condition carries its observed generation.

Read `status.replicas[]` for individual conditions, the admitted members, a pending action
and any growth claim. A healthy replica can keep serving while its sibling is blocked.

```sh
kubectl -n serving get eg decode -o jsonpath='{range .status.replicas[*]}{.leaderPodName}{"\t"}{.pendingAction.kind}{"\t"}{.conditions[?(@.type=="Blocked")].reason}{"\n"}{end}'
```

### Live recovery prerequisites

The [decode example](examples/decode.yaml) is a standalone template with two four-Pod replicas.
It requests eight GPUs in total. The live overlay deploys the manager and launcher ConfigMap only.
Provision the following before enrolling the example.

- Build the [experimental vLLM image](vllm/README.md) for the example. Configure model storage, shared
  memory and interconnects for the cluster. Each rank needs a usable transport to every other rank.
- Create three distinct Secrets, each with a `token` key. `iro-engine-key` authenticates private engine calls,
  `iro-launcher-key` authenticates launch requests, and `iro-router-key` authenticates gateway probes.
  Use a trusted namespace. Administrators control enrollment, EngineGroup writes, Pod labels and Secret mounts.
- Adapt the [NetworkPolicies](live/networkpolicy.yaml) to the CNI, DNS, Kubernetes API and gateway.
  The example assumes enforced TCP port ranges, private Pod networking and one trust domain.
  Traffic inside the example uses HTTP. Provide transport protection in the serving environment.
  Keep ports 8000 and 9256 private. The proxy uses its own engine credential on port 8200.
  Only authenticated gateway traffic, kubelet probes and the operator should reach it.
  The gate's `/iro/ready` requires a current open route and a healthy local rank with no unresolved command.
  Use it for readiness only. A parked rank can return 200 on `/health`.
- Provide the gateway at `http://iro-gateway:8080` or override `--recovery-router`. Mark trusted gateway
  and picker Pods with `iro.llm-d.ai/gateway: "true"`. Configure a decode-only pool for port 8200 and
  respect `llm-d.ai/active-ports`. The picker must restrict the probe to the requested eligible endpoint
  using `X-Llm-D-Pin-Host-Port` and preserve `X-Iro-Pod-Uid` and `X-Iro-Route` on responses to IRO.
  Strip pin headers from external clients and isolate `/iro/routing`. For a gateway serving
  disaggregated requests, use the [PD routing profile](router/README.md) to pin only decode.
- Use `restartPolicy: None`, `startupPolicy: LeaderCreated` and one externally balanced DP rank per Pod.
  Apply the example's gate, launcher, labels and closed annotations to both templates if they differ.
  Mount the Downward API as a directory so the kubelet can refresh the route file.
  A fresh Pod runs [launcher.py](launcher/launcher.py) as PID 1 with a Pod-lifetime `emptyDir`.
  It accepts one launch identity and refuses a second process after an ambiguous start.

Switching to `live` enables `--enable-live-resize` and `--enable-replica-bootstrap`. Only `Recover` decode
groups with verified ownership, compatible launchers and closed templates are eligible. Prefill stays in
observation. Remove the bootstrap flag when initial launch is managed externally. In that case the full
healthy roster must already have verified launcher identities and closed gates.

```sh
kubectl kustomize deploy/enginegroups/live
kubectl -n serving apply -k deploy/enginegroups/live
```

## Inspect a recovery

```sh
kubectl -n serving get enginegroups -o wide
kubectl -n serving get enginegroups -o yaml
kubectl -n serving get events --field-selector involvedObject.kind=EngineGroup
```

The immutable spec binds the parent and LWS names and UIDs plus the role.
Each replica entry is keyed by leader Pod UID and records the leader name, group index and key,
template revision and size. An ordinal alone cannot identify a replaced leader.
The controller reads enrollment and the probe model name from the live owner before acting.
The model annotation selects the inference probe target. Changing it does not reload model weights.
An invalid mode suspends recovery and preserves the binding. Status reports the mode observed for each role.
Each entry records its own admitted roster, any exclusion, and at most one pending action with an ID and deadline.
The reconciler derives the phase from this checkpoint. It uses the current observation, policy and
time to choose the next checkpoint and at most one action per replica. Conditions and Events report
the result. An inconsistent checkpoint blocks recovery with `InvalidCheckpoint`.
The elected reconciler inspects replicas with bounded concurrency and writes their changes together
through the status subresource. A resource version conflict discards the planned dispatches.
Only the writer that records an issued command may send it after a fresh engine and membership check.
A shrink references its worker slot. Growth pins the new standby identity. A fresh manager must confirm
an uncommitted terminal loss again. IRO persists intent before changing routes, launching, issuing FT
commands or deleting a worker. Failed replicas can shrink immediately while another replica grows.

IRO admits one planned drain at a time per LWS. The `maxConcurrentGrowthPerSet` setting
also bounds drains across LWS resources with the same set UID. Each candidate keeps serving
at reduced capacity and writes `growthClaim: Pending`. It then reads a consistent, uncached list of
EngineGroups in the namespace. All claims count, including those on retiring replicas. Within an
LWS, an existing reservation takes priority, with leader Pod UID breaking ties. If reservations
exceed the set limit, admitted claims keep their slots. Pending claims yield in descending EngineGroup
UID order. A candidate waits for a new list within the limit before it records
`growthClaim: Admitted` and the drain together, conditional on the resource version it read.
The last candidate must see all earlier outstanding claims. This also protects against a late write
from an old manager. A lower limit applies to new admissions. A manager Lease elects the active writer.

For an LWS with multiple desired replicas, IRO also keeps a verified serving route on that LWS.
It checks active peers in the same pass before reserving, admitting or authorizing a planned drain.
If none can keep serving, the last candidate releases its unused claim and reports
`WaitingForServingPeer`. A retiring peer or a failed read cannot satisfy this check.
The authorizing pass sends the first close after the status write. After an interruption,
IRO checks peers again before retrying a close on a fully published route. Only the exact closed
stamp for the leader and drain permits IRO to continue a partial close. It retains the issued
claim because the earlier patch can still land. An issued drain waiting for a peer reports
`Blocked=True`. A malformed or foreign standby stamp reports `RoutingChanged` before the first
close. A peer can fail after a check. A single-replica LWS pauses service during both drains.

| Stage for a failed worker | Evidence required to advance |
| --- | --- |
| Confirm | The same terminal worker remains visible across the confirmation window |
| Drain | Gates acknowledge the close, in-flight requests reach zero and survivor engine gauges report idle |
| Pause | Each survivor acknowledges pause or finishes fault cleanup. A conflicting diagnosis blocks the command |
| Shrink | All survivors report completion for the same resize ID and return to serving |
| Serve on three | Direct and pinned eight-token completions verify each survivor. `Available=True` and `FullCapacity=False` |
| Replace | The reduced route is verified again before deleting the original worker by UID and resource version |
| Grow | A new standby appears. IRO claims a growth slot and drains again. Survivors accept one scale-up ID before launch |
| Serve on four | Direct and routed completions verify the restored group. `FullCapacity=True` |

Each drain interrupts new admissions to the affected replica. It serves at reduced capacity while LWS replaces
the worker. Before the first planned gate write, IRO sets `pendingAction.issued`. Until that write
is authorized, a changed standby releases the unused claim and the reduced route stays available.
Once authorized, a delayed gate patch can still arrive. IRO completes the drain and verifies service
again before releasing the claim. Keep another independently routable
replica for continuity. In-flight requests can fail before the fault is detected. Check stream errors and the
finish reason even when HTTP headers report success.

If replacement times out, a verified reduced replica can have both `Available=True` and
`Blocked=True`. A subsequent confirmed leader loss takes precedence over an offline standby.

If LWS creates a replacement during a confirmed shrink, IRO keeps the failed identity in the
checkpoint. A new Pod in the same slot must prove its gate is closed. It stays outside the roster
until the launcher reports a compatible standby and growth succeeds. Check device compatibility
before reporting standby. Configure placement for the required network devices on every replacement.

If an admitted worker disappears, stops or changes identity before IRO records the failed rank,
IRO withdraws only its own recorded route. The new Pod stays untouched. This evidence permits
no shrink or restart. A conflicting route stamp reports `RoutingChanged` until resolved.

After confirmed leader loss or a second terminal loss, IRO withdraws the admitted route and blocks the
replica for reconstruction. The withdrawal records the exact offer and closes its gates, including ones
partway through a drain. An unreachable peer cannot veto a close when the exact terminal members
are independently confirmed. A closed route alone cannot authorize a resize. Changed identities and unproven
command outcomes block automatic repair. Check `status.replicas[].pendingAction` and the replica's `Blocked`
reason before intervening. A second confirmed loss before resize or during verification releases any growth claim
and keeps the group closed. If the resize receipts are complete but peers have yet to recover,
the reason is `AwaitingHealthyMembers`. After the deadline it becomes `UnhealthyAfterResize` and
the controller continues checking for recovery without replaying the command.
An issued resize with an unknown outcome retains its checkpoint and any growth claim until the outcome is known
or the original participants have been removed.

Use a fresh installation for this draft. Quiesce older draft managers and groups before replacing the
CRD and policy together. The API requires one LWS owner per object. It has no conversion for existing per-replica objects.

Edit [iro-config](base/config.yaml) to tune timeouts and the per-set limit. IRO watches the ConfigMap.
The controller rechecks live settings before acting. Existing actions keep their IDs and deadlines.
Transient API errors retry without retracting a route. Allow time for gate projection and drainage.
Invalid or missing settings suspend forward actions. A recorded withdrawal can still close the matching route.
Keep the live Role in place until any withdrawal finishes. Applying the base alone does not remove live RBAC.

## Local checks

```sh
make enginegroup-api
make build
make test
make lint
```

The [controller flow tests](../../internal/workload/lws/discovery/flow_test.go) use a fake API server
client and simulated HTTP peers. They exercise the real reconciler, status writes, FT adapter, budget
and route verifier. A live LWS deployment and GPU runtime require separate qualification.
