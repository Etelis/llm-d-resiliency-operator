# Namespace IRO for LeaderWorkerSet

This draft runs one IRO Deployment per namespace. Its elected manager watches every enrolled
DisaggregatedSet and standalone LeaderWorkerSet (LWS) there. It creates one namespaced
[EngineGroup](crds/iro.llm-d.ai_enginegroups.yaml) for each observed LWS replica.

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

The observer polls `/v1/fault_tolerance/status` and `/health`. A changed sample enqueues the group key.
Only the reconciler updates status. A missing FT endpoint leaves engine health unknown.
The base assumes unauthenticated observation. For keyed engines, mount a Secret and set `--vllm-api-key-file`.
Keep the engine container name `engine` or set `--recovery-container`.

Manual and automatic scaling stay with the workload controllers. With two leaders, four leaders, then one
leader, the settled EngineGroup count follows 2, 4, 1. IRO never changes the desired replicas or group size.
A replacement leader UID creates a new group. A replacement worker rejoins the existing group.
Removing enrollment suspends an active checkpoint. Set `Observe` to pause recovery while retaining visibility.
A live manager keeps authenticated reads only for matching, previously admitted gated decode ranks.
Other observation targets get unauthenticated probes. An inaccessible rank reports unknown.
Pausing recovery does not undo a drain or a dispatched command. IRO can still withdraw a provisional route.
Re-enable `Recover` on the same owner to continue from the checkpoint. Keep the live Role until cleanup finishes.

### Read the group

`kubectl get eg` displays the conditions and current action. `Available=True` with `FullCapacity=False`
means verified service on fewer ranks. `Blocked=True` means the operator cannot safely advance.
The reason on `Blocked` describes the hold or the current progress when unblocked. The reason on
`Available` summarizes engine health. In observation mode the manager makes no routing guarantee,
so both capacity and availability are unknown. Each condition carries its observed generation.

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

The immutable spec binds the parent and LWS UIDs, group index and key, revision, leader, role and size.
The controller reads enrollment and the probe model name from the live owner before acting.
The model annotation selects the inference probe target. Changing it does not reload model weights.
An invalid mode suspends recovery and preserves the binding. Status reports the mode observed for each role.
Status records one admitted roster, any exclusion, and one pending action with its identity and deadline.
A shrink references its worker slot. Growth pins the new standby identity. A fresh manager must confirm
an uncommitted terminal loss again. IRO persists intent before changing routes, launching, issuing FT
commands or deleting a worker. Failed replicas can shrink immediately while another replica grows.

The `maxConcurrentGrowthPerSet` setting limits planned drains per set UID. Each candidate keeps serving
at reduced capacity and writes `growthClaim: Pending`. It then reads a consistent, uncached list of
EngineGroups in the namespace. Every claim counts, including pending and terminating groups. If the limit
is exceeded, the candidate clears only its own pending claim and retries. Otherwise it records
`growthClaim: Admitted` and the drain together, conditional on the resource version it read.
The last candidate must see all earlier outstanding claims. This also protects against a late write
from an old manager. A lower limit applies to new admissions. A manager Lease elects the active writer.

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

Each drain interrupts new admissions to that group. The group serves at reduced capacity while LWS replaces
the worker. Before the first planned gate write, IRO sets `pendingAction.issued`. Until that write
is authorized, a changed standby releases the unused claim and the reduced route stays available.
Once authorized, a delayed gate patch can still arrive. IRO completes the drain and verifies service
again before releasing the claim. Keep another independently routable
replica for continuity. In-flight requests can fail before the fault is detected. Check stream errors and the
finish reason even when HTTP headers report success.

If replacement times out, a verified reduced replica can have both `Available=True` and
`Blocked=True`. A subsequent confirmed leader loss takes precedence over an offline standby.

If an admitted worker disappears, stops or changes identity before IRO records the failed rank,
IRO withdraws only its own recorded route. The new Pod stays untouched. This evidence permits
no shrink or restart. A conflicting route stamp reports `RoutingChanged` until resolved.

After confirmed leader loss or a second terminal loss, IRO withdraws the admitted route and blocks the
group for reconstruction. The withdrawal records the exact offer and closes its gates, including ones
partway through a drain. An unreachable peer cannot veto a close when the exact terminal members
are independently confirmed. A closed route alone cannot authorize a resize. Changed identities and unproven
command outcomes block automatic repair. Check `status.pendingAction` and the `Blocked` condition's
reason before intervening. A second confirmed loss before resize or during verification releases any growth claim
and keeps the group closed. If the resize receipts are complete but peers have yet to recover,
the reason is `AwaitingHealthyMembers`. After the deadline it becomes `UnhealthyAfterResize` and
the controller continues checking for recovery without replaying the command.
An issued resize with an unknown outcome retains its checkpoint and any growth claim until the outcome is known
or the original participants have been removed.

Use a fresh installation for this draft. Quiesce older draft managers and groups before replacing the
CRD and policy together. The earlier repair Lease and status schema are incompatible with this version.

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
