# Namespace IRO for LeaderWorkerSet

This draft runs one IRO Deployment per namespace. Its elected manager watches every enrolled
DisaggregatedSet and standalone LeaderWorkerSet (LWS) there. It creates one namespaced
[LWSRecovery](crds/iro.llm-d.ai_lwsrecoveries.yaml) for each enrolled LWS. The LWS owns the object and gives it its name.

### Upgrading from the EngineGroup draft

The new CRD does not convert existing checkpoints. Let pending actions settle, remove enrollment
and let the previous controller finish withdrawing ports and finalizing its EngineGroups. Confirm
they are gone before stopping that controller. Install the new CRD and RBAC, then re-enroll in
`Observe` and verify membership before enabling recovery. Never run both writers on the same LWS.

## Choose a profile

| Profile | Engine access | Pod permissions |
| --- | --- | --- |
| [base](base) | Read engine status and health | Read |
| [live](live) | Send native recovery requests to opted-in decode replicas and advertise their members | Read, patch and request eviction |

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
kubectl -n serving get lwsrecoveries -w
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

The LWS itself names its engine with `iro.llm-d.ai/engine: vllm` or `iro.llm-d.ai/engine: sglang`.
There is no default, and any other value reports `UnknownEngine`. In a DisaggregatedSet, set the
annotation under `spec.roles[].metadata.annotations` so that the controller copies it to the child LWS.

One controller reconciles the LWS namespace and name. It watches the LWS, its LWSRecovery,
member Pods, the optional parent and `iro-config`. Pod readiness changes come from the kubelet.
Discovery reads enrollment, desired replicas and verified leaders for the LWS. It resolves
worker topology separately for each due replica. The reconciler owns the LWSRecovery lifecycle.
An unavailable parent pauses decisions without treating the LWS as scaled to zero. Disruption
policy checks autoscaler protection before a growth reservation and again before dispatch.

The reconciler also reads the engine's status API because a running Pod can change engine state
without a Kubernetes update. `RequeueAfter` schedules the next check.
The defaults are 3 seconds during normal service and 500 milliseconds during recovery. Confirming
a terminal worker requires a second read of that instance starting at least 2 seconds after
the first reply. The manager selects up to eight due replicas per pass. It gives overdue confirmations
and withdrawals priority while reserving turns for ordinary observations. Each replica has a separate
next check. An individual slow call can still delay the other jobs in its batch.
An unavailable endpoint leaves the engine state unknown. Events report transitions for operators.

Observation sends no credentials. An engine that requires a key for its status API reports unknown in the
base profile and in `Observe` mode, even when a key file is configured. The manager sends a key only to a
group that is eligible for `Recover`. Keep the engine container name `engine` or set `--recovery-container`.

Manual and automatic scaling stay with the LWS and parent controllers. For example, these are the
settled counts for one enrolled LWS with four Pods per replica.

| LWS replicas | Pods | LWSRecoveries | Entries in `status.replicas` |
| --- | --- | --- | --- |
| 2 | 8 | 1 | 2 |
| 4 | 16 | 1 | 4 |
| 1 | 4 | 1 | 1 |
| 0 | 0 | 1 | 0 |

During a scale change, unchanged published members keep their ports while the LWS and parent status
catch up. A fresh check of the published cohort can keep availability true. Full capacity and disruptive
actions wait for a stable LWS. A standalone rolling update may publish its verified target revision
so the next replica can start.

### Protect service during planned interruptions

A planned interruption takes a healthy replica out of service. Neither built-in plugin requests one.
The controller applies this policy to any plugin that does. It requires a verified peer on the same LWS
revision with no disruption claim, and checks that peer again after saving the authorization.
Recovery from an engine fault or a confirmed worker loss skips this check, because the replica has
already stopped serving.

To accept an interruption of a single replica, set `iro.llm-d.ai/allow-single-replica-drain: "true"`
on the owner. Only a settled single replica can use this exception. Remove it before resuming a
continuity requirement. For a DisaggregatedSet, planned interruptions require the target revision, a
settled role count for this LWS, no active canary and no updating slices. Split roles and layouts where
the parent role count spans several LWS objects wait for manual coordination.

The live Role can list namespace HPAs and read a
[role scaler](https://lws.sigs.k8s.io/docs/concepts/disaggregatedset/role-scaler/).
For an externally scaled role, the scaler must still target the observed count and have a matching
HPA. For an ordinal LWS the HPA minimum must retain both the interrupted and serving ordinals.
For hash groups it must cover the entire LWS. A failed check reports `WaitingForScaleProtection`.
Keep these floors and LWS identities stable through recovery. IRO cannot reserve capacity
against manual changes, new scalers or another failure. Size the surviving replicas for the load.

During an in-place rolling update of a standalone LWS, a new replica may need to serve before
the next one can roll. IRO checks that the LWS and leader StatefulSet have observed their
generations and agree on the desired count. The leader Pod must match the StatefulSet update
revision and the LWS template revision. Use zero surge for this path. Deployment-backed
leaders and LWS resources managed by a DisaggregatedSet wait for the full LWS revision.
When a DisaggregatedSet creates a new LWS for a rollout, the old and new LWS each own an
LWSRecovery until the old LWS is removed.

If a membership change does not advance, compare the LWS replica counts and observed generation,
then check the leader StatefulSet revision. An older replica can wait indefinitely if the new
revision never becomes ready. Resolve the rollout or roll back the owner template before
expecting recovery to advance on that replica.

IRO never changes the desired replicas or group size. A replacement leader gets a fresh entry.
A replacement worker stays outside the membership of its entry until the engine plugin proves that
the running group has accepted it.

### Retirement and capacity

Deleting the LWSRecovery or its LWS, losing a leader or scaling to zero starts retirement.
The manager clears `llm-d.ai/active-ports` on each Pod it recorded, matched by UID. A successor with the
same name is never patched. If its annotation is absent or lists a port, retirement reports
`RoutingChanged`. Each original participant, including an excluded worker, must be isolated before the
manager drops the row, its claim or the finalizer. Clearing the annotation does not stop the process or
its open requests.
A missing Pod or a new UID does not establish process exit. Keep the manager and its
live permissions running. The blocked message names an unresolved Pod and UID. If terminal evidence
was missed, a trusted status writer must verify isolation out of band and record only the confirmed
original UIDs in `retirement.isolatedPodUIDs`. Restrict status writes accordingly.

Enrollment reserves space for repairs and retirement within a 1 MiB object budget. It charges
existing rows first. It reserves 16 KiB for summary and overhead, 20 KiB per new row for engine
state and one command, and 1,408 bytes per member including a spare identity. Encoded identity fields
are bounded. `EnrollmentLimited=True` reports unmanaged replicas. Their Pods keep empty active
ports. Reduce the number of replicas per LWS before adding capacity. Measure with production metadata and API
limits before deployment. An already oversized object may need manual intervention.

Removing enrollment starts retirement. Re-enrollment waits for the old checkpoint to clear.
Set `Observe` to pause forward recovery while retaining visibility.
Pausing recovery does not undo a dispatched command or clear published ports. Re-enable `Recover` on the
same owner to continue from the checkpoint. Keep the live Role until cleanup finishes.

### Read the group

`kubectl get lwsr` shows observed and serving replica counts. At the LWS level,
`Available=True` means at least one replica passed its last engine check with its ports published. `FullCapacity=True`
requires all desired replicas to serve at full size. `Blocked=True` flags a hold on any replica.
In observation mode IRO makes no routing guarantee. Each condition carries its observed generation.

Check `status.replicas[].verifiedAt` before relying on a serving condition, including when the
controller is offline. `healthTTL` bounds the age of a verification that can cover a peer. Neither
condition proves that a client request reached the replica through the gateway.

Read `status.replicas[]` for individual conditions, the admitted members, a pending action
and any growth claim. A healthy replica can keep serving while its sibling is blocked.

```sh
kubectl -n serving get lwsr decode -o jsonpath='{range .status.replicas[*]}{.leaderPodName}{"\t"}{.pendingAction.kind}{"\t"}{.conditions[?(@.type=="Blocked")].reason}{"\n"}{end}'
```

### Live recovery prerequisites

The [decode example](examples/decode.yaml) is a standalone template with two four-Pod replicas that starts
the released engine image directly. It requests eight GPUs in total. The live overlay deploys the
manager only. Provision the following before enrolling the example.

- Configure model storage, shared memory and interconnects for the cluster. Each rank needs a usable
  transport to every other rank. The image must provide the selected all-to-all backend. The pinned
  model snapshot must stay readable, because survivors reload expert weights from it.
- Create the Secret `iro-engine-key` with a `token` key. The engine requires it for `/v1` requests and
  the manager uses it for recovery requests. Administrators control enrollment, LWSRecovery writes, Pod
  labels and Secret mounts.
- Restrict the gateway to inference paths such as `/v1/completions` and `/v1/chat/completions`.
  The engine serves its recovery API on the same port and accepts the same key. A route for every path
  would let a client pause or resize a replica.
- Adapt the [NetworkPolicies](live/networkpolicy.yaml) to the CNI, DNS, Kubernetes API, gateway and
  engine port. The example assumes enforced TCP port ranges, private Pod networking and one trust domain.
  Traffic inside the example uses HTTP. Provide transport protection in the serving environment.
  Mark trusted gateway and picker Pods with `iro.llm-d.ai/gateway: "true"`.
- Run the endpoint picker with the [example configuration](epp-config.yaml) and
  `--allow-experimental-plugins=true`. List the inference port in the InferencePool target ports.
- Use `restartPolicy: None`. For vLLM, use one data parallel rank per Pod. Set `llm-d.ai/active-ports: ""` on
  the worker template, and on the leader template if there is one. A template or Pod without the
  annotation holds recovery, because the picker serves every pool port of such a Pod.
- Set `VLLM_KEEP_ALIVE_ON_ENGINE_DEATH=1` in the vLLM container. Keeping the API server running lets
  `/health` report engine-core death with HTTP 503. A refused connection alone cannot establish that
  the engine died. A paused core can still return HTTP 200 on this route.
- Omit a liveness probe that restarts a parked engine. Such a restart turns a fault the engine can recover
  from into a lost rank.

Switching to `live` enables `--enable-live-resize`. Only `Recover` decode groups with verified ownership
and closed templates are eligible. Prefill stays in observation.

```sh
kubectl kustomize deploy/enginegroups/live
kubectl -n serving apply -k deploy/enginegroups/live
```

### Engine support

| Engine | After a confirmed worker loss | Return to full size |
| --- | --- | --- |
| vLLM 0.36.0 | Pauses the healthy survivors, then sends `scale_down` for the lost rank to all of them | Requires a new replica |
| SGLang 1.0.1 | Keeps the recorded membership and reports the service as unverified. Sends no command | One worker restarted in its own Pod is accepted after every rank answers a directed completion. Any other loss requires a new replica |

A replacement Pod starts from the same LWS template as the original. A vLLM replacement cannot join the
running group and stays closed. SGLang has a native recovery mode on the Mooncake backend
(`--elastic-ep-join-mode recover`), and its upstream test is disabled as flaky. A first start does not use that
flag, so an unchanged template does not trigger it. SGLang serves the whole group from its leader, and only
the leader advertises a port. Set `--sglang-api-port` and the NetworkPolicy port to match.

For SGLang, set the Pod label `llm-d.ai/engine-type: sglang` on both leader and worker templates.
The picker uses this label to select the SGLang metrics extractor. Without it the extractor defaults
to vLLM. The separate LWS annotation `iro.llm-d.ai/engine: sglang` selects the recovery plugin.

The SGLang plugin checks `/ready` on the leader and `/health` on every worker before reading
`/server_info`. This collective can block during a loss. A rejoin requires the same worker Pod and address,
a new container ID, an increased restart count and unchanged peers. The worker must still have an explicit
empty port list. After confirmation, IRO reads the full scheduler state again, checks
`/is_scaling_elastic_ep` for conflicting resize evidence, and requires a directed completion from each
data parallel rank. A timeout, an inactive rank or an incomplete reply leaves the old membership in place
and service unverified. IRO issues no SGLang command.

A second failure during a vLLM shrink can prevent verification of the surviving cohort. IRO records a
proven native removal in the engine checkpoint without changing the admitted roster. If the removed Pod
then disappears before verification, IRO cannot confirm that membership change. It keeps service
unverified, leaves the roster unchanged and never replays the removal. Replace the replica through the
LWS controller if it cannot recover.

## Inspect a recovery

```sh
kubectl -n serving get lwsrecoveries -o wide
kubectl -n serving get lwsrecoveries -o yaml
kubectl -n serving get events --field-selector involvedObject.kind=LWSRecovery
```

The immutable spec binds the parent and LWS names and UIDs plus the role.
Each replica entry is keyed by leader Pod UID and records the leader name, group index and key,
template revision and size. An ordinal alone cannot identify a replaced leader.
The controller reads enrollment, the engine and the served model name from the live owner before acting.
Changing the model annotation does not reload model weights and reports `InvalidCheckpoint`.
An invalid mode suspends recovery and preserves the binding. Status reports the mode observed for each role.
Each entry records its own admitted roster, any exclusion, and at most one pending action with an ID and deadline.
The reconciler derives the phase from this checkpoint. It uses the current observation, policy and
time to choose the next checkpoint and at most one action per replica. Conditions and Events report
the result. An inconsistent checkpoint blocks recovery with `InvalidCheckpoint`.
The elected reconciler inspects replicas with bounded concurrency and writes their changes together
through the status subresource. A resource version conflict discards the planned dispatches.
The writer rechecks the engine and membership after saving authorization. It never resends a command
whose outcome is unknown. An incident has eight attempts and a deadline of `growthTimeout`, and each action
expires after `actionTimeout`. Verified service with published ports ends the incident. A fresh manager must
confirm an uncommitted terminal loss again.

For an admitted vLLM replica with no pending action, an unreadable rank or an engine stuck
in diagnosis starts `diagnosisTimeout` (default 75s). The per-replica `diagnosisDeadline`
survives elections. Update the CRD before installing this manager so the API persists the deadline.
On expiry, IRO sets `Blocked=True` with `DiagnosisTimedOut`, attempts to withdraw the recorded
ports and emits a `ReconstructionRequired` warning. Check for `DiagnosisWithdrawalFailed` and
isolate the old processes before rebuilding a persistently stalled replica. IRO keeps observing.
Verified service clears the timer. Silence alone never authorizes eviction or shrink.

The `maxConcurrentGrowthPerSet` setting bounds planned interruptions across LWS resources with the same
set UID. A candidate writes `growthClaim: Pending` and then reads a consistent, uncached list of
LWSRecoveries in the namespace. All claims count, including those on retiring replicas. It records
`growthClaim: Admitted` only when that list is within the limit.

| Stage for a failed worker | Evidence required to advance |
| --- | --- |
| Observe | A timeout, a failed probe or a missing Pod changes no membership |
| Confirm | The kubelet records the exit of the exact admitted container, and it holds across the confirmation window |
| Recover | The engine plugin reads the outcome of its own request, or of native recovery, from the engine |
| Verify | A direct completion on the remaining members |
| Publish | A fresh read shows empty ports on the excluded Pod and the recorded port on every member |

The picker handles temporary failures. It drops Pods that are not ready and skips endpoints that keep
failing. IRO leaves their ports in place. The picker's [health filter](epp-config.yaml) keeps every
candidate when all of them fail, so the engine has to refuse requests while it is faulted or paused.
vLLM returns HTTP 503 in that state. A successful scrape that omits a health metric can leave
its previous value cached. Do not use that value to confirm recovery. The controller uses fresh engine
observations and direct inference probes instead. A hung backend that still exposes fresh metrics
and reports healthy can receive requests even when generation stalls. An all-unhealthy pool can
also receive traffic. Use request timeouts and treat the picker as a routing filter, without assuming
it can prove that a request will complete.

IRO changes `llm-d.ai/active-ports` one Pod at a time and closes ports before it opens any. Each patch tests
the Pod UID, resource version and current value. The picker watches the annotation without
acknowledging it. A request can still reach a Pod shortly after its port is cleared, and open streams
continue until the engine ends them. Clients that call a Pod or Service directly bypass the annotation.

A container restart can leave the old port on the same Pod. In `Recover`, a new container ID and higher
restart count cause IRO to close only that Pod's recorded offer, including while a command is unresolved.
A restart alone never authorizes shrink. Between the restart, the controller's next successful check and
the picker observing the patch, the replacement process can still receive requests. The engine must gate
admission during startup. An unrelated Pod UID or another writer's port is left untouched.

The serving port is fixed for each admitted process. Changing its configuration does not migrate a
published offer. Withdraw the old replica before switching ports so that IRO can still recognize its
recorded value.

If an admitted worker disappears or its Pod is replaced before its exit was recorded, IRO holds the
replica and leaves the new Pod untouched. That evidence permits no shrink. An unexpected port value reports
`PublicationDeferred` until it is resolved. A lost leader or a second lost worker blocks the replica for
reconstruction.

A manager that lost its Lease can have a Pod patch in flight. The next pass of the new manager closes a port
that this patch opened. Between the two writes the picker can select that Pod.

The manager requests `pods/eviction` only when a plugin asks to replace an excluded worker. It backs off
on a denied eviction. Check the disruption budget, including its unhealthy Pod policy, if
`DisruptionBudgetDenied` persists. The manager never falls back to a direct delete. The budget governs
eviction only.

Check `status.replicas[].pendingAction` and the replica's `Blocked` reason before intervening. An issued
command with an unknown outcome retains its checkpoint until the outcome is known or the original
participants have been proven isolated.

Use a fresh installation for this draft. Quiesce older draft managers and groups before replacing the
CRD and policy together. The API requires one LWS owner per object. It has no conversion for existing per-replica objects.

Edit [iro-config](base/config.yaml) to tune timeouts and the per-set limit. IRO watches the ConfigMap.
The controller rechecks live settings before acting. Existing actions keep their IDs and deadlines.
Transient API errors retry and leave published ports in place. Invalid or missing settings suspend forward
actions. Retirement can still clear recorded ports.
Keep the live Role in place until any withdrawal finishes. Applying the base alone does not remove live RBAC.

## Local checks

```sh
make enginegroup-api
make build
make test
make lint
```

The [discovery tests](../../internal/workload/lws/discovery) run the real reconciler and Pod patches against a
fake API server. `TestLifecycleAPI` uses a real API server when `KUBEBUILDER_ASSETS` points to its binaries.
A live LWS deployment and GPU runtime require separate qualification.
