# One LWSRecovery per LeaderWorkerSet

Run one elected IRO manager per serving namespace. Each enrolled LeaderWorkerSet (LWS)
owns one `LWSRecovery`. Its status holds a recovery checkpoint for each replica, keyed by
the leader Pod UID. Discovery reads the LWS and its leaders, then inspects workers for
replicas due for a check. The reconciler owns the recovery object and its lifecycle.

If a worker fails in decode replica D0, IRO can repair D0 while D1 keeps serving.
Scaling adds or retires checkpoints. A replacement leader gets a new checkpoint even
if its Pod name stays the same.

![One namespace manager tracks prefill and decode replicas in separate LWSRecoveries.](../figures/lws-enginegroups.svg)

## Engine plugin contract

The engine plugin observes each replica and proposes one recovery step. IRO checks ownership
and disruption limits, saves the decision, then rechecks live state before acting.

| Interface | Responsibility |
| --- | --- |
| `Observer` | Read member health and native recovery progress. |
| `Planner` | Choose the next step from observations and the checkpoint. |
| `ActionExecutor` (optional) | Send an authorized native command. |
| `Verifier` | Confirm that the proposed members can serve inference. |

A new manager checks the outcome of an issued command before proceeding. If delivery is
uncertain, it holds the operation to avoid sending it twice.

## What happens when a worker fails?

| Situation | IRO response |
| --- | --- |
| A vLLM rank stops answering | Start a 75-second diagnosis timer. If the rank stays unreadable, withdraw the replica's recorded ports and ask the LWS owner to rebuild it. |
| One vLLM worker is confirmed dead | Pause survivors as needed, shrink and verify the smaller group. Service can resume at reduced capacity. Automatic scale-up is unsupported. |
| An SGLang worker restarts in the same Pod | Let Elastic EP handle the rejoin. Verify the original membership and directed inference before reporting recovery. |

A timeout alone cannot prove a rank is dead. Only the vLLM plugin issues recovery commands.
The [native recovery scenarios](enginegroup-scenarios.md) show both paths step by step.

## Routing and admission

Kubernetes starts the Pods. IRO advertises verified membership through
`llm-d.ai/active-ports`. The endpoint picker filters by native health. The engine controls
request admission because routing updates can lag and streams can remain open.

## Rollout

The [implementation](https://github.com/llm-d-incubation/llm-d-resiliency/pull/144) is opt-in.
Start in `Observe`. Enable `Recover` for qualified decode LWSs. Prefill stays in observation.

See [LWSRecovery operations](enginegroup-operations.md) for configuration, checkpoint fields,
routing guarantees, disruption policy and rollout checks.
