# SGLang Elastic EP

The [LWSRecovery reference](../../proposals/enginegroup-scenarios.md#sglang-elastic-ep) uses a
namespace recovery plugin for SGLang v1.0.1. The single-group controller has a separate engine
contract. SGLang owns expert rank recovery. IRO observes the runtime, checks membership and
reports what it can verify. The plugin cannot issue a scale command or request a Pod replacement.

## Deployment

The leader serves inference for all data-parallel (DP) ranks. Only the leader advertises
`--sglang-api-port` (default 30000). Workers have an explicit empty `llm-d.ai/active-ports`
annotation even when their ranks contribute to generation. Label the Pods
`llm-d.ai/engine-type: sglang` for the picker's metrics mapping.

Use `--elastic-ep-backend mooncake` and `--moe-a2a-backend mooncake`. Omit `--max-ep-size`.
The [native fault recovery path][runtime] requires a group that has never resized. The leader
reports node rank zero and the configured model. The plugin checks this layout.

| Setting | Requirement |
| --- | --- |
| `--nnodes` | At least two. Match the Pod count of this replica. |
| `--dp-size` | One |
| `--attn-dp-size` | At least one DP rank per node, evenly divided among nodes |
| `--tp-size` | A positive multiple of the attention DP rank count |

A returning worker needs `--elastic-ep-join-mode recover`. Omit that option on initial startup.
The workload must arrange the correct startup mode and preserve rendezvous addresses and ports.
An ordinary LWS restart repeats the template and cannot by itself establish these prerequisites.
The manager cannot inspect the worker's effective startup mode. Treat native rejoin as experimental.
The [upstream recovery test][test] is disabled as flaky.

## What a status read can establish

The [leader's server information][info] includes scheduler state for the running configuration.
The control request [waits for all DP ranks][fanout] regardless of the local control broadcast
setting. If a node fails during a read, the [upstream communicator][lock] can keep waiting and
block subsequent calls. A timeout on IRO's side cannot release that lock.

The driver checks leader readiness and worker health before requesting status. It reads the
[API server's resize state][resize] on each healthy pass. It can reuse a complete, healthy
`/server_info` response for the exact same set of containers. A container change requires a
new read. After an unanswered read, the driver backs off for a minute for that set of containers.

The [scheduler's mask signal](../../proposals/enginegroup-scenarios.md#sglang-elastic-ep) describes
a group. It cannot identify the failed worker. A worker's health endpoint reports startup progress.
An inactive-rank response can also reflect a planned drain. Never infer a worker exit from these
signals alone. Detection and recovery can depend on forward passes, so an idle group can lag the fault.

## Verification

A worker can restart inside its original Pod. The controller accepts a new container identity
only after it verifies the entire replica.

1. Confirm a higher restart count and different, nonempty container ID across the confirmation
   window. Check that the slot, Pod name, UID and address are unchanged. Both member records
   must have port zero and the Pod must have explicitly empty active ports.
2. Keep every other identity unchanged. Require the leader ready and all workers healthy.
   Reject any pending action, excluded member or disruption claim. The advertised ports must
   already match the entire roster.
3. For this restart, `Verify` reads both `/is_scaling_elastic_ep` and `/server_info` again
   and runs the planner on the fresh replies. A cached report from before confirmation
   cannot qualify the restart. Require an idle API server at full width with no pending size,
   operation ID, error, retired ranks or ranks safe to terminate. Require one scheduler entry
   per DP rank, each at full width, idle and free of masks, pending changes and errors.
4. If the planner still returns `Ready` for exactly the requested roster, direct a generation
   to each DP rank. Check the returned rank and completion. Inspect live identities again
   before recording the new container. A failure at any point leaves service unverified
   and the original membership intact.

| Evidence for one worker | Next step |
| --- | --- |
| Status stalls while the worker is down | Keep the original identity. |
| Its container changes in place | Confirm the restart. Require fresh evidence for the entire replica. |
| A generation result is missing | Wait. A successful response from another rank cannot substitute. |
| Every rank verifies and the live workload still matches | Record the new container under the original leader UID. |

[example lws-worker-restart]: ../../scenarios/lws-worker-restart.json

## API reference

| Request | Recipient | Evidence |
| --- | --- | --- |
| `GET /ready` | Leader | API readiness |
| `GET /health` | Worker | [Worker health server][health] responding on the node port |
| `GET /is_scaling_elastic_ep` | Leader | Current resize state. A false result can coexist with a fault. |
| `GET /server_info` | Leader | Served model, launch layout and `internal_states` from schedulers |
| `POST /generate` with `routed_dp_rank` | Leader | Check the [returned DP rank][rank], eight completion tokens and a length finish |

Configure `--sglang-api-key-file` with a key accepted by the leader's protected endpoints.
When an admin key protects the resize endpoint, an inference key alone can leave status unreadable.
The worker health server uses plain HTTP even when the leader uses TLS. The manager sends no key
to worker health endpoints.

[runtime]: https://github.com/sgl-project/sglang/blob/v1.0.1/python/sglang/srt/model_executor/model_runner.py#L2863-L2885
[test]: https://github.com/sgl-project/sglang/blob/6a769e70431b103248d5524e13a8c78b04f1ecf8/test/registered/ep/test_elastic_recover.py
[info]: https://github.com/sgl-project/sglang/blob/v1.0.1/python/sglang/srt/entrypoints/http_server.py#L917-L951
[lock]: https://github.com/sgl-project/sglang/blob/v1.0.1/python/sglang/srt/managers/communicator.py
[resize]: https://github.com/sgl-project/sglang/blob/v1.0.1/python/sglang/srt/managers/tokenizer_manager.py#L5179-L5199
[fanout]: https://github.com/sgl-project/sglang/blob/v1.0.1/python/sglang/srt/managers/tokenizer_control_mixin.py#L230-L244
[health]: https://github.com/sgl-project/sglang/blob/v1.0.1/python/sglang/srt/entrypoints/server_utils.py#L252
[rank]: https://github.com/sgl-project/sglang/blob/v1.0.1/python/sglang/srt/managers/tokenizer_manager.py#L4077
