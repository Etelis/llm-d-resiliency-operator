# Native recovery scenarios

## vLLM worker loss

Use vLLM v0.36.0 with `--enable-fault-tolerance`, external load balancing, one data-parallel
rank per Pod and `restartPolicy: None`. [Native scale-down][vllm-ft] requires expert load balancing
with redundant experts. Configure the engine's `--api-key` and the manager's `--vllm-api-key-file`.
Set `engine_recovery_timeout_sec` above the action budget. Its 120-second default can let a parked
engine [exit][ft-timeout] before the default three-minute action deadline.

If an admitted rank stops answering or stays in diagnosis, the first `Diagnose` decision saves
`diagnosisDeadline` on the replica. The default `diagnosisTimeout` is 75 seconds. Repeated reads and
manager restarts preserve the original deadline. A confirmed terminal loss still follows the
normal recovery path. Verified service clears the timer.

If diagnosis persists at expiry, IRO reports `Blocked=True` with reason `DiagnosisTimedOut`,
requests reconstruction from the workload owner and withdraws the replica's recorded ports.
The controller keeps observing. A verified recovery can restore the ports. A timeout alone
authorizes neither eviction nor shrink.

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

## SGLang Elastic EP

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
