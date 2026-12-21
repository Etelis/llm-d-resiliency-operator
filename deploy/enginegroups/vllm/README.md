# Experimental vLLM image

This Linux amd64 profile combines the Python source from
[vLLM PR 68379](https://github.com/vllm-project/vllm/pull/68379) at
[08ff623d](https://github.com/vllm-project/vllm/commit/08ff623d169e4384c25e5289644deaa708c5d015)
with native extensions from the pinned 0.35.0 image. [The build](Dockerfile) checks the source
and wheel hashes. Requalify the Python and native interfaces together before changing any pin.

From the repository root, build the image and run the fault-handler and elastic EP tests.

```sh
docker build --platform linux/amd64 -t vllm-ft:local deploy/enginegroups/vllm
docker run --rm --entrypoint python3 -e PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 vllm-ft:local \
  -m pytest -q -p no:cacheprovider /opt/iro-ft/test_engine_core_sentinel.py \
  /opt/iro-ft/test_elastic_ep_executor.py
```

[The downstream patch](fault-tolerance.patch) applies to that source revision. It closes request
admission before fault cleanup, terminates queued and active generation under the fail policy,
preserves control messages and publishes scheduler gauges before the engine parks. Otherwise
stale running or waiting counts can keep the group in `AwaitingDrain`. A peer can return HTTP
success headers before a stream fails. Consume terminal errors and avoid replaying partial text.

Use the [launcher and gate](../examples/decode.yaml) with one external-LB rank per Pod.
IRO sends the FT `pause` instruction to healthy survivors through `/v1/fault_tolerance/apply`.
It waits for a pause acknowledgment or evidence that a peer has already faulted. Reconfiguration
and verified routing restore service. The standalone development endpoints `/pause` and
`/resume` are unnecessary. Leave development mode disabled.

The example uses NIXL EP for expert dispatch and PyNCCL for expert transfers. Configure the
fabric and memory-lock limit for the actual devices assigned to each Pod. Confirm peer
connectivity in both directions. A replacement must have the same connectivity as its peers.
The image supplies neither a model checkpoint nor cluster networking.

## Reconnecting NIXL EP after a Pod replacement

Set `IRO_NIXL_REBUILD_ON_REJOIN=1` on every decode rank before starting the group. The
[example](../examples/decode.yaml) uses this profile. Each survivor registers a fresh buffer
for the new Pod addresses on the new coordination store. Peers keep their metadata until all
ranks finish connecting. The ranks check their buffer layouts on the new store, then send
tagged BF16 tokens to the first and last local expert of every peer and verify the replies.
These checks run during startup and rejoin. The old buffer stays active until the local switch.
An old dispatch handle cannot complete against the new buffer.

This opt-in path only restores the original external load balancing layout. Use one EP rank
per DP worker, eager execution, synchronous scheduling and no dual batch overlap. Reserve
enough GPU and registered memory for a second EP buffer on each survivor during rejoin.
The probe supports up to 256 ranks. The per-rank token limit must exceed the rank count
and be a multiple of four. The five-minute budget bounds store waits during each exchange.
It cannot interrupt a native operation that has stalled.
Rebuilding does not repair missing devices or an unreachable peer. A local mask check
only confirms mask programming. IRO must wait for the engine acknowledgments and successful
generation on every rank before publishing the group. An unresolved reconfiguration keeps
the route closed and requires investigation.
