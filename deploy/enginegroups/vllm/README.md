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

The [recovery overlay](protocol.patch) and [receiver](iro_protocol.py) require a single frontend
and one local rank per Pod. A request identifies the launch, current epoch, ordered roster digest,
target and deadline. The receiver persists a receipt before accepting work and checks the epoch
again at execution. Keep the launch state directory for the life of the Pod. Losing the frontend
with an unresolved operation requires isolation. Every survivor must reach local preparation
before the joining process can start. The new roster must agree across the group before verification.

Run the CPU check with Python 3.14 and the pinned source archive from the Dockerfile.

```sh
python3 -B deploy/enginegroups/vllm/check_protocol.py /path/to/vllm-src.tgz
```

Use the [launcher and gate](../examples/decode.yaml) with one external-LB rank per Pod.
IRO sends the FT `pause` instruction to healthy survivors through `/v1/fault_tolerance/apply`.
It waits for a pause acknowledgment or evidence that a peer has already faulted. Reconfiguration
and verified routing restore service. The standalone development endpoints `/pause` and
`/resume` are unnecessary. Leave development mode disabled.

The example uses NIXL EP for expert dispatch and PyNCCL for expert transfers. Configure the
fabric and memory-lock limit for the actual devices assigned to each Pod. Confirm peer
connectivity in both directions. A replacement must have the same connectivity as its peers.
The image supplies neither a model checkpoint nor cluster networking.

## Rebuilding NIXL EP during recovery

Set `IRO_NIXL_REBUILD_ON_REJOIN=1` on every decode rank before starting the group. The
[example](../examples/decode.yaml) uses this profile. The flag covers both resize directions.
After a fault, the old buffer can report a correct mask and still fail on the next transfer.

* On shrink, the survivors build a new buffer on the FT round's store. They connect only to
  each other and keep physical slot numbers. If rank 2 fails in a group of four, the live
  ranks are 0, 1 and 3. The physical mask is `[0, 0, 1, 0]`.
* On rejoin, all ranks connect on a new store with the replacement's Pod address.
  Each survivor stages the new buffer before switching the local configuration.

At startup and during each resize, peers compare layouts and keep their metadata until all
participants connect. They exchange tagged BF16 tokens through the first and last expert
of every participating rank and verify the replies. A dispatch from the previous buffer
cannot complete against a new buffer.

This opt-in path only restores the original external load balancing layout. Use one EP rank
per DP worker, eager execution, synchronous scheduling and no dual batch overlap. Reserve
enough GPU and registered memory for a second EP buffer on each survivor during either resize.
The probe supports up to 256 ranks. The per-rank token limit must exceed the rank count
and be a multiple of four. The five-minute budget bounds store waits during each exchange.
It cannot interrupt a native operation that has stalled.
Rebuilding does not repair missing devices or an unreachable peer. A local mask check
only confirms mask programming. IRO must wait for the engine acknowledgments and successful
generation on every rank before publishing the group. An unresolved reconfiguration keeps
the route closed and requires investigation.
