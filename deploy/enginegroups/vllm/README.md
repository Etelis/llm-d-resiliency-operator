# Experimental vLLM image

This Linux amd64 profile combines the Python source from
[vLLM PR 68379](https://github.com/vllm-project/vllm/pull/68379) at
[08ff623d](https://github.com/vllm-project/vllm/commit/08ff623d169e4384c25e5289644deaa708c5d015)
with native extensions from the pinned 0.35.0 image. [The build](Dockerfile) checks the source
and wheel hashes. Requalify the Python and native interfaces together before changing any pin.

From the repository root, build the image and run the fault-handler tests.

```sh
docker build --platform linux/amd64 -t vllm-ft:local deploy/enginegroups/vllm
docker run --rm --entrypoint python3 -e PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 vllm-ft:local \
  -m pytest -q -p no:cacheprovider /opt/iro-ft/test_engine_core_sentinel.py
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
