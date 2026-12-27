# Verify a disaggregated route

Use this profile when an IRO probe must traverse the same prefill and decode services as an
inference request. The [picker](main.go.in) registers a scheduling filter with the stock
[llm-d router](https://github.com/llm-d/llm-d-router/tree/8a9f1668f8fd4f23968b185c9e89ce81c2e9dba9).
The [configuration](pd.yaml) pins decode and selects prefill on the same revision.
A signed candidate can be reached through the private profile before public readiness.
Ordinary requests can only select advertised endpoints.

## Build the two images

Run these commands from the repository root. The [build](Dockerfile) checks the source
archive, tests the filter and validates the configuration. It compiles the picker and
the unmodified PD sidecar against the same router revision.

```sh
docker build -f deploy/enginegroups/router/Dockerfile --target picker -t iro-epp:local .
docker build -f deploy/enginegroups/router/Dockerfile --target sidecar -t iro-pd-sidecar:local .
```

## Connect the services

```text
trusted IRO request with pin ----+
                                  +--> gateway + picker --> decode gate :8200
client request without pin ------+                              |
                                                         PD sidecar :8300
                                                           /          \
                                            prefill :8000 ---- KV ---> decode :8000
```

- Use one InferencePool per model. Match the model label on both roles. Set target ports
  8000 and 8200. Label Pods with `llm-d.ai/role` equal to `prefill` or `decode` and use
  `llm-d.ai/active-ports` to advertise only 8000 on prefill and only the IRO-controlled
  8200 on decode. Leave decode ports closed in the template. Use one DP rank per Pod.
- Apply [the picker mount](picker-patch.yaml) to the picker Deployment, adjusting the Deployment
  and container names. Mount the same `iro-router-key` in the manager and gate. Label both roles
  with `disaggregatedset.x-k8s.io/revision`. Retain the LWS template hash on decode. For standalone
  disaggregated deployments, set `--require-prefill` on the gates and supply `ROUTING_REVISION`.
- Configure the picker with `--config-file=/config/pd.yaml` and
  `--allow-experimental-plugins=true`. Configure the gateway to fail closed if the picker
  is unavailable. The private probe route authenticates `iro-router-key` and accepts
  `X-Llm-D-Pin-Host-Port`. Preserve the decode pin, `X-Iro-Proof` and `X-Llm-D-Disagg-Revision`
  only on the trusted probe path. Strip selection, proof and revision headers on ordinary ingress.
  Remove client credentials before forwarding. Preserve `X-Iro-Nonce`, `X-Iro-Pod-Uid` and `X-Iro-Route` on
  probe responses. Keep the manager's gateway URL and egress policy in sync.
- On both decode templates, set the gate's `--engine-port=8300`. Place the sidecar behind
  the gate so the request stays counted throughout prefill. Keep the sidecar inaccessible
  from other Pods. Use `--port=8300 --model-server-port=8000 --kv-connector=nixlv2`,
  `--enable-ssrf-protection=true` and `--inference-pool=<namespace>/<pool>`. Use
  `--health-path=/pd-live` to reserve a separate readiness path. For a trusted local
  HTTP hop set `--secure-serving=false`. Mount a scoped service account token only in
  the sidecar and grant read access to the pool and its Pods. The sidecar allowlist
  covers each selected Pod on all pool target ports. Only the picker should supply
  the prefill destination. Restrict gate ingress to trusted proxies and keep the
  prefill selection on the same revision as the chosen decode.
- Configure NixlConnector with `kv_role` set to `kv_producer` for prefill and
  `kv_consumer` for decode. Use `kv_load_failure_policy=fail`, compatible model weights,
  cache layouts and transport settings. Set `VLLM_NIXL_SIDE_CHANNEL_HOST` from the Pod IP
  and allow the side channel and fabric between the two roles. Both engines must accept
  the sidecar's private engine credential. Provision TLS or a trusted transport boundary.

## Verify the path

A probe succeeds only with a valid completion, the expected Pod UID and the current route
stamp. Check producer request counts and consumer NIXL byte and transfer counters with
fresh long prompts to verify KV reuse separately. Compare the output with greedy decode
for the same prompts. Reject pins to an absent endpoint or the prefill port.

Check that the private probe succeeds with only prefill endpoints advertised. Ordinary
requests and readiness must fail at the candidate gate. After promotion, wait for
discovery to include the new decode before testing both pinned and ordinary requests.
After withdrawal, verify the gate refuses requests even if the picker still selects it.
A closed gate can have outstanding requests. Drain requires an idle check bracketed by
two matching gate reports with the same boot ID and unchanged admission count.

A failed route proof or an expired proof invalidates verified availability. Neither
establishes that a worker died. Monitor the client path independently and provision
redundant prefill and decode groups.
