# IRO end-to-end scenarios

The shared harness for the fault scenarios. The first two scenarios are
`member-dies` and `transient-fault`; the remaining failure categories move here
next.

The layout follows llm-d-router's `test/e2e`:

```
test/e2e/
  harness/          config, cluster access, journal, rank status, traffic, faults, cleanup
  artifacts/base/   LWS and IRO manifests, rendered with an allowlist
  e2e_suite_test.go
  fault_scenarios_test.go  ordered Ginkgo container
  member_dies_test.go      scenario body
  transient_fault_test.go  scenario body
test/scripts/
  test-e2e.sh, e2e-common.sh
```

The spec layer uses Ginkgo and Gomega like llm-d-router, with the shared
`harness` package underneath.

## Prerequisites

- A cluster context with `kubectl` access and the engine Pod reachable through
  `kubectl exec`.
- The LeaderWorkerSet controller installed cluster-wide.
- A namespace holding the image pull secret and a Bound model cache claim.
  Before applying the fixtures the harness checks both and fails immediately if
  the secret is missing or the claim is missing or not Bound. It does not create
  either. If the namespace was absent, the namespace created during that check
  is removed again.
- One node with `RANKS` GPUs, the RDMA and SR-IOV resources, and the network
  attachment named by `SRIOV_NETWORK`.
- A vLLM image with the fault-tolerance API, and an IRO image built from this
  repository.

## Run

```sh
export KUBE_CONTEXT=...
export E2E_NAMESPACE=iro-e2e
export E2E_VLLM_IMAGE=...
export E2E_IRO_IMAGE=...

make test-e2e
make test-e2e-focus E2E_FOCUS=transient
```

The harness applies `artifacts/base/lws.yaml` and `artifacts/base/iro.yaml`,
waits for the IRO Deployment, and each scenario waits for the journal to report
`phase=serving` with every rank admitted. Model load can take several minutes;
`E2E_STARTUP_TIMEOUT` bounds it.

To run against an existing group, set `E2E_NO_APPLY=true`. The harness then uses
the named LeaderWorkerSet, journal and IRO Deployment without applying the
fixtures; it still creates the namespace only when it is absent and leaves an
existing namespace and its objects in place.

`make test-e2e` runs both scenarios in one ordered suite: transient-fault
first, then member-dies. Every scenario starts from a fresh group: `Recreate`
deletes the engine Pod and waits until the new Pod UID is listed in the journal
with four admitted members and no excluded members. That UID check avoids
accepting the old journal, which can still say `serving` for a moment. After the
suite, `EnsureFull` recreates the group if the last scenario left it shrunk.
Set `E2E_NO_RESTORE=true` to skip that final restore.

Cleanup removes the namespace when this run created it. On failure the harness
logs the journal and the IRO Deployment log. `E2E_KEEP_CLUSTER_ON_FAILURE=true`
keeps the namespace after a failure; `E2E_KEEP_NAMESPACE=true` always keeps it.

## Configuration

The `E2E_` names take precedence; the legacy names are accepted for the scripts
that predate the harness.

| Variable | Default | Meaning |
|---|---|---|
| `E2E_CONTEXT` / `KUBE_CONTEXT` | required | cluster context |
| `E2E_SERVER` / `KUBE_SERVER` | unset | API server URL used instead of the context host |
| `E2E_TLS_SERVER_NAME` / `KUBE_TLS_SERVER_NAME` | unset | TLS name required with `E2E_SERVER` |
| `E2E_NAMESPACE` / `NAMESPACE` | `iro-e2e` | namespace of the LWS, journal and IRO |
| `E2E_LWS_NAME` / `LWS_NAME` | `dsv2lite` | LeaderWorkerSet name and Pod prefix |
| `E2E_POD` / `POD` | `<LWS_NAME>-0` | engine Pod |
| `E2E_CONTAINER` / `CONTAINER` | `vllm` | engine container |
| `E2E_RANKS` / `RANKS` | `4` | data parallel ranks |
| `E2E_API_PORT` / `APIPORT` | `8000` | first rank's HTTP port |
| `E2E_RPC_PORT` / `RPC_PORT` | `5555` | data parallel RPC port |
| `E2E_MODEL` / `MODEL` | `deepseek-ai/DeepSeek-V2-Lite` | model id for completions |
| `E2E_STATE_CM` / `STATE_CM` | `<LWS_NAME>-ft-state` | journal ConfigMap |
| `E2E_IRO_DEPLOYMENT` / `IRO_DEPLOY` | `iro` | IRO Deployment |
| `E2E_IRO_NAMESPACE` / `IRO_NAMESPACE` | `E2E_NAMESPACE` | IRO namespace |
| `E2E_VLLM_IMAGE` / `VLLM_IMAGE` | required | vLLM image with the FT API |
| `E2E_IRO_IMAGE` / `IRO_IMAGE` | required | operator image |
| `E2E_IMAGE_PULL_SECRET` / `IMAGE_PULL_SECRET` | `ghcr-pull-secret` | pull secret |
| `E2E_MODEL_CACHE_PVC` / `MODEL_CACHE_PVC` | `model-cache-pvc` | model cache claim |
| `E2E_SRIOV_NETWORK` / `SRIOV_NETWORK` | `default/compute-p1v0` | network attachment |
| `E2E_GPU_RESOURCE` / `GPU_RESOURCE` | `nvidia.com/gpu` | GPU resource |
| `E2E_RDMA_RESOURCE` / `RDMA_RESOURCE` | `rdma/roce_gdr` | RDMA resource |
| `E2E_SRIOV_RESOURCE` / `SRIOV_RESOURCE` | `openshift.io/p1_sriov_nodepolicy` | SR-IOV resource |
| `E2E_LOAD_TOKENS` / `LOAD_TOKENS` | `16384` | tokens per load request |
| `E2E_KILL_DELAY` / `KILL_DELAY` | `6` | seconds between load and fault |
| `E2E_STARTUP_TIMEOUT` / `STARTUP_TIMEOUT` | `1800` | seconds to wait for the group to serve |
| `E2E_RECOVERY_TIMEOUT` / `RECOVERY_TIMEOUT` | `300` | seconds to wait for recovery |
| `E2E_PAUSE_TIMEOUT` / `PAUSE_TIMEOUT` | `120` | seconds to wait for the transient fault |
| `E2E_KEEP_CLUSTER_ON_FAILURE` | `false` | keep the namespace after a failure |
| `E2E_KEEP_NAMESPACE` | `false` | always keep the namespace |
| `E2E_NO_APPLY` | `false` | use an existing LWS and IRO Deployment instead of applying the fixtures |
| `E2E_NO_RESTORE` | `false` | skip recreating a shrunk group at the end of the suite |
| `E2E_FOCUS` | `.` | Ginkgo focus regex, e.g. `transient` |
| `E2E_TIMEOUT` | `45m` | go test timeout |

## Scenarios

`TestMemberDies` kills rank 2's EngineCore while every rank has a long
completion in flight. It asserts one reconfig that removes the dead member,
survivors serving, the dead member excluded, the same Pod UID and restart count,
and no group reset.

`TestTransientFault` SIGSTOPs rank 3's EngineCore. The peers report a fault,
the journal enters `recovering` with no excluded member, the rank resumes, and
IRO sends one retry reconfig with nothing removed or added. The same members
serve afterward, the Pod is untouched, and no group reset is requested.

## Fixtures

`artifacts/base/lws.yaml` and `artifacts/base/iro.yaml` are the deployment used
by both scenarios. They are rendered with an allowlist so variables owned by the
engine command, such as `${LWS_LEADER_ADDRESS}` and `${i}`, reach the container
shell unchanged.

## Kind and nightly

The Kind overlay and the vLLM FT simulator are the next step. The simulator
implements `/health`, `/v1/completions` and `/v1/fault_tolerance/{status,apply}`;
the same scenarios then run without GPUs. The nightly job will run the GPU
scenarios against the benchmark cluster's context and verify the journal and
metrics through the llm-d-infra `verify_script` hook.
