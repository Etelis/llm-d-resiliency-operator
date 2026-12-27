# syntax=docker/dockerfile:1
# Copyright 2026 The llm-d Authors.
# SPDX-License-Identifier: Apache-2.0

FROM docker.io/vllm/vllm-openai@sha256:626d4b152473e627bf5e90e91e4e37a654e9e3701c27926e89acec55a6cc3c56 AS runtime

FROM runtime AS build
WORKDIR /tmp/iro-build
ADD --checksum=sha256:594d3443d5e9b6c8f2763d42c5fe8bae78bb9a1b909034d1ea790e78b75963ee \
    https://codeload.github.com/vllm-project/vllm/tar.gz/08ff623d169e4384c25e5289644deaa708c5d015 vllm-src.tgz
ADD --checksum=sha256:bf272323e553dfb2e87d9bfd225ca7b0f467b919d7bbd355436d3fd37cb0acd4 \
    https://files.pythonhosted.org/packages/39/08/aaaad47bc4e9dc8c725e68f9d04865dbcb2052843ff09c97b08904852d84/urllib3-2.6.3-py3-none-any.whl urllib3.whl
ADD --checksum=sha256:c8e024b2f490f69eae8cdcf7c1c6132bf832f091ff749b63e401daa60ae3312a \
    https://files.pythonhosted.org/packages/2e/71/b097f6d91cd6e08ca8e1b902a8deaf4be5cfee701fdb5b2dec318d8adb91/meteorjson-3.13.0-cp314-cp314-manylinux2014_x86_64.manylinux_2_17_x86_64.whl meteorjson.whl
COPY fault-tolerance.patch protocol.patch iro_protocol.py assemble.sh ./
RUN sh assemble.sh /opt/iro-ft

FROM runtime
COPY --from=build /opt/iro-ft /opt/iro-ft
ENV PYTHONPATH=/opt/iro-ft \
    VLLM_USE_V2_MODEL_RUNNER=1 \
    VLLM_ELASTIC_EP_DRAIN_REQUESTS=1
