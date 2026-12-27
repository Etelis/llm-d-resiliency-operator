#!/bin/sh
# Copyright 2026 The llm-d Authors.
# SPDX-License-Identifier: Apache-2.0

set -eu
dest="${1:?expected a new absolute destination directory}"
case "$dest" in
    /*) ;;
    *) exit 2 ;;
esac
mkdir "$dest"
tar -xzf vllm-src.tgz --strip-components=1
patch --batch --forward --fuzz=0 -p1 < fault-tolerance.patch
patch --batch --forward --fuzz=0 -p1 < protocol.patch
cp iro_protocol.py vllm/v1/fault_tolerance/
mv vllm "$dest/"
cp tests/v1/fault_tolerance/test_engine_core_sentinel.py "$dest/"
cp tests/distributed/test_elastic_ep_executor.py "$dest/"
python3 -m zipfile -e urllib3.whl "$dest"
python3 -m zipfile -e meteorjson.whl "$dest"
python3 -I - "$dest" <<'PY'
import importlib.metadata
import platform
import sys
from pathlib import Path

if sys.version_info[:2] != (3, 14) or platform.machine() != "x86_64":
    raise SystemExit("This overlay requires the pinned Linux amd64 CPython 3.14 image")
dist = importlib.metadata.distribution("vllm")
src = Path(dist.locate_file("vllm"))
dest = Path(sys.argv[1]) / "vllm"
# Keep the native extensions and generated modules from the same runtime image.
for native in src.rglob("*"):
    if not native.is_file() or "__pycache__" in native.parts:
        continue
    rel = native.relative_to(src)
    target = dest / rel
    generated = rel.parts[0] in {"vllm_flash_attn", "third_party"} or rel.name == "_version.py"
    if not target.exists() and (native.suffix not in {".py", ".pyc"} or generated):
        target.parent.mkdir(parents=True, exist_ok=True)
        target.symlink_to(native)
PY
