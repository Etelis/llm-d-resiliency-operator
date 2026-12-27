# Copyright 2026 The llm-d Authors.
# SPDX-License-Identifier: Apache-2.0
"""Run the pinned recovery methods against a CPU-only core and control store."""

from __future__ import annotations

import ast
import asyncio
import contextlib
import hashlib
import json
import os
import queue
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
from collections import namedtuple
from pathlib import Path
from types import SimpleNamespace as Record
from typing import cast
from unittest.mock import AsyncMock, Mock, patch

import iro_protocol

PIN = "594d3443d5e9b6c8f2763d42c5fe8bae78bb9a1b909034d1ea790e78b75963ee"
HERE = Path(__file__).parent
FaultToleranceResult = namedtuple("Result", "request_id success reason", defaults=[None])
EngineStatusType = Record(**{k: Record(name=k) for k in ("HEALTHY", "DIAGNOSING", "UNHEALTHY", "DEAD")})
EngineCoreRequestType = Record(FT_PAUSE="pause")
Scheduler = object
RequestStatus = Record(FINISHED_ABORTED="aborted")
FaultTolerancePause = InterruptedError
logger = Mock()
ExternalElasticEPScalePhase = Record(FAILED="failed")
get_control_store_address = Mock(return_value=("localhost", 1))
_PreparedExternalElasticEPScale = Record


def load(archive, root):
    if not __debug__ or hashlib.sha256(archive.read_bytes()).hexdigest() != PIN:
        raise ValueError("use the pinned source with assertions enabled")
    patches = [HERE / "fault-tolerance.patch", HERE / "protocol.patch"]
    paths = {line[6:] for p in patches for line in p.read_text().splitlines() if line.startswith("--- a/")}
    with tarfile.open(archive) as source:
        for entry in source:
            path = entry.name.partition("/")[2]
            if path in paths and entry.isfile():
                target = root / path
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(source.extractfile(entry).read())
    for p in patches:
        with p.open() as stream:
            subprocess.run(["patch", "--batch", "--forward", "--fuzz=0", "-p1"], stdin=stream, cwd=root, check=True)
    for path in paths:
        compile((root / path).read_text(), path, "exec")
    methods = {}
    for path, owner, names in [
        ("v1/engine/async_llm.py", "AsyncLLM", {"handle_fault", "get_status"}),
        (
            "v1/fault_tolerance/engine_core_sentinel.py",
            "EngineCoreSentinel",
            {"pause", "claim_pause", "on_fault", "_mark_healthy"},
        ),
        ("distributed/elastic_ep/external_elastic_ep.py", "ExternalElasticEPScaleCoordinator", {"prepare"}),
    ]:
        tree = ast.parse((root / "vllm" / path).read_text())
        cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == owner)
        tree.body = [n for n in cls.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and n.name in names]
        exec(compile(tree, path, "exec"), dict(globals(), cast=cast, contextlib=contextlib), methods)  # noqa: S102
    return Record(**methods)


def command(receiver, name, operation, digest):
    proof = dict(receiver.member, target_digest=digest, deadline_us=time.time_ns() // 1000 + 60_000_000)
    return Record(instruction=name, request_id=operation, params={"iro": proof})


async def probe(methods):
    receiver = iro_protocol.Receiver()
    sentinel = Record(
        iro=receiver.member.copy(),
        iro_pause="",
        iro_pending="",
        pause_requested=False,
        _status_lock=threading.Lock(),
        status_type=EngineStatusType.HEALTHY,
        engine_index=0,
        _push_status=Mock(),
        resumed=threading.Event(),
        _clear_contaminated_blocks=Mock(),
        _fail_pending_adds=Mock(),
        _publish_scheduler_stats=Mock(),
        _query_mask=Mock(return_value=[0, 1]),
        engine=Record(input_queue=queue.Queue(), model_executor=Record(is_failed=False), scheduler=Mock()),
        parallel_config=Record(fault_tolerance_config=Record(request_failure_policy="fail")),
    )

    async def status():
        return {"engines": [{"id": 0, "status": sentinel.status_type.name.lower(), "iro_pause": sentinel.iro_pause}]}

    async def core_action(req):
        if req.instruction == "pause":
            return methods.pause(sentinel, req)
        return methods._mark_healthy(sentinel, req)

    core = Record(get_status=status, handle_fault=core_action, iro=receiver)
    client = Record(
        iro=receiver, engine_core=core, _elastic_ep_lock=asyncio.Lock(), _last_completed_ft_request=None, _ft_status={}
    )
    pause = command(receiver, "pause", "P", "a" * 64)
    assert (await methods.get_status(client, "P"))["engines"][0]["iro"]["absent_id"] == "P"
    assert receiver.reserve(pause) and not receiver.reserve(pause)
    assert "absent_id" not in (await methods.get_status(client, "P"))["engines"][0]["iro"]
    try:
        receiver.reserve(command(receiver, "pause", "P", "b" * 64))
    except ValueError:
        pass
    else:
        raise AssertionError("ID collision accepted")
    assert (await methods.handle_fault(client, pause)).success
    _, token = sentinel.engine.input_queue.get_nowait()
    assert not sentinel.iro_pause
    assert (await methods.get_status(client))["engines"][0]["iro"]["active_id"] == "P"
    try:
        receiver.reserve(command(receiver, "scale_down", "D", "d" * 64))
    except ValueError:
        pass
    else:
        raise AssertionError("queued pause yielded the reservation")
    methods.on_fault(sentinel, RuntimeError("independent cleanup"))
    assert (await methods.get_status(client))["engines"][0]["iro"]["pause_id"] == "P"
    assert not methods.claim_pause(sentinel, token)
    shrink = command(receiver, "scale_down", "D", "d" * 64)
    assert receiver.reserve(shrink)
    assert (await methods.handle_fault(client, shrink)).success
    assert not methods.claim_pause(sentinel, token)
    assert not methods.pause(sentinel, pause).success and not receiver.reserve(pause)
    assert sentinel.status_type == EngineStatusType.HEALTHY
    # Exercise the dequeue check independently of the canceled token.
    sentinel.pause_requested = True
    sentinel.iro_pending = "P"
    sentinel.status_type = EngineStatusType.DIAGNOSING
    assert not methods.claim_pause(sentinel, token)
    assert not sentinel.pause_requested and not sentinel.iro_pending
    sentinel.status_type = EngineStatusType.HEALTHY
    print("PASS: durable reservation, duplicate, collision, cleanup receipt and stale queue fence")

    join = {"pod_uid": "replacement", "launcher_id": "fresh", "epoch": "U", "roster_digest": "e" * 64}
    up = command(receiver, "scale_up", "U", "e" * 64)
    up.params.update(join=join, new_data_parallel_size=4)
    assert receiver.reserve(up)
    core.prepare_ft_scale_up = Mock(return_value=4)
    core.live_dp_ranks = [0, 1, 2]
    core.vllm_config = Record(
        parallel_config=Record(
            data_parallel_rank=0, data_parallel_size=4, all2all_backend="nixl_ep", elastic_ep_max_dp_size=4
        )
    )
    boot = Record(
        new_data_parallel_size=4,
        coord_store_port=2,
        new_data_parallel_master_ip="localhost",
        existing_dp_ranks=[0, 1, 2],
        coordinator_addresses=None,
        iro_join=join,
    )
    coord = Mock(client=core, prepared_scale=None)
    coord._prepare_reconfig_bootstrap.return_value = ("U", boot)
    local, release, wait, complete = (asyncio.Event() for _ in range(4))

    async def reinitialize(*_):
        local.set()
        await release.wait()

    async def wait_for_join(*_):
        wait.set()
        await complete.wait()

    async def scale(target, _timeout):
        await methods.prepare(coord, target)

    coord._wait_for_ready_ranks = wait_for_join
    core.call_utility_async = AsyncMock(side_effect=reinitialize)
    client._scale_elastic_ep = scale
    with patch.dict(sys.modules, {"vllm.distributed.utils": Record(get_cached_tcp_store_client=Mock())}):
        task = asyncio.create_task(methods.handle_fault(client, up))
        await asyncio.wait_for(local.wait(), 3)
        assert (await methods.get_status(client))["engines"][0]["ft_state"] == "recovering"
        release.set()
        await asyncio.wait_for(wait.wait(), 3)
        proof = (await methods.get_status(client))["engines"][0]
        assert proof["ft_state"] == "prepared" and proof["iro"]["target_digest"] == join["roster_digest"]
        complete.set()
        assert (await task).success
    proof = (await methods.get_status(client))["engines"][0]["iro"]
    assert proof["epoch"] == "U" and proof["roster_digest"] == join["roster_digest"]
    print("PASS: local preparation precedes joiner wait and committed roster")
    failed = command(receiver, "scale_up", "F", "f" * 64)
    failed.params["join"] = dict(join, epoch="F", roster_digest="f" * 64)
    core.prepare_ft_scale_up = Mock(side_effect=RuntimeError("preparation failed"))
    assert receiver.reserve(failed)
    assert not (await methods.handle_fault(client, failed)).success
    assert (await methods.get_status(client))["engines"][0]["ft_state"] == "failed"
    try:
        iro_protocol.Receiver()
    except FileExistsError:
        pass
    else:
        raise AssertionError("frontend restarted with missing receipts")
    print("PASS: failed preparation and frontend state loss fail closed")


def main():
    with tempfile.TemporaryDirectory() as name:
        methods = load(Path(sys.argv[1]), Path(name))
        member = {"pod_uid": "pod", "launcher_id": "boot", "epoch": "initial", "roster_digest": "a" * 64}
        with patch.dict(os.environ, {"IRO_STATE_DIR": name, "IRO_MEMBERSHIP": json.dumps(member)}):
            asyncio.run(probe(methods))


if __name__ == "__main__":
    main()
