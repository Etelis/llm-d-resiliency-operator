# Copyright 2026 The llm-d Authors.
# SPDX-License-Identifier: Apache-2.0
"""Protocol for the single-frontend, single-rank launcher profile."""

import hashlib
import json
import os
import time
from pathlib import Path


def identity():
    return json.loads(os.environ.get("IRO_MEMBERSHIP", "null"))


def joined():
    return Path(os.environ["IRO_STATE_DIR"]) / "join.committed"


def check(member, request):
    if member is None:
        return
    proof = request.params.get("iro")
    if (
        not isinstance(proof, dict)
        or any(proof.get(key) != value for key, value in member.items())
        or type(proof.get("deadline_us")) is not int
        or proof["deadline_us"] <= time.time_ns() // 1000
        or not isinstance(proof.get("target_digest"), str)
        or len(proof["target_digest"]) != 64
    ):
        raise ValueError("stale or unbound recovery request")


def advance(member, request):
    if member is not None:
        member.update(epoch=request.request_id, roster_digest=request.params["iro"]["target_digest"])


class Receiver:
    """Reserve synchronously on the frontend loop before returning HTTP acceptance."""

    def __init__(self):
        self.member = identity()
        self.instance = self.member["epoch"]
        self.member["instance"] = self.instance
        self.joining = os.environ.get("VLLM_ELASTIC_EP_SCALE_UP_LAUNCH") == "1"
        self.root = Path(os.environ["IRO_STATE_DIR"]) / "operations"
        # A second frontend cannot reconstruct the first one's unfinished effects.
        self.root.mkdir()
        self.active = None
        self.prepared = False
        self.receipts = {}

    def path(self, request_id):
        return self.root / hashlib.sha256(request_id.encode()).hexdigest()

    def reserve(self, request):
        body = json.dumps([request.request_id, request.instruction, request.params], sort_keys=True)
        if request.request_id in self.receipts:
            if self.receipts[request.request_id] != body:
                raise ValueError("recovery ID reused")
            return False
        if self.active is not None or request.instruction not in {"pause", "scale_down", "scale_up"}:
            raise ValueError("recovery in progress or unsupported")
        check(self.member, request)
        if request.instruction == "scale_up":
            join = request.params.get("join")
            if (
                not isinstance(join, dict)
                or join.get("epoch") != request.request_id
                or join.get("roster_digest") != request.params["iro"]["target_digest"]
                or not join.get("pod_uid")
                or not join.get("launcher_id")
            ):
                raise ValueError("missing standby identity")
        with self.path(request.request_id).open("x") as stream:
            stream.write(body)
            stream.flush()
            os.fsync(stream.fileno())
        self.receipts[request.request_id] = body
        self.active = request
        return True

    def begin(self, request):
        if request is not self.active:
            raise ValueError("request has no reservation")
        check(self.member, request)

    def finish(self, request):
        if request.instruction == "pause":
            return
        advance(self.member, request)
        self.active = None
        self.prepared = False

    def status(self, engine, lookup):
        proof = dict(self.member, pristine=not self.joining and not self.receipts)
        if self.joining and not joined().is_file():
            proof["epoch"] = ""
        if (
            self.active is not None
            and self.active.instruction == "pause"
            and engine.get("iro_pause") == self.active.request_id
            and engine.get("status") == "unhealthy"
        ):
            self.active = None
        if self.active is not None:
            proof["active_id"] = self.active.request_id
            proof["target_digest"] = self.active.params["iro"]["target_digest"]
            if self.prepared and engine.get("ft_state") == "recovering":
                engine["ft_state"] = "prepared"
        if lookup and lookup not in self.receipts and self.root.is_dir() and not self.path(lookup).exists():
            proof["absent_id"] = lookup
        proof["pause_id"] = engine.get("iro_pause", "")
        engine["iro"] = proof
        return engine
