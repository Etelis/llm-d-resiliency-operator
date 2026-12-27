# Copyright 2026 The llm-d Authors.
# SPDX-License-Identifier: Apache-2.0
"""Single-GPU LWS example. Check local devices and peer placement before launch."""

import os
import socket
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from socketserver import BaseRequestHandler, TCPServer

PORT = 9257
SYS_CLASS = Path("/sys/class")


def active_ports(device):
    path = Path(device)
    if not path.is_char_device() or not os.access(path, os.R_OK | os.W_OK):
        return set()
    try:
        adapter = (SYS_CLASS / "infiniband_verbs" / path.name / "ibdev").read_text().strip()
        ports = SYS_CLASS / "infiniband" / adapter / "ports"
        return {
            f"{adapter}:{state.parent.name}"
            for state in ports.glob("*/state")
            if adapter and state.read_text().strip() == "4: ACTIVE"
        }
    except OSError:
        return set()


def rails_ready(devices):
    # Sysfs can expose adapters outside the Pod's device allocation.
    ports = set().union(*(active_ports(device) for device in devices))
    selected = os.environ.get("UCX_NET_DEVICES", "all")
    if selected == "all":
        return bool(ports)
    requested = set()
    for name in selected.split(","):
        if ":" in name:
            requested.add(name.removeprefix("cuda0-"))
        elif not name or name == ".." or Path(name).name != name or not (SYS_CLASS / "net" / name).is_dir():
            return False
    return bool(requested) and requested <= ports


def identity(group, rank):
    return f"iro-rank/1 {group} {rank}\n".encode("ascii")


class Rank(BaseRequestHandler):
    def handle(self):
        self.request.settimeout(0.5)
        self.request.sendall(self.server.identity)


@contextmanager
def responder(launcher, port=PORT):
    if launcher.checker != "builtin":
        yield
        return
    if not launcher.group:
        raise ValueError("missing LWS group key")
    with TCPServer((launcher.ip, port), Rank) as server:
        server.identity = identity(launcher.group, launcher.rank)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield server.server_address[1]
        finally:
            server.shutdown()
            thread.join()


def reachable(peer, group, rank, port=PORT):
    try:
        with socket.create_connection((peer, port), timeout=0.5) as conn, conn.makefile("rb") as stream:
            return stream.readline(128) == identity(group, rank)
    except OSError:
        return False


def qualified(group, probe):
    if not group or not rails_ready(probe["devices"]) or not os.access(probe["gpus"][0], os.R_OK | os.W_OK):
        return False
    peers = probe["peers"]

    def check(index):
        rank = index if index < probe["rank"] else index + 1
        return reachable(peers[index], group, rank)

    with ThreadPoolExecutor(max_workers=16) as pool:
        return all(pool.map(check, range(len(peers))))
