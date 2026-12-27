# Copyright 2026 The llm-d Authors.
# SPDX-License-Identifier: Apache-2.0
"""Run as PID 1 in an opt-in engine container. Each Pod can launch one external-LB rank."""

import hmac
import ipaddress
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import transport

LISTEN = "0.0.0.0"  # noqa: S104  # The controller reaches the launcher on the Pod network.


def key(path):
    value = Path(path).read_text().strip()
    if not value or not value.isascii() or len(value.splitlines()) != 1:
        raise ValueError("invalid single-line key")
    return value


class Launcher:
    def __init__(self, env, args):
        self.uid = env["POD_UID"]
        self.boot = uuid.uuid4().hex
        self.group = env.get("LWS_GROUP_KEY", "")
        self.checker = env.get("IRO_TRANSPORT_CHECK", "")
        self.cache = Path(
            env.get("HF_HUB_CACHE", Path(env.get("HF_HOME", "~/.cache/huggingface")) / "hub")
        ).expanduser()
        self.ip = str(ipaddress.ip_address(env["POD_IP"]))
        self.rank = int(env["LWS_WORKER_INDEX"])
        self.size = int(env["LWS_GROUP_SIZE"])
        self.port = int(env.get("IRO_ENGINE_PORT", "8000"))
        self.rpc_port = int(env.get("IRO_RPC_PORT", "13345"))
        self.auth = key(env["IRO_LAUNCHER_KEY_FILE"])
        self.engine_key = key(env["IRO_ENGINE_KEY_FILE"])
        self.stamp = Path(env["IRO_STATE_DIR"]) / "launch.json"
        if not self.uid or not 0 <= self.rank < self.size <= 256 or not args or self.engine_key == self.auth:
            raise ValueError("invalid rank, arguments or independent keys")
        if not 0 < self.port < 65536 or not 0 < self.rpc_port < 65536 or self.port == self.rpc_port:
            raise ValueError("invalid ports")
        self.args = list(args)
        self.lock = threading.Lock()
        self.process = None
        self.request = None
        self.prior_id = ""
        if self.stamp.exists():
            try:
                prior = json.loads(self.stamp.read_text())
                self.validate(prior, prior=True)
                self.prior_id = prior["request_id"]
            except (OSError, ValueError, TypeError):
                # A torn stamp still fences this Pod.
                pass
        self.stopping = False

    @staticmethod
    def descendants_gone():
        # PID 1 adopts orphaned engine workers, including new process groups.
        if os.getpid() != 1:
            return False
        while True:
            try:
                pid, _ = os.waitpid(-1, os.WNOHANG)
            except ChildProcessError:
                return True
            except OSError:
                return False
            if pid == 0:
                return False

    def weights(self, model):
        name = self.args[0]
        if "--served-model-name" in self.args:
            name = self.args[self.args.index("--served-model-name") + 1]
        if not model or model != name:
            raise ValueError("wrong served model")
        root = Path(self.args[0])
        if not root.is_absolute():
            revision = self.args[self.args.index("--revision") + 1]
            if len(revision) != 40 or any(c not in "0123456789abcdef" for c in revision):
                raise ValueError("model revision must be pinned")
            root = self.cache / ("models--" + self.args[0].replace("/", "--")) / "snapshots" / revision
        if not json.loads((root / "config.json").read_text()):
            raise ValueError("missing model configuration")
        index = root / "model.safetensors.index.json"
        files = set(json.loads(index.read_text())["weight_map"].values()) if index.is_file() else {"model.safetensors"}
        if not files:
            raise ValueError("empty checkpoint")
        for filename in files:
            if Path(filename).name != filename:
                raise ValueError("invalid weight shard")
            with (root / filename).open("rb") as stream:
                if not stream.read(1):
                    raise ValueError("empty weight shard")

    def preflight(self, model, peers):
        try:
            if (
                (self.checker != "builtin" and not self.checker.startswith("/"))
                or len(peers) != self.size - 1
                or self.ip in peers
            ):
                return False
            if len(set(peers)) != len(peers) or any(
                ip.is_unspecified or ip.is_multicast or ip.is_loopback or ip.is_link_local
                for ip in map(ipaddress.ip_address, peers)
            ):
                return False
            self.weights(model)
            devices = sorted(str(p) for p in Path("/dev/infiniband").glob("uverbs*") if p.is_char_device())
            gpus = sorted(str(p) for p in Path("/dev").glob("nvidia[0-9]*") if p.is_char_device())
            if not devices or len(gpus) != 1:
                return False
            # The deployment tests its fabric and peer layout with the devices assigned to this Pod.
            probe = {
                "pod_uid": self.uid,
                "rank": self.rank,
                "ip": self.ip,
                "peers": peers,
                "model": model,
                "args": self.args,
                "devices": devices,
                "gpus": gpus,
            }
            if self.checker == "builtin":
                return transport.qualified(self.group, probe)
            result = subprocess.run(
                [self.checker], input=json.dumps(probe), text=True, capture_output=True, timeout=2, check=True
            )
            return json.loads(result.stdout) == {"compatible": True, "reachable": peers}
        except (OSError, ValueError, TypeError, KeyError, IndexError, subprocess.SubprocessError):
            return False

    def status(self, model="", peers=()):
        with self.lock:
            if self.process is None:
                state = "unknown"
                if not self.stopping and not self.stamp.exists() and self.preflight(model, peers):
                    state = "standby"
            elif self.process.poll() is None:
                state = "started"
            else:
                state = "dead" if self.descendants_gone() else "unknown"
            return {
                "protocol": 2,
                "launcher_id": self.boot,
                "qualified": state == "standby",
                "pod_uid": self.uid,
                "rank": self.rank,
                "size": self.size,
                "local_dp_size": 1,
                "state": state,
                "request_id": self.request["request_id"] if self.request else self.prior_id,
            }

    def validate(self, request, prior=False):
        if not isinstance(request, dict) or set(request) != {
            "request_id",
            "launcher_id",
            "roster_digest",
            "deadline_us",
            "model",
            "peers",
            "initial",
            "pod_uid",
            "master_ip",
            "rpc_port",
        }:
            raise ValueError("unexpected launch fields")
        if not prior and request["launcher_id"] != self.boot:
            raise ValueError("launcher replaced")
        digest = request["roster_digest"]
        if not isinstance(digest, str) or len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
            raise ValueError("invalid roster")
        if type(request["deadline_us"]) is not int or not isinstance(request["peers"], list):
            raise ValueError("invalid deadline or peer list")
        if request["pod_uid"] != self.uid or type(request["initial"]) is not bool:
            raise ValueError("wrong identity or launch type")
        if not isinstance(request["request_id"], str) or not 1 <= len(request["request_id"]) <= 128:
            raise ValueError("missing launch identity")
        if type(request["rpc_port"]) is not int or request["rpc_port"] != self.rpc_port:
            raise ValueError("wrong RPC port")
        if not isinstance(request["master_ip"], str):
            raise ValueError("invalid master IP")
        master = ipaddress.ip_address(request["master_ip"])
        if master.is_multicast or master.is_loopback or master.is_unspecified or master.is_link_local:
            raise ValueError("invalid master IP")
        if (str(master) == self.ip) != (self.rank == 0) or (self.rank == 0 and not request["initial"]):
            raise ValueError("unexpected master or joining leader")
        return str(master)

    def launch(self, request):
        master = self.validate(request)
        with self.lock:
            if self.stopping:
                raise ValueError("terminating")
            if self.request is not None:
                if self.request != request:
                    raise ValueError("another round owns this Pod")
                return
            if not self.preflight(request["model"], request["peers"]):
                raise ValueError("standby failed preflight")
            with socket.socket() as check:
                check.bind((LISTEN, self.port))
            env = {**os.environ, "VLLM_API_KEY": self.engine_key}
            env.pop("IRO_LAUNCHER_KEY_FILE", None)
            env["IRO_STATE_DIR"] = str(self.stamp.parent)
            env["IRO_MEMBERSHIP"] = json.dumps(
                {
                    "pod_uid": self.uid,
                    "launcher_id": self.boot,
                    "epoch": request["request_id"],
                    "roster_digest": request["roster_digest"],
                }
            )
            env.pop("VLLM_ELASTIC_EP_SCALE_UP_LAUNCH", None)
            if not request["initial"]:
                env["VLLM_ELASTIC_EP_SCALE_UP_LAUNCH"] = "1"
            command = [
                sys.executable,
                "-m",
                "vllm.entrypoints.cli.main",
                "serve",
                *self.args,
                "--host",
                LISTEN,
                "--port",
                str(self.port),
                "--data-parallel-size",
                str(self.size),
                "--data-parallel-size-local",
                "1",
                "--data-parallel-rank",
                str(self.rank),
                "--data-parallel-external-lb",
                "--data-parallel-address",
                master,
                "--data-parallel-rpc-port",
                str(self.rpc_port),
                "--enable-expert-parallel",
                "--enable-elastic-ep",
                "--elastic-ep-max-dp-size",
                str(self.size),
                "--enable-fault-tolerance",
            ]
            # An ambiguous fork must never make this UID look like a fresh standby.
            if request["deadline_us"] <= time.time_ns() // 1000:
                raise ValueError("launch expired")
            with self.stamp.open("x") as stream:
                json.dump(request, stream)
                stream.flush()
                os.fsync(stream.fileno())
            if request["deadline_us"] <= time.time_ns() // 1000:
                raise ValueError("launch expired")
            self.process = subprocess.Popen(command, env=env, start_new_session=True)
            self.request = dict(request)

    def stop(self):
        with self.lock:
            self.stopping = True
            if self.process is None:
                return
            try:
                os.killpg(self.process.pid, signal.SIGTERM)
                self.process.wait(timeout=10)
            except ProcessLookupError:
                return
            except subprocess.TimeoutExpired:
                os.killpg(self.process.pid, signal.SIGKILL)
                self.process.wait()


class Handler(BaseHTTPRequestHandler):
    def setup(self):
        super().setup()
        self.connection.settimeout(5)

    def authorized(self):
        launcher = self.server.launcher
        if urlsplit(self.path).path != f"/ranks/{launcher.rank}":
            self.send_error(404)
            return False
        header = self.headers.get("Authorization", "")
        if not header.isascii() or not hmac.compare_digest(header, f"Bearer {launcher.auth}"):
            self.send_error(401)
            return False
        return True

    def do_GET(self):
        if not self.authorized():
            return
        query = parse_qs(urlsplit(self.path).query, keep_blank_values=True)
        data = json.dumps(self.server.launcher.status(query.get("model", [""])[0], query.get("peer", []))).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        if not self.authorized():
            return
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 16384:
                raise ValueError("invalid request size")
            self.server.launcher.launch(json.loads(self.rfile.read(size)))
        except (ValueError, TypeError, OSError, RecursionError):
            self.send_error(409, "launch refused")
            return
        self.send_response(202)
        self.end_headers()


def main():
    launcher = Launcher(os.environ, sys.argv[1:])
    stopped = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stopped.set())
    with (
        transport.responder(launcher),
        ThreadingHTTPServer((LISTEN, int(os.environ.get("IRO_LAUNCHER_PORT", "9256"))), Handler) as server,
    ):
        server.launcher = launcher
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        stopped.wait()
        server.shutdown()
        launcher.stop()
        thread.join()


if __name__ == "__main__":
    main()
