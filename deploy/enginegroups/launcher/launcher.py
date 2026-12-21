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
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

LISTEN = "0.0.0.0"  # noqa: S104  # The controller reaches the launcher on the Pod network.


def key(path):
    value = Path(path).read_text().strip()
    if not value or not value.isascii() or len(value.splitlines()) != 1:
        raise ValueError("invalid single-line key")
    return value


class Launcher:
    def __init__(self, env, args):
        self.uid = env["POD_UID"]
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
                self.validate(prior)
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

    def status(self):
        with self.lock:
            if self.process is None:
                state = "unknown" if self.stamp.exists() else "standby"
            elif self.process.poll() is None:
                state = "started"
            else:
                state = "dead" if self.descendants_gone() else "unknown"
            return {
                "protocol": 1,
                "pod_uid": self.uid,
                "rank": self.rank,
                "size": self.size,
                "local_dp_size": 1,
                "state": state,
                "request_id": self.request["request_id"] if self.request else self.prior_id,
            }

    def validate(self, request):
        if not isinstance(request, dict) or set(request) != {
            "request_id",
            "initial",
            "pod_uid",
            "master_ip",
            "rpc_port",
        }:
            raise ValueError("unexpected launch fields")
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
            with socket.socket() as check:
                check.bind((LISTEN, self.port))
            env = {**os.environ, "VLLM_API_KEY": self.engine_key}
            env.pop("IRO_LAUNCHER_KEY_FILE", None)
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
            with self.stamp.open("x") as stream:
                json.dump(request, stream)
                stream.flush()
                os.fsync(stream.fileno())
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
        if self.path != f"/ranks/{launcher.rank}":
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
        data = json.dumps(self.server.launcher.status()).encode()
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
            if not 0 < size <= 2048:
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
    with ThreadingHTTPServer((LISTEN, int(os.environ.get("IRO_LAUNCHER_PORT", "9256"))), Handler) as server:
        server.launcher = launcher
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        stopped.wait()
        server.shutdown()
        launcher.stop()
        thread.join()


if __name__ == "__main__":
    main()
