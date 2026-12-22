# Copyright 2026 The llm-d Authors.
# SPDX-License-Identifier: Apache-2.0
"""Exercise the launcher without importing a model runtime."""

import http.client
import json
import socket
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

from launcher import Handler, Launcher


class TestLauncher(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        for name in ("engine", "launcher"):
            (root / name).write_text(name)
        # Avoid releasing a temporary port and racing the next bind.
        sockets = patch("launcher.socket")
        sockets.start()
        self.addCleanup(sockets.stop)
        self.env = {
            "POD_UID": "worker",
            "POD_IP": "192.0.2.4",
            "LWS_WORKER_INDEX": "3",
            "LWS_GROUP_SIZE": "4",
            "IRO_STATE_DIR": directory.name,
            "IRO_ENGINE_KEY_FILE": str(root / "engine"),
            "IRO_LAUNCHER_KEY_FILE": str(root / "launcher"),
        }
        self.request = {
            "pod_uid": "worker",
            "request_id": "repair",
            "master_ip": "192.0.2.1",
            "rpc_port": 13345,
            "initial": False,
        }
        self.launcher = Launcher(self.env, ["local-model"])
        child = patch("launcher.subprocess.Popen")
        self.spawn = child.start()
        self.addCleanup(child.stop)
        self.spawn.return_value.poll.return_value = None

    def test_equal_requests_start_once(self):
        self.assertEqual(self.launcher.status()["state"], "standby")
        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(self.launcher.launch, [self.request] * 16))
        self.assertEqual(self.launcher.status()["request_id"], "repair")
        self.spawn.assert_called_once()
        self.assertEqual(self.spawn.call_args.kwargs["env"]["VLLM_ELASTIC_EP_SCALE_UP_LAUNCH"], "1")
        self.spawn.return_value.poll.return_value = 1
        with patch("launcher.os.getpid", return_value=1), patch("launcher.os.waitpid", side_effect=ChildProcessError):
            self.assertEqual(self.launcher.status()["state"], "dead")
        self.launcher.launch(self.request)
        self.spawn.assert_called_once()
        for change in ({"master_ip": "192.0.2.11"}, {"request_id": "other"}, {"initial": True}):
            with self.assertRaises(ValueError):
                self.launcher.launch({**self.request, **change})

    def test_initial_and_join_are_distinct(self):
        self.launcher.launch({**self.request, "initial": True})
        command = self.spawn.call_args.args[0]
        self.assertIn("--enable-fault-tolerance", command)
        self.assertIn("--data-parallel-external-lb", command)
        self.assertNotIn("VLLM_ELASTIC_EP_SCALE_UP_LAUNCH", self.spawn.call_args.kwargs["env"])
        self.assertNotIn("launcher", command)

    def test_occupied_port_refuses_launch(self):
        with socket.socket() as busy, patch("launcher.socket", socket):
            busy.bind(("127.0.0.1", 0))
            self.launcher.port = busy.getsockname()[1]
            with self.assertRaises(OSError):
                self.launcher.launch(self.request)
        self.assertEqual(self.launcher.status()["state"], "standby")
        self.spawn.assert_not_called()

    def test_failed_fork_is_not_standby(self):
        self.spawn.side_effect = OSError("no process")
        with self.assertRaises(OSError):
            self.launcher.launch(self.request)
        restarted = Launcher(self.env, ["local-model"])
        self.assertEqual(restarted.status()["state"], "unknown")
        self.assertEqual(restarted.status()["request_id"], "repair")
        with self.assertRaises(FileExistsError):
            restarted.launch(self.request)
        self.spawn.assert_called_once()

    def test_refuse_wrong_subject(self):
        for change in (
            {"pod_uid": "other"},
            {"initial": "false"},
            {"request_id": ""},
            {"rpc_port": True},
            {"master_ip": "localhost"},
            {"master_ip": "127.0.0.1"},
            {"args": ["extra"]},
        ):
            with self.assertRaises(ValueError):
                self.launcher.launch({**self.request, **change})
        self.spawn.assert_not_called()

    def test_launcher_key_is_separate(self):
        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.addCleanup(server.server_close)
        server.launcher = self.launcher
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.shutdown)
        for token, status in (("engine", 401), ("launcher", 202)):
            conn = http.client.HTTPConnection(*server.server_address, timeout=2)
            self.addCleanup(conn.close)
            conn.request("POST", "/ranks/3", json.dumps(self.request), {"Authorization": f"Bearer {token}"})
            self.assertEqual(conn.getresponse().status, status)
        self.spawn.assert_called_once()

    def test_dead_requires_all_descendants_to_exit(self):
        self.launcher.launch(self.request)
        self.spawn.return_value.poll.return_value = 1
        with patch("launcher.os.getpid", return_value=1), patch("launcher.os.waitpid") as wait:
            wait.side_effect = [(41, 0), (0, 0), (42, 0), ChildProcessError()]
            self.assertEqual(self.launcher.status()["state"], "unknown")
            self.assertEqual(self.launcher.status()["state"], "dead")
            self.assertEqual(wait.call_count, 4)

    def test_no_terminal_proof_outside_pid_one(self):
        self.launcher.launch(self.request)
        self.spawn.return_value.poll.return_value = 1
        with patch("launcher.os.getpid", return_value=42), patch("launcher.os.waitpid") as wait:
            self.assertEqual(self.launcher.status()["state"], "unknown")
            wait.assert_not_called()
