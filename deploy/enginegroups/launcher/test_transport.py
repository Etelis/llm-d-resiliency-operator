# Copyright 2026 The llm-d Authors.
# SPDX-License-Identifier: Apache-2.0
"""Exercise the reference transport preflight on loopback."""

import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import transport


class TestTransport(unittest.TestCase):
    def test_group_and_rank(self):
        launcher = SimpleNamespace(ip="127.0.0.1", rank=2, group="group", checker="builtin")
        with transport.responder(launcher, 0) as port:
            self.assertTrue(transport.reachable(launcher.ip, "group", 2, port))
            self.assertFalse(transport.reachable(launcher.ip, "other", 2, port))
            self.assertFalse(transport.reachable(launcher.ip, "group", 1, port))
        self.assertFalse(transport.reachable(launcher.ip, "group", 2, port))

    def test_missing_device_or_peer(self):
        probe = {"devices": ["rdma"], "gpus": ["gpu"], "peers": ["peer0", "peer2"], "rank": 1}
        with (
            patch("transport.rails_ready") as active,
            patch("transport.os.access", return_value=True),
            patch("transport.reachable") as reach,
        ):
            active.return_value = False
            self.assertFalse(transport.qualified("group", probe))
            reach.assert_not_called()
            active.return_value = True
            reach.side_effect = lambda ip, group, rank: ip == f"peer{rank}"
            self.assertTrue(transport.qualified("group", probe))
            probe["peers"].reverse()
            self.assertFalse(transport.qualified("group", probe))

    def test_selected_ports_must_be_assigned_and_active(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ):
            root = Path(tmp)
            (root / "net/eth0").mkdir(parents=True)
            for index in (0, 3):
                verbs = root / f"infiniband_verbs/uverbs{index}"
                verbs.mkdir(parents=True)
                (verbs / "ibdev").write_text(f"mlx5_{index}\n")
                for port, state in ((1, "4: ACTIVE"), (2, "2: INIT")):
                    port_dir = root / f"infiniband/mlx5_{index}/ports/{port}"
                    port_dir.mkdir(parents=True)
                    (port_dir / "state").write_text(state)
            devices = ["/dev/infiniband/uverbs3"]
            with (
                patch.object(transport, "SYS_CLASS", root),
                patch.object(Path, "is_char_device", return_value=True) as char,
                patch("transport.os.access", return_value=True) as access,
            ):
                os.environ.pop("UCX_NET_DEVICES", None)
                self.assertTrue(transport.rails_ready(devices))
                for selected in ("all", "mlx5_3:1", "mlx5_3:1,cuda0-mlx5_3:1,eth0"):
                    os.environ["UCX_NET_DEVICES"] = selected
                    self.assertTrue(transport.rails_ready(devices), selected)
                for selected in (
                    "mlx5_0:1,cuda0-mlx5_0:1",
                    "mlx5_3:1,cuda0-mlx5_0:1",
                    "mlx5_3:2",
                    "mlx5_3:1,cuda0-mlx5_3:2",
                    "mlx5_3:1,mlx5_3:9",
                    "eth0",
                    "",
                ):
                    os.environ["UCX_NET_DEVICES"] = selected
                    self.assertFalse(transport.rails_ready(devices), selected)
                os.environ["UCX_NET_DEVICES"] = "mlx5_3:1"
                access.return_value = False
                self.assertFalse(transport.rails_ready(devices))
                access.return_value = True
                char.return_value = False
                self.assertFalse(transport.rails_ready(devices))
