"""整网关落盘重建：进程全部退出后，从本地文件恢复全部承诺。"""

import tempfile
import unittest
from pathlib import Path

from gateway.controller import Controller
from gateway.engine import Gateway
from gateway.fabric import Fabric


class DurabilityTests(unittest.TestCase):
    def test_full_restart_rebuilds_promises_barriers_and_term(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "gw"
            fabric = Fabric(root=root)
            fabric.register_volume("v", "A", "B")
            fabric.write("v", "w1", 0, "old")
            fabric.flush("v", "f1", through=1)
            fabric.write("v", "w2", 0, "new")
            fabric.failover("v")  # term -> 2，主端 -> B
            fabric.close()

            # 模拟整机重启：只凭磁盘文件重建控制器与网关。
            controllers = {
                name: Controller(name, root / "controllers") for name in ("A", "B")
            }
            gateway = Gateway(root / "gateway", controllers)
            info = gateway.inspect("v")
            self.assertEqual(info["term"], 2)
            self.assertEqual(info["primary"], "B")
            self.assertEqual(info["accepted"], [1, 2])
            self.assertEqual(info["media_seqs"], [1])
            self.assertEqual(
                [item["seq"] for item in info["cache_protected"]], [2])
            barrier = info["barriers"][0]
            self.assertEqual(barrier["id"], "f1")
            self.assertTrue(barrier["confirmed"])
            # 幂等表仍在：原请求号取回原承诺。
            resend = gateway.handle("write", {
                "volume": "v", "controller": "B", "id": "w2",
                "block": 0, "text": "new", "mode": "buffered"})
            self.assertEqual(resend[0]["event"], "write_resend")
            self.assertEqual(resend[0]["seq"], 2)
            # 两种读取保证在重建后依旧成立。
            latest = gateway.handle("read", {"volume": "v", "block": 0})[0]
            self.assertEqual(latest["detail"]["text"], "new")
            past = gateway.handle("read", {
                "volume": "v", "block": 0, "flush": "f1"})[0]
            self.assertEqual(past["detail"]["text"], "old")
            gateway.close()
            for controller in controllers.values():
                controller.close()

    def test_degraded_state_survives_restart_until_consistent_media(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "gw"
            fabric = Fabric(root=root)
            fabric.register_volume("v", "A", "B")
            fabric.write("v", "w1", 0, "x")
            fabric.failover("v", known=[])  # 降级，seq 1 不可确认
            fabric.close()

            controllers = {
                name: Controller(name, root / "controllers") for name in ("A", "B")
            }
            gateway = Gateway(root / "gateway", controllers)
            self.assertTrue(gateway.inspect("v")["degraded"])
            # 降级在重启后仍然拒写。
            rejected = gateway.handle("write", {
                "volume": "v", "controller": "B", "id": "w9",
                "block": 1, "text": "z", "mode": "buffered"})
            self.assertEqual(rejected[0]["detail"]["reason"], "degraded-readonly")
            gateway.close()
            for controller in controllers.values():
                controller.close()


if __name__ == "__main__":
    unittest.main()
