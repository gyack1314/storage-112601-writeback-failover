"""核心语义测试：接纳条件、屏障时点、双控制器切换与恢复。"""

import tempfile
import unittest
from pathlib import Path

from gateway.fabric import Fabric


class FabricCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.fabric = Fabric(root=Path(self._tmp.name) / "gw")

    def tearDown(self):
        self.fabric.close()
        self._tmp.cleanup()

    def events(self, outcomes, event):
        return [o for o in outcomes if o["event"] == event]

    def statuses(self, outcomes, event):
        return [o["status"] for o in self.events(outcomes, event)]


class AcceptanceTests(FabricCase):
    def test_buffered_write_needs_both_caches_or_media(self):
        self.fabric.register_volume("v", "A", "B")
        self.fabric.inject("v", "drop-mirror")
        outcomes = self.fabric.write("v", "w1", 0, "x")
        # 只有主端单份缓存：不能回复已接受。
        self.assertEqual(self.statuses(outcomes, "write_accepted"), [])
        self.assertEqual(self.events(outcomes, "write_submitted")[0]["status"],
                         "submitted")
        # 备用尚未恢复期间，单份普通缓存不构成承诺。
        info = self.fabric.inspect("v")
        self.assertTrue(info["writable"])
        self.assertEqual(info["accepted"], [])
        # 介质落盘后同样满足接纳条件。
        req = self.fabric.gateway.volumes["v"].requests[1]
        outcomes = self.fabric._send("media", {
            "volume": "v", "seq": 1, "source_term": req.term, "text": "x"})
        self.assertIn("accepted", self.statuses(outcomes, "write_accepted"))

    def test_direct_write_only_accepts_after_media(self):
        self.fabric.register_volume("v", "A", "B")
        gw = self.fabric.gateway
        # 直接走引擎句柄，避免合成环境自动投递介质回执。
        outcomes = gw.handle("write", {
            "volume": "v", "controller": "A", "id": "d1",
            "block": 0, "text": "z", "mode": "direct"})
        self.assertEqual(self.statuses(outcomes, "write_accepted"), [])
        # direct 写不接受缓存双份凑数：即使镜像到达也不能接纳。
        outcomes = gw.handle("mirrored", {
            "volume": "v", "seq": 1, "source_term": 1, "text": "z"})
        self.assertEqual(self.statuses(outcomes, "write_accepted"), [])
        outcomes = gw.handle("media", {
            "volume": "v", "seq": 1, "source_term": 1, "text": "z"})
        self.assertEqual(self.statuses(outcomes, "write_accepted"), ["accepted"])

    def test_slow_mirror_delays_but_eventually_accepts(self):
        self.fabric.register_volume("v", "A", "B")
        gw = self.fabric.gateway
        outcomes = gw.handle("write", {
            "volume": "v", "controller": "A", "id": "w1",
            "block": 0, "text": "x", "mode": "buffered"})
        self.assertEqual(self.statuses(outcomes, "write_accepted"), [])
        outcomes = gw.handle("mirrored", {
            "volume": "v", "seq": 1, "source_term": 1, "text": "x"})
        self.assertEqual(self.statuses(outcomes, "write_accepted"), ["accepted"])
        info = self.fabric.inspect("v")
        self.assertEqual(info["cache_protected"][0]["holders"], ["A", "B"])


class BarrierTests(FabricCase):
    def test_barrier_requires_media_not_mirror(self):
        self.fabric.register_volume("v", "A", "B")
        self.fabric.write("v", "w1", 0, "x")
        self.fabric.flush("v", "f1", through=1)
        # 合成环境把屏障等待的写刷到介质：确认状态以介质水位为准。
        info = self.fabric.inspect("v")
        self.assertEqual(info["media_seqs"], [1])
        self.assertTrue(info["barriers"][0]["confirmed"])
        # 重发屏障取回同一承诺。
        again = self.fabric.flush("v", "f1", through=1)
        self.assertEqual(again[0]["status"], "confirmed")

    def test_overlapping_writes_barrier_point_in_time_vs_latest(self):
        self.fabric.register_volume("v", "A", "B")
        self.fabric.write("v", "w1", 0, "old")
        self.fabric.flush("v", "f1", through=1)
        self.fabric.write("v", "w2", 0, "new")
        # 屏障点读永远解释为屏障时点，哪怕新写之后也落了介质。
        self.fabric.flush("v", "f2", through=2)
        barrier_read = self.fabric.read_barrier("v", 0, "f1")
        latest_read = self.fabric.read_latest("v", 0)
        self.assertEqual(barrier_read["detail"]["text"], "old")
        self.assertEqual(latest_read["detail"]["text"], "new")
        self.assertEqual(barrier_read["detail"]["basis"], "media")

    def test_pending_barrier_confirms_when_late_media_arrives(self):
        self.fabric.register_volume("v", "A", "B")
        gw = self.fabric.gateway
        gw.handle("write", {
            "volume": "v", "controller": "A", "id": "w1",
            "block": 0, "text": "x", "mode": "buffered"})
        gw.handle("mirrored", {
            "volume": "v", "seq": 1, "source_term": 1, "text": "x"})
        outcomes = gw.handle("flush", {
            "volume": "v", "id": "f1", "through": 1})
        self.assertEqual(self.statuses(outcomes, "flush_waiting"), ["waiting"])
        self.assertEqual(outcomes[0]["detail"]["waiting_on"], [1])
        outcomes = gw.handle("media", {
            "volume": "v", "seq": 1, "source_term": 1, "text": "x"})
        self.assertEqual(self.statuses(outcomes, "flush_confirmed"), ["confirmed"])
        # 屏障重发取回原承诺。
        again = gw.handle("flush", {"volume": "v", "id": "f1", "through": 1})
        self.assertEqual(again[0]["status"], "confirmed")


class LostAckTests(FabricCase):
    def test_swallowed_media_ack_arrives_late_after_failover(self):
        self.fabric.register_volume("v", "A", "B")
        self.fabric.inject("v", "lose-media-ack")
        self.fabric.write("v", "w1", 0, "x")
        # 屏障等待：介质物理写入但回执被旧端吞掉，网关仍认为没到介质。
        outcomes = self.fabric.flush("v", "f1", through=1)
        self.assertEqual(self.statuses(outcomes, "flush_waiting"), ["waiting"])
        info = self.fabric.inspect("v")
        # 网关的介质版本日志没有该 seq：承诺仍按"未到介质"处理。
        self.assertEqual(info["media_seqs"], [])
        self.assertFalse(info["barriers"][0]["confirmed"])
        # 候选者缓存盘也没有该写：切换时降级，屏障仍等待；
        # 迟到的一致回执经筛选后填补确认，卷恢复、屏障确认。
        self.fabric.restart("B", wipe_volumes={"v"})
        promote = self.fabric.failover("v", known=[])
        self.assertEqual(promote[0]["status"], "degraded")
        outcomes = self.fabric.deliver_held_media()
        self.assertEqual(self.statuses(outcomes, "media_screened"), ["ok"])
        self.assertEqual(self.statuses(outcomes, "flush_confirmed"), ["confirmed"])
        self.assertFalse(self.fabric.inspect("v")["degraded"])
        # 重复补发保持幂等，不产生新事件。
        self.assertEqual(self.fabric.deliver_held_media(), [])


class FailoverTests(FabricCase):
    def test_clean_failover_keeps_accepted_and_freezes_old_primary(self):
        self.fabric.register_volume("v", "A", "B")
        self.fabric.write("v", "w1", 0, "x")
        outcomes = self.fabric.failover("v")
        self.assertEqual(outcomes[0]["status"], "ok")
        self.assertEqual(outcomes[0]["detail"]["term"], 2)
        # 旧端的写不能形成新写。
        stale = self.fabric.write("v", "legacy", 1, "y", controller="A")
        self.assertEqual(stale[0]["status"], "rejected")
        self.assertEqual(stale[0]["detail"]["reason"], "stale-term")
        # 新端可以继续写。
        self.fabric.write("v", "w2", 1, "y")
        info = self.fabric.inspect("v")
        self.assertEqual(info["primary"], "B")
        self.assertTrue(info["writable"])

    def test_missing_accepted_sequence_degrades_and_reads_flag_range(self):
        self.fabric.register_volume("v", "A", "B")
        self.fabric.write("v", "w1", 0, "x")
        self.fabric.write("v", "w2", 1, "y")
        # 候选者缓存盘未同步：只报得出 seq 1，seq 2 找不回。
        outcomes = self.fabric.failover("v", known=[1])
        self.assertEqual(outcomes[0]["status"], "degraded")
        self.assertEqual(outcomes[0]["detail"]["unconfirmed"], [2])
        # 卷暂停写入。
        rejected = self.fabric.write("v", "w3", 2, "z")
        self.assertEqual(rejected[0]["detail"]["reason"], "degraded-readonly")
        # 读显式指出不可确认范围。
        read = self.fabric.read_latest("v", 1)
        self.assertEqual(read["status"], "unconfirmed")
        self.assertEqual(read["detail"]["unconfirmed_ranges"], [[2, 2]])
        # 可找回的块仍可读。
        ok = self.fabric.read_latest("v", 0)
        self.assertEqual(ok["detail"]["text"], "x")

    def test_other_volume_keeps_accepting_writes(self):
        self.fabric.register_volume("v1", "A", "B")
        self.fabric.register_volume("v2", "A", "B")
        self.fabric.write("v1", "a", 0, "1")
        self.fabric.failover("v1", known=[])  # v1 降级
        self.fabric.write("v2", "b", 0, "2")
        self.assertFalse(self.fabric.inspect("v1")["writable"])
        self.assertTrue(self.fabric.inspect("v2")["writable"])
        self.assertEqual(self.fabric.read_latest("v2", 0)["detail"]["text"], "2")

    def test_late_media_fills_confirmation_only_when_consistent(self):
        self.fabric.register_volume("v", "A", "B")
        self.fabric.write("v", "w1", 0, "x")
        self.fabric.failover("v", known=[])
        # 不一致的迟到事实（term 或 text 对不上）必须被筛掉。
        bad_term = self.fabric._send("media", {
            "volume": "v", "seq": 1, "source_term": 9, "text": "x"})
        self.assertEqual(bad_term[0]["detail"]["reason"], "term-mismatch")
        bad_text = self.fabric._send("media", {
            "volume": "v", "seq": 1, "source_term": 1, "text": "forged"})
        self.assertEqual(bad_text[0]["detail"]["reason"], "text-mismatch")
        self.assertTrue(self.fabric.inspect("v")["degraded"])
        # 与旧端真正已接收的写一致时才填补确认并恢复。
        good = self.fabric._send("media", {
            "volume": "v", "seq": 1, "source_term": 1, "text": "x"})
        self.assertEqual(self.statuses(good, "volume_recovered"), ["ok"])
        self.assertFalse(self.fabric.inspect("v")["degraded"])
        self.assertEqual(self.fabric.read_latest("v", 0)["detail"]["basis"],
                         "media")

    def test_submitted_only_data_never_becomes_a_promise(self):
        self.fabric.register_volume("v", "A", "B")
        self.fabric.inject("v", "drop-mirror")
        self.fabric.write("v", "w1", 0, "x")  # 仅主端缓存，未接纳
        outcomes = self.fabric.failover("v")
        self.assertEqual(outcomes[0]["detail"]["orphaned_submitted"], [1])
        info = self.fabric.inspect("v")
        self.assertEqual(info["orphaned"], [1])
        self.assertEqual(info["accepted"], [])
        # 读不到未承诺的数据。
        self.assertEqual(self.fabric.read_latest("v", 0)["detail"]["basis"],
                         "empty")

    def test_unknown_seq_facts_are_screened(self):
        self.fabric.register_volume("v", "A", "B")
        mirror = self.fabric._send("mirrored", {
            "volume": "v", "seq": 99, "source_term": 1, "text": "ghost"})
        self.assertEqual(mirror[0]["detail"]["reason"], "unknown-seq")
        media = self.fabric._send("media", {
            "volume": "v", "seq": 99, "source_term": 1, "text": "ghost"})
        self.assertEqual(media[0]["detail"]["reason"], "unknown-seq")


class IdempotencyTests(FabricCase):
    def test_resend_returns_original_promise_and_real_media_state(self):
        self.fabric.register_volume("v", "A", "B")
        self.fabric.write("v", "w1", 0, "x")
        first = self.fabric.resend("v", "w1", 0, "x")
        self.assertEqual(first[0]["event"], "write_resend")
        self.assertEqual(first[0]["status"], "accepted")
        self.assertFalse(first[0]["detail"]["media_durable"])
        seq_before = self.fabric.inspect("v")["next_seq"]
        # 重发绝不分配新 seq。
        self.fabric.resend("v", "w1", 0, "x")
        self.assertEqual(self.fabric.inspect("v")["next_seq"], seq_before)
        # 介质落盘后重发反映真实落盘状态。
        self.fabric.flush("v", "f1", through=1)
        again = self.fabric.resend("v", "w1", 0, "x")
        self.assertTrue(again[0]["detail"]["media_durable"])

    def test_rejected_request_id_is_remembered(self):
        self.fabric.register_volume("v", "A", "B")
        first = self.fabric.write("v", "bad", 0, "x", controller="B")
        self.assertEqual(first[0]["status"], "rejected")
        again = self.fabric.write("v", "bad", 0, "x", controller="B")
        self.assertEqual(again[0]["event"], "write_resend")
        self.assertEqual(again[0]["status"], "rejected")
        self.assertTrue(again[0]["detail"]["replay"])


class FencingTests(FabricCase):
    def test_old_primary_cache_is_excluded_until_restart_rejoins(self):
        self.fabric.register_volume("v", "A", "B")
        self.fabric.write("v", "w1", 0, "x")
        self.fabric.failover("v")  # A 被 term 2 隔离
        resend = self.fabric.resend("v", "w1", 0, "x")
        # 旧主端 A 的缓存不再算承诺持有者。
        self.assertEqual(resend[0]["detail"]["holders"], ["B"])

        # 隔离状态持久化：整网关重建后 A 仍被隔离。
        path = self.fabric.root
        self.fabric.close()
        from gateway.controller import Controller
        from gateway.engine import Gateway
        controllers = {n: Controller(n, path / "controllers") for n in ("A", "B")}
        gateway = Gateway(path / "gateway", controllers)
        self.assertEqual(gateway.volumes["v"].fenced, {"A"})
        again = gateway.handle("write", {
            "volume": "v", "controller": "B", "id": "w1",
            "block": 0, "text": "x", "mode": "buffered"})
        self.assertEqual(again[0]["detail"]["holders"], ["B"])

        # A 重启并重新融入后恢复双持有者身份。
        gateway.restart("A")
        rejoined = gateway.handle("write", {
            "volume": "v", "controller": "B", "id": "w1",
            "block": 0, "text": "x", "mode": "buffered"})
        self.assertEqual(rejoined[0]["detail"]["holders"], ["A", "B"])
        gateway.close()
        for controller in controllers.values():
            controller.close()


class RestartTests(FabricCase):
    def test_restart_preserves_durable_cache(self):
        self.fabric.register_volume("v", "A", "B")
        self.fabric.write("v", "w1", 0, "x")
        outcomes = self.fabric.restart("B")
        self.assertEqual(outcomes[0]["detail"]["retrievable"], [1])
        self.assertFalse(self.fabric.inspect("v")["degraded"])

    def test_cache_disk_loss_on_candidate_degrades_then_media_recovers(self):
        self.fabric.register_volume("v", "A", "B")
        gw = self.fabric.gateway
        self.fabric.write("v", "w1", 0, "x")
        self.fabric.write("v", "w2", 1, "y")
        # 接管前候选者 B 的缓存盘损坏：它没有任何可找回的已接纳写，
        # 切换对账后卷降级，读显式指出不可确认范围。
        self.fabric.restart("B", wipe_volumes={"v"})
        outcomes = self.fabric.failover("v", known=[])
        self.assertEqual(outcomes[0]["status"], "degraded")
        self.assertEqual(outcomes[0]["detail"]["unconfirmed"], [1, 2])
        read = self.fabric.read_latest("v", 0)
        self.assertEqual(read["status"], "unconfirmed")
        self.assertEqual(read["detail"]["unconfirmed_ranges"], [[1, 2]])
        # 与原写一致的介质回执逐笔填补确认后恢复可写。
        for seq in (1, 2):
            req = gw.volumes["v"].requests[seq]
            gw.handle("media", {
                "volume": "v", "seq": seq,
                "source_term": req.term, "text": req.text})
        self.assertFalse(self.fabric.inspect("v")["degraded"])
        self.assertTrue(self.fabric.inspect("v")["writable"])


if __name__ == "__main__":
    unittest.main()
