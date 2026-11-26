"""examples/ 两个 JSONL 演练记录的端到端契约断言。"""

import tempfile
import unittest
from pathlib import Path

from gateway.runner import ScenarioRunner

EXAMPLES = Path(__file__).resolve().parent.parent / "examples"


class ScenarioContractTests(unittest.TestCase):
    def _run(self, filename):
        tmp = tempfile.TemporaryDirectory()
        runner = ScenarioRunner(Path(tmp.name) / "run")
        trace = runner.run_file(EXAMPLES / filename)
        return runner, trace, tmp

    def test_screen_old_media_and_write(self):
        runner, trace, tmp = self._run("screen-old-media-and-write.jsonl")
        try:
            statuses = [(e["kind"], e["event"], e["status"]) for e in trace]
            # 屏障在迟到介质到达时确认（确认事件挂在 media 输入下）。
            self.assertIn(("media", "flush_confirmed", "confirmed"), statuses)
            self.assertIn(("flush", "flush_waiting", "waiting"), statuses)
            barrier_read = next(
                e for e in trace
                if e["kind"] == "read" and e["detail"].get("mode") == "barrier")
            self.assertEqual(barrier_read["detail"]["text"], "old")
            latest_read = next(
                e for e in trace
                if e["kind"] == "read" and e["detail"].get("mode") == "latest")
            self.assertEqual(latest_read["detail"]["text"], "new")
            # 切换后旧端重发不能形成新写。
            stale = next(e for e in trace if e["detail"].get("reason") == "stale-term")
            self.assertEqual(stale["status"], "rejected")
            # 客户端凭原请求号重送取回原承诺。
            resend = next(e for e in trace if e["event"] == "write_resend")
            self.assertEqual(resend["id"], "w2")
            self.assertEqual(resend["status"], "accepted")
            # B 重启后缓存仍可找回。
            restart = next(e for e in trace if e["kind"] == "restart")
            self.assertEqual(restart["detail"]["retrievable"], [1, 2])
        finally:
            runner.close()
            tmp.cleanup()

    def test_candidate_misses_accepted_sequence(self):
        runner, trace, tmp = self._run(
            "candidate-misses-an-accepted-sequence.jsonl")
        try:
            promote = next(e for e in trace if e["event"] == "promote")
            self.assertEqual(promote["status"], "degraded")
            self.assertEqual(promote["detail"]["unconfirmed_ranges"], [[1, 1]])
            read = next(e for e in trace if e["kind"] == "read")
            self.assertEqual(read["status"], "unconfirmed")
            # 迟到但一致的介质回执填补确认，卷恢复可写。
            recovered = [e for e in trace if e["event"] == "volume_recovered"]
            self.assertEqual(len(recovered), 1)
            self.assertFalse(runner.gateway.inspect("A")["degraded"])
            # 同控制器对另一卷的 direct 写全程不受影响。
            self.assertTrue(runner.gateway.inspect("B")["writable"])
            self.assertEqual(
                runner.gateway.inspect("B")["media_seqs"], [1])
        finally:
            runner.close()
            tmp.cleanup()


if __name__ == "__main__":
    unittest.main()
