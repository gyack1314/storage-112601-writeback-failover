"""持久化原语与版本化介质的本地文件测试。"""

import tempfile
import unittest
from pathlib import Path

from gateway.framing import AppendLog, TornFrameError, durable_write
from gateway.media import MediaStore


class FramingTests(unittest.TestCase):
    def test_append_and_replay_roundtrip(self):
        with tempfile.TemporaryDirectory() as tmp:
            log = AppendLog(Path(tmp) / "a.log")
            for i in range(5):
                log.append({"seq": i, "text": f"块{i}"})
            log.close()
            rows = list(AppendLog.replay(Path(tmp) / "a.log"))
            self.assertEqual([row["seq"] for row in rows], list(range(5)))
            self.assertEqual(rows[3]["text"], "块3")

    def test_torn_tail_is_reported_not_silently_accepted(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "torn.log"
            log = AppendLog(path)
            log.append({"seq": 1})
            log.close()
            with path.open("ab") as handle:
                handle.write(b"\x00\x00\x00\x00\x00\x00\x00\x20partial")
            # 残缺尾巴必须显式报错，完整帧此前仍可单独读出。
            full = []
            with self.assertRaises(TornFrameError):
                for row in AppendLog.replay(path):
                    full.append(row)
            self.assertEqual(full, [{"seq": 1}])

    def test_durable_write_creates_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "nested" / "b.bin"
            durable_write(path, b"abc")
            self.assertEqual(path.read_bytes(), b"abc")


class MediaStoreTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self):
        self.store.close()
        self._tmp.cleanup()

    def test_overlapping_writes_keep_both_latest_and_point_in_time(self):
        self.store = MediaStore(self.tmp)
        self.store.commit(seq=1, term=1, block=0, text="old", tick=1)
        self.store.commit(seq=2, term=1, block=0, text="new", tick=2)
        self.assertEqual(self.store.latest(0).text, "new")
        self.assertEqual(self.store.as_of(0, 1).text, "old")
        self.assertIsNone(self.store.as_of(3, 1))
        # 乱序提交不破坏时点视图。
        self.store.commit(seq=4, term=1, block=1, text="d", tick=4)
        self.store.commit(seq=3, term=1, block=1, text="c", tick=3)
        self.assertEqual(self.store.as_of(1, 3).text, "c")
        self.assertEqual(self.store.latest(1).text, "d")

    def test_duplicate_commit_is_idempotent(self):
        self.store = MediaStore(self.tmp)
        self.assertTrue(self.store.commit(1, 1, 0, "x", 1))
        self.assertFalse(self.store.commit(1, 1, 0, "x", 2))
        self.assertEqual(self.store.text_at_seq(1), "x")

    def test_flat_block_file_reflects_latest_media_face(self):
        self.store = MediaStore(self.tmp)
        self.store.commit(1, 1, block=2, text="v1", tick=1)
        self.store.commit(3, 1, block=2, text="v2", tick=3)
        raw = (self.tmp / "blocks.bin").read_bytes()
        self.assertEqual(raw[2 * MediaStore.BLOCK_SIZE: 3 * MediaStore.BLOCK_SIZE]
                         .rstrip(b"\0"), b"v2")

    def test_rebuild_from_log_after_restart(self):
        self.store = MediaStore(self.tmp)
        self.store.commit(1, 1, 0, "a", 1)
        self.store.commit(2, 1, 1, "b", 2)
        self.store.close()
        rebuilt = MediaStore(self.tmp)
        self.assertEqual(rebuilt.all_seqs(), {1, 2})
        self.assertEqual(rebuilt.latest(1).text, "b")
        rebuilt.close()
        self.store = rebuilt


if __name__ == "__main__":
    unittest.main()
