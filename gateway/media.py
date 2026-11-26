"""合成介质：版本化写日志 + 对齐扁平块文件。

介质是双控制器之外的独立共享磁盘，控制器重启不影响介质内容。

关键设计：介质不只保留"每块最新值"，而是保留按 seq 排序的完整版本
日志。这样两个读取保证互不混淆——
  * 最新读：取该块最大 seq 的版本；
  * 屏障点读：只看 seq <= 屏障上沿的版本。
屏障前后对同一块的重叠写因此可以任意乱序落盘，屏障确认后按屏障
时点解释仍返回旧数据，杜绝"为减少重复写只留最新块"的错误。
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from .framing import AppendLog, durable_write


@dataclass(frozen=True)
class MediaVersion:
    seq: int
    term: int
    block: int
    text: str
    tick: int


class MediaStore:
    """单卷介质视图。

    目录结构（volume 目录下）：
      media.log   版本帧日志，重启回放为内存索引；
      blocks.bin  对齐扁平块文件，每块 BLOCK_SIZE 字节，就地覆盖，
                  供"以普通块文件方式查看当前介质面"。
    """

    BLOCK_SIZE = 4096

    def __init__(self, volume_dir: Path):
        self.volume_dir = Path(volume_dir)
        self._log = AppendLog(self.volume_dir / "media.log")
        self._block_path = self.volume_dir / "blocks.bin"
        # seq -> MediaVersion，seq 唯一；同一 seq 重复回执幂等忽略。
        self._by_seq: dict[int, MediaVersion] = {}
        # block -> 已落盘版本（按 seq 升序保留，便于屏障点解释）。
        self._by_block: dict[int, list[MediaVersion]] = {}
        self._replay()

    def _replay(self) -> None:
        for record in AppendLog.replay(self.volume_dir / "media.log"):
            version = MediaVersion(**record)
            if version.seq in self._by_seq:
                continue
            self._index(version)
        if self._block_path.exists():
            return
        # 首次建卷时给出空块文件，值班台可以直接按偏移查看。
        durable_write(self._block_path, b"")

    def _index(self, version: MediaVersion) -> None:
        self._by_seq[version.seq] = version
        bucket = self._by_block.setdefault(version.block, [])
        if version not in bucket:
            bucket.append(version)
            bucket.sort(key=lambda item: item.seq)

    # ---- 写 ------------------------------------------------------------

    def commit(self, seq: int, term: int, block: int, text: str, tick: int) -> bool:
        """介质确认一笔写。返回 False 表示该 seq 已有回执（幂等忽略）。"""
        if seq in self._by_seq:
            return False
        version = MediaVersion(seq=seq, term=term, block=block, text=text, tick=tick)
        # 先追加版本日志并 fsync，再更新扁平块文件；崩溃后以日志为准重建。
        self._log.append(
            {
                "seq": version.seq,
                "term": version.term,
                "block": version.block,
                "text": version.text,
                "tick": version.tick,
            }
        )
        self._overwrite_block(block, text)
        self._index(version)
        return True

    def _overwrite_block(self, block: int, text: str) -> None:
        data = text.encode("utf-8")
        if len(data) > self.BLOCK_SIZE:
            raise ValueError(f"块数据超过 {self.BLOCK_SIZE} 字节")
        # 块文件在 __init__ 已确保存在，r+b 就地覆盖，不改变文件长度语义。
        with self._block_path.open("r+b") as handle:
            handle.seek(block * self.BLOCK_SIZE)
            handle.write(data)
            handle.write(b"\0" * (self.BLOCK_SIZE - len(data)))
            handle.flush()
            os.fsync(handle.fileno())

    # ---- 读 ------------------------------------------------------------

    def has_seq(self, seq: int) -> bool:
        return seq in self._by_seq

    def text_at_seq(self, seq: int) -> str | None:
        version = self._by_seq.get(seq)
        return None if version is None else version.text

    def latest(self, block: int) -> MediaVersion | None:
        bucket = self._by_block.get(block)
        return None if not bucket else bucket[-1]

    def as_of(self, block: int, seq_ceiling: int) -> MediaVersion | None:
        """按屏障时点解释：只取 seq <= seq_ceiling 的最新版本。"""
        bucket = self._by_block.get(block)
        if not bucket:
            return None
        answer: MediaVersion | None = None
        for version in bucket:
            if version.seq <= seq_ceiling:
                answer = version
            else:
                break
        return answer

    def all_seqs(self) -> set[int]:
        return set(self._by_seq)

    def close(self) -> None:
        self._log.close()
