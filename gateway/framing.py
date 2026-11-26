"""本地持久化原语：长度前缀 + JSON 帧的追加日志。

所有"重启后仍需找回"的事实（控制器缓存、网关请求承诺、屏障承诺、
介质版本日志）都以追加帧落盘，每次追加后 fsync，保证进程/节点崩溃
后只可能丢失最后一个写了一半的帧（torn tail），不会读到半截 JSON。
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Iterator


class TornFrameError(Exception):
    """日志尾部存在不完整帧：文件可能在写入过程中被截断。"""


class AppendLog:
    """单写入者的追加帧日志。

    帧格式：8 字节大端无符号长度 + UTF-8 JSON 负载。
    追加路径保持 open 句柄，读取/重建走独立只读打开。
    """

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._handle = self.path.open("ab")

    # ---- 写入 ----------------------------------------------------------

    def append(self, record: dict[str, Any]) -> None:
        payload = json.dumps(record, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        header = len(payload).to_bytes(8, "big")
        self._handle.write(header + payload)
        self._handle.flush()
        os.fsync(self._handle.fileno())

    def close(self) -> None:
        if not self._handle.closed:
            self._handle.flush()
            os.fsync(self._handle.fileno())
            self._handle.close()

    # ---- 读取 ----------------------------------------------------------

    @staticmethod
    def replay(path: str | Path) -> Iterator[dict[str, Any]]:
        """按帧回放日志；遇完整帧之后的残缺尾巴抛 TornFrameError。"""
        path = Path(path)
        if not path.exists():
            return
        with path.open("rb") as handle:
            while True:
                header = handle.read(8)
                if not header:
                    return
                if len(header) < 8:
                    raise TornFrameError(f"{path} 长度头不完整")
                length = int.from_bytes(header, "big")
                payload = handle.read(length)
                if len(payload) < length:
                    raise TornFrameError(f"{path} 帧负载不完整")
                yield json.loads(payload.decode("utf-8"))


def durable_write(path: str | Path, data: bytes) -> None:
    """整文件写入并 fsync（用于对齐块文件的就地更新）。"""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("wb") as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())
