"""合成控制器：每控制器一个进程身份，缓存写在本地磁盘文件里。

缓存语义对应题面"本端与备用端都可在重启后找回该写内容"：
  * 缓存帧 append + fsync 后才算"本端已持久缓存"；
  * restart 后从磁盘回放，缓存仍然可找回；
  * 注入 wipe_cache 模拟缓存盘损坏/未同步内存丢失，回放得到空集。

控制器本身不做接纳裁决，只如实回答"我这边能找回哪些 seq"。
裁决与 term 合法性在网关侧完成。
"""

from __future__ import annotations

from pathlib import Path

from .framing import AppendLog, TornFrameError


class Controller:
    def __init__(self, name: str, root: Path):
        self.name = name
        self.root = Path(root) / name
        self.root.mkdir(parents=True, exist_ok=True)
        # volume -> 缓存追加日志句柄。
        self._logs: dict[str, AppendLog] = {}
        # volume -> {seq: {"term": int, "block": int, "text": str}}
        self._cache: dict[str, dict[int, dict]] = {}
        self.alive = True
        self._replay_all()

    # ---- 持久化与回放 --------------------------------------------------

    def _log_path(self, volume: str) -> Path:
        return self.root / f"cache-{volume}.log"

    def _replay_all(self) -> None:
        for path in sorted(self.root.glob("cache-*.log")):
            volume = path.name[len("cache-") : -len(".log")]
            self._cache[volume] = {}
            try:
                for record in AppendLog.replay(path):
                    self._cache[volume][record["seq"]] = {
                        "term": record["term"],
                        "block": record["block"],
                        "text": record["text"],
                    }
            except TornFrameError:
                # 尾部残缺帧按"未完成写入"丢弃，其余帧仍然有效。
                continue
            self._logs[volume] = AppendLog(path)

    def _ensure_log(self, volume: str) -> AppendLog:
        if volume not in self._logs:
            self._logs[volume] = AppendLog(self._log_path(volume))
            self._cache.setdefault(volume, {})
        return self._logs[volume]

    # ---- 缓存操作 ------------------------------------------------------

    def cache_write(self, volume: str, seq: int, term: int, block: int, text: str) -> None:
        """把一笔写持久化到本端缓存。重复 seq 幂等。"""
        bucket = self._cache.setdefault(volume, {})
        if seq in bucket:
            return
        self._ensure_log(volume).append(
            {"seq": seq, "term": term, "block": block, "text": text}
        )
        bucket[seq] = {"term": term, "block": block, "text": text}

    def retrievable(self, volume: str) -> set[int]:
        """重启后仍可从本端缓存找回的 seq 集合。"""
        return set(self._cache.get(volume, {}))

    def cache_entry(self, volume: str, seq: int) -> dict | None:
        return self._cache.get(volume, {}).get(seq)

    def has_cache(self, volume: str, seq: int) -> bool:
        return seq in self._cache.get(volume, {})

    def reconcile_cache(self, volume: str, known: set[int]) -> set[int]:
        """按候选者实际可找回集合对账缓存。

        切换时 known 是候选者自己报告、且经网关与请求日志核对的事实：
        缓存文件里有、但候选者承认找不回的条目必须剔除（例如缓存盘
        未同步、只在易失内存里的数据），不能冒充已承诺。
        返回被剔除的 seq 集合。
        """
        bucket = self._cache.setdefault(volume, {})
        pruned = set(bucket) - set(known)
        if not pruned:
            return set()
        for seq in pruned:
            bucket.pop(seq, None)
        # 用对账后的内存视图重写缓存日志，保持重启后口径一致。
        path = self._log_path(volume)
        if volume in self._logs:
            self._logs[volume].close()
            del self._logs[volume]
            surviving = [
                {"seq": seq, "term": entry["term"], "block": entry["block"],
                 "text": entry["text"]}
                for seq, entry in sorted(bucket.items())
            ]
            path.write_bytes(b"")
            log = AppendLog(path)
            for record in surviving:
                log.append(record)
            self._logs[volume] = log
        return pruned

    # ---- 生命周期注入 --------------------------------------------------

    def restart(self, wipe_volumes: set[str] | None = None) -> None:
        """重启：关闭句柄后从磁盘回放。

        wipe_volumes 中的卷缓存文件被截断为空，模拟该控制器上
        对应卷的缓存盘丢失（这些数据只能靠对端或介质找回）。
        """
        self.alive = False
        for log in self._logs.values():
            log.close()
        self._logs.clear()
        if wipe_volumes:
            for volume in wipe_volumes:
                path = self._log_path(volume)
                if path.exists():
                    path.write_bytes(b"")
        self._cache.clear()
        self._replay_all()
        self.alive = True

    def close(self) -> None:
        for log in self._logs.values():
            log.close()
        self._logs.clear()
