"""合成控制器环境：在本地块文件上端到端演练写缓存、刷新与切换。

与 ScenarioRunner（只回放参与方事实）不同，Fabric 自己生成镜像与介质
回执，支持注入：
  * 镜像延迟/丢失（备用尚未恢复时单份缓存不能回复已接受）；
  * 介质延迟、乱序与回执丢失（旧端收到回执没转发的迟到事实）；
  * 重启时缓存盘抹除；
  * 链路隔离。
时间用离散 tick 驱动，完全确定性，便于断言。
"""

from __future__ import annotations

import shutil
import tempfile
from pathlib import Path

from .controller import Controller
from .engine import Gateway


class FabricError(Exception):
    pass


class Fabric:
    def __init__(self, root: str | Path | None = None, controllers: tuple[str, str] = ("A", "B")):
        self._owns_root = root is None
        self.root = Path(root) if root is not None else Path(tempfile.mkdtemp(prefix="volgw-"))
        self.root.mkdir(parents=True, exist_ok=True)
        self.controller_objs = {
            name: Controller(name, self.root / "controllers") for name in controllers
        }
        self.gateway = Gateway(self.root / "gateway", self.controller_objs)
        self.tick = 0
        # 注入开关：volume -> set 行为名
        self.injected: dict[str, set[str]] = {}
        # 待投递事实 (tick, kind, record)
        self._pending: list[tuple[int, str, dict]] = []
        # 已发生但被"丢弃"的介质回执，可在后续 tick 补发（迟到事实）
        self._held_media: list[tuple[int, str, dict]] = []

    # ---- 卷 ------------------------------------------------------------

    def register_volume(self, volume: str, primary: str, secondary: str, term: int = 1):
        self.injected.setdefault(volume, set())
        return self._send("volume", {
            "volume": volume, "primary": primary, "secondary": secondary, "term": term,
        })

    # ---- 写 ------------------------------------------------------------

    def write(self, volume: str, rid: str, block: int, text: str,
              mode: str = "buffered", controller: str | None = None) -> list[dict]:
        v = self.gateway.volumes[volume]
        controller = controller or v.primary
        outcomes = self._send("write", {
            "volume": volume, "controller": controller, "id": rid,
            "block": block, "text": text, "mode": mode,
        })
        # buffered：主端缓存已落，随后由合成镜像链路完成备用端持久化。
        if mode == "buffered" and any(o["event"] == "write_submitted" for o in outcomes):
            seq = next(o["seq"] for o in outcomes if o["event"] == "write_submitted")
            if "drop-mirror" not in self.injected[volume]:
                delay = 2 if "slow-mirror" in self.injected[volume] else 1
                self._pending.append((self.tick + delay, "mirrored", {
                    "volume": volume, "seq": seq,
                    "source_term": v.term, "text": text,
                }))
        # direct：合成介质直接写块文件并回报。
        if mode == "direct" and any(o["event"] == "write_submitted" for o in outcomes):
            seq = next(o["seq"] for o in outcomes if o["event"] == "write_submitted")
            self._pending.append((self.tick + 1, "media", {
                "volume": volume, "seq": seq,
                "source_term": v.term, "text": text,
            }))
        self.pump()
        return outcomes

    def resend(self, volume: str, rid: str, block: int, text: str,
               mode: str = "buffered", controller: str | None = None):
        """客户端凭原请求号重送（payload 原样再来一次）。"""
        v = self.gateway.volumes[volume]
        return self._send("write", {
            "volume": volume,
            "controller": controller or v.primary,
            "id": rid, "block": block, "text": text, "mode": mode,
        })

    # ---- 刷新 ----------------------------------------------------------

    def flush(self, volume: str, bid: str, through: int) -> list[dict]:
        outcomes = self._send("flush", {"volume": volume, "id": bid, "through": through})
        # 屏障等待期间，合成介质把尚未落盘的已接纳写按序刷下。
        v = self.gateway.volumes[volume]
        barrier = v.barriers[bid]
        if not barrier.confirmed:
            for seq in range(1, through + 1):
                if v.media.has_seq(seq):
                    continue
                req = v.requests[seq]
                record = {"volume": volume, "seq": seq,
                          "source_term": req.term, "text": req.text}
                if "lose-media-ack" in self.injected[volume]:
                    # 介质盘物理上写了块（扁平文件可见），但回执被旧端
                    # 吞掉：网关的版本日志没有该 seq，一切承诺仍按未到
                    # 介质处理，直到 deliver_held_media 补发正式回执。
                    req = v.requests[seq]
                    v.media._overwrite_block(req.block, req.text)
                    self._held_media.append(("media", dict(record)))
                else:
                    self._send("media", dict(record))
        return outcomes

    # ---- 读 ------------------------------------------------------------

    def read_latest(self, volume: str, block: int) -> dict:
        return self._send("read", {"volume": volume, "block": block})[0]

    def read_barrier(self, volume: str, block: int, bid: str) -> dict:
        return self._send("read", {"volume": volume, "block": block, "flush": bid})[0]

    # ---- 切换与恢复 ----------------------------------------------------

    def failover(self, volume: str, new_primary: str | None = None,
                 known: list[int] | None = None) -> list[dict]:
        """切换主端。

        known 为 None 时按候选者缓存盘真实可找回集合上报；显式传入
        可演练"候选者缺已接纳序列"（缓存盘未同步）的降级路径。
        """
        v = self.gateway.volumes[volume]
        new_primary = new_primary or v.secondary
        if known is None:
            known = sorted(self.controller_objs[new_primary].retrievable(volume))
        return self._send("promote", {
            "volume": volume, "primary": new_primary,
            "term": v.term + 1, "known": known,
        })

    def restart(self, controller: str, wipe_volumes: set[str] | None = None) -> list[dict]:
        return self.gateway.restart(controller, wipe_volumes=wipe_volumes, tick=self._next_tick())

    def deliver_held_media(self) -> list[dict]:
        """补发被吞掉的介质回执（演练迟到事实筛选）。"""
        outcomes = []
        held, self._held_media = self._held_media, []
        for kind, record in held:
            outcomes.extend(self._send(kind, record))
        return outcomes

    def inject(self, volume: str, *behaviors: str) -> None:
        self.injected.setdefault(volume, set()).update(behaviors)

    # ---- 值班台 --------------------------------------------------------

    def inspect(self, volume: str) -> dict:
        return self.gateway.inspect(volume)

    # ---- 事件泵 --------------------------------------------------------

    def _next_tick(self) -> int:
        self.tick += 1
        return self.tick

    def _send(self, kind: str, record: dict) -> list[dict]:
        return self.gateway.handle(kind, record, tick=self._next_tick())

    def pump(self) -> list[dict]:
        """投递所有到期事实（镜像/介质），并级联处理新产生的到期项。"""
        outcomes: list[dict] = []
        while self._pending:
            self._pending.sort(key=lambda item: item[0])
            due_tick, kind, record = self._pending[0]
            if due_tick > self.tick:
                # 推进时钟到到期点，保持确定性。
                self.tick = due_tick
            self._pending.pop(0)
            outcomes.extend(self._send(kind, record))
        return outcomes

    def close(self) -> None:
        self.gateway.close()
        for controller in self.controller_objs.values():
            controller.close()
        if self._owns_root:
            shutil.rmtree(self.root, ignore_errors=True)
