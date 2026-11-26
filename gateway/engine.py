"""卷存储网关核心：写接纳裁决、屏障、双控制器切换与恢复。

设计原则
========
1. 承诺只进不退：请求一旦 ACCEPTED，任何重排、重启、切换都不能撤销，
   只能把"靠什么保护"从缓存升级为介质。
2. 接纳条件（普通 buffered 写）：主端缓存与备用端缓存都已 fsync 可在
   重启后找回，**或**该 seq 已在介质版本日志中确认。direct 写只认介质。
3. 屏障成功 = 上沿内每个 seq 都在介质日志中，缓存镜像成功不算数。
   屏障点读走介质版本日志的 as_of 视图，重叠写乱序落盘也不会让旧屏障
   读到新数据。
4. 切换以 term 冻结旧端：旧端任何写请求都被拒绝，迟到介质/镜像事实
   只有 seq、source_term、text 与网关请求日志完全一致才填补确认。
5. 新端找不全已接纳内容时卷降级：拒写、读显式标注不可确认范围；
   其他卷不受影响。
6. 客户端凭原请求号重送只查原承诺与当前真实落盘状态，绝不产生新写。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

from .controller import Controller
from .framing import AppendLog
from .media import MediaStore

# 请求生命周期
SUBMITTED = "submitted"
ACCEPTED = "accepted"
ORPHANED = "orphaned"  # 切换前未完成互相同认，新端不予承诺
REJECTED = "rejected"

# 读取置信度
MEDIA = "media"
CACHE = "cache"
UNCONFIRMED = "unconfirmed"
EMPTY = "empty"


class EngineError(Exception):
    """契约级错误（未知卷、字段非法等），区别于正常的语义拒绝回执。"""


@dataclass
class RequestRecord:
    rid: str
    seq: int
    term: int
    block: int
    text: str
    mode: str
    state: str = SUBMITTED
    reject_reason: str | None = None


@dataclass
class Barrier:
    bid: str
    through: int
    confirmed: bool = False


@dataclass
class VolumeState:
    name: str
    primary: str
    secondary: str
    term: int
    dir: Path
    next_seq: int = 1
    requests: dict[int, RequestRecord] = field(default_factory=dict)
    ids: dict[str, int] = field(default_factory=dict)  # 请求号 -> seq
    rejected_ids: dict[str, str] = field(default_factory=dict)  # 请求号 -> 拒绝原因
    barriers: dict[str, Barrier] = field(default_factory=dict)
    block_index: dict[int, list[int]] = field(default_factory=dict)  # block -> 已接纳 seq 升序
    unconfirmed: set[int] = field(default_factory=set)  # 已接纳但当前无人可找回且未落介质
    degraded: bool = False
    # 被 term 隔离的控制器（切换中降级的旧主端）：其缓存不计入持有者，
    # 直到它重启并重新融入。
    fenced: set[str] = field(default_factory=set)
    journal: AppendLog | None = None
    media: MediaStore | None = None


def _out(event: str, status: str, *, volume: str | None = None, rid: str | None = None,
         seq: int | None = None, detail: dict | None = None, tick: int | None = None) -> dict:
    return {
        "event": event,
        "status": status,
        "volume": volume,
        "id": rid,
        "seq": seq,
        "detail": detail or {},
        "tick": tick,
    }


class Gateway:
    """本地卷存储网关。一个网关实例管理若干卷与两个（或多个）控制器。"""

    def __init__(self, root: str | Path, controllers: dict[str, Controller]):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.controllers = controllers
        self.volumes: dict[str, VolumeState] = {}
        self._tick = 0
        self._replay()

    # ---- 启动回放 ------------------------------------------------------

    def _replay(self) -> None:
        for vdir in sorted(self.root.glob("vol-*")):
            name = vdir.name[len("vol-") :]
            journal = AppendLog(vdir / "requests.log")
            state: VolumeState | None = None
            for record in AppendLog.replay(vdir / "requests.log"):
                kind = record["event"]
                if kind == "volume_registered":
                    state = VolumeState(
                        name=name,
                        primary=record["primary"],
                        secondary=record["secondary"],
                        term=record["term"],
                        dir=vdir,
                        journal=journal,
                        media=MediaStore(vdir),
                    )
                    self.volumes[name] = state
                assert state is not None
                self._replay_record(state, kind, record)
            if state is not None:
                # 隔离集合等全部帧（含 promote）回放完毕后再统一重算。
                self._recompute_unconfirmed(state)

    def _replay_record(self, v: VolumeState, kind: str, record: dict) -> None:
        if kind == "request_submitted":
            req = RequestRecord(
                rid=record["id"], seq=record["seq"], term=record["term"],
                block=record["block"], text=record["text"], mode=record["mode"],
            )
            v.requests[req.seq] = req
            v.ids[req.rid] = req.seq
            v.next_seq = max(v.next_seq, req.seq + 1)
        elif kind == "write_accepted":
            v.requests[record["seq"]].state = ACCEPTED
            v.block_index.setdefault(record["block"], []).append(record["seq"])
        elif kind == "write_orphaned":
            v.requests[record["seq"]].state = ORPHANED
        elif kind == "write_rejected":
            v.rejected_ids[record["id"]] = record["reason"]
        elif kind == "barrier_pending":
            v.barriers[record["id"]] = Barrier(record["id"], record["through"], False)
        elif kind == "barrier_confirmed":
            v.barriers[record["id"]] = Barrier(record["id"], record["through"], True)
        elif kind == "promote":
            v.primary = record["primary"]
            v.secondary = record["secondary"]
            v.term = record["term"]
            v.fenced = set(record.get("fenced", []))
        elif kind in ("media_durable", "volume_recovered", "restart"):
            pass  # 事实以介质日志/控制器缓存回放为准，这里仅审计
        elif kind == "fence_cleared":
            v.fenced.discard(record["controller"])

    def _recompute_unconfirmed(self, v: VolumeState) -> None:
        """按当前介质与各存活控制器缓存，重算不可确认的已接纳写。"""
        unconfirmed = set()
        for seq, req in v.requests.items():
            if req.state != ACCEPTED or v.media.has_seq(seq):
                continue
            if not self._holders(v, seq):
                unconfirmed.add(seq)
        v.unconfirmed = unconfirmed
        v.degraded = bool(unconfirmed)

    def _holders(self, v: VolumeState, seq: int) -> list[str]:
        return sorted(
            name
            for name, controller in self.controllers.items()
            if controller.alive
            and name not in v.fenced
            and controller.has_cache(v.name, seq)
        )

    # ---- 工具 ----------------------------------------------------------

    def _volume(self, name: str) -> VolumeState:
        if name not in self.volumes:
            raise EngineError(f"未知卷 {name!r}")
        return self.volumes[name]

    def _journal(self, v: VolumeState, event: str, **fields) -> None:
        v.journal.append({"event": event, **fields})

    def handle(self, kind: str, record: dict, tick: int | None = None) -> list[dict]:
        """处理一条参与方消息，返回本次引发的全部回执/状态变迁。"""
        if tick is None:
            tick = self._tick
        self._tick += 1
        handler = {
            "volume": self._h_volume,
            "write": self._h_write,
            "mirrored": self._h_mirrored,
            "media": self._h_media,
            "flush": self._h_flush,
            "read": self._h_read,
            "promote": self._h_promote,
            "restart": self._h_restart,
            "inspect": self._h_inspect,
        }.get(kind)
        if handler is None:
            raise EngineError(f"未登记的消息名称 {kind!r}")
        return handler(record, tick)

    # ---- volume --------------------------------------------------------

    def _h_volume(self, r: dict, tick: int) -> list[dict]:
        name = r["volume"]
        if name in self.volumes:
            raise EngineError(f"卷 {name!r} 已登记")
        for role in ("primary", "secondary"):
            if r[role] not in self.controllers:
                raise EngineError(f"控制器 {r[role]!r} 未注册")
        if r["primary"] == r["secondary"]:
            raise EngineError("主备控制器不能相同")
        vdir = self.root / f"vol-{name}"
        vdir.mkdir(parents=True, exist_ok=True)
        journal = AppendLog(vdir / "requests.log")
        v = VolumeState(
            name=name, primary=r["primary"], secondary=r["secondary"],
            term=int(r["term"]), dir=vdir, journal=journal, media=MediaStore(vdir),
        )
        self.volumes[name] = v
        self._journal(v, "volume_registered", primary=v.primary,
                      secondary=v.secondary, term=v.term)
        return [_out("volume_registered", "ok", volume=name,
                     detail={"primary": v.primary, "secondary": v.secondary,
                             "term": v.term}, tick=tick)]

    # ---- write ---------------------------------------------------------

    def _h_write(self, r: dict, tick: int) -> list[dict]:
        v = self._volume(r["volume"])
        rid = r["id"]
        # 幂等：原请求号一律取回原承诺，不分配新 seq、不形成新写。
        if rid in v.ids:
            return [self._resend_outcome(v, rid, tick)]
        if rid in v.rejected_ids:
            return [_out("write_resend", REJECTED, volume=v.name, rid=rid,
                         detail={"reason": v.rejected_ids[rid], "replay": True}, tick=tick)]

        reason = self._screen_writer(v, r.get("controller"))
        if reason is not None:
            self._journal(v, "write_rejected", id=rid, reason=reason)
            v.rejected_ids[rid] = reason
            return [_out("write_rejected", REJECTED, volume=v.name, rid=rid,
                         detail={"reason": reason}, tick=tick)]

        block = r["block"]
        text = r["text"]
        mode = r["mode"]
        if type(block) is not int or block < 0:
            raise EngineError("block 必须是非负整数")
        if mode not in ("buffered", "direct"):
            raise EngineError("mode 必须是 buffered 或 direct")
        if len(text.encode("utf-8")) > MediaStore.BLOCK_SIZE:
            raise EngineError("text 超出块大小")

        seq = v.next_seq
        v.next_seq += 1
        term = v.term
        req = RequestRecord(rid=rid, seq=seq, term=term, block=block, text=text, mode=mode)
        v.requests[seq] = req
        v.ids[rid] = seq
        self._journal(v, "request_submitted", id=rid, seq=seq, term=term,
                      block=block, text=text, mode=mode)
        # 主端本地缓存先持久化（模拟"写进本端缓存"这一动作本身落盘）。
        self.controllers[v.primary].cache_write(v.name, seq, term, block, text)

        outcomes = [_out("write_submitted", SUBMITTED, volume=v.name, rid=rid, seq=seq,
                         detail={"mode": mode, "term": term}, tick=tick)]
        outcomes.extend(self._try_accept(v, seq, tick))
        return outcomes

    def _screen_writer(self, v: VolumeState, controller: str | None) -> str | None:
        """返回拒绝原因；None 表示允许进入提交流程。"""
        if controller is None:
            return "missing-controller"
        if controller not in self.controllers:
            return "unknown-controller"
        if controller != v.primary:
            # term 已随切换递增：旧端的重发/迟到写不能形成新写。
            return "stale-term"
        if not self.controllers[controller].alive:
            return "controller-down"
        if v.degraded:
            # 找不全先前已接纳内容：本卷暂停写入，其他卷不受影响。
            return "degraded-readonly"
        return None

    def _resend_outcome(self, v: VolumeState, rid: str, tick: int) -> dict:
        seq = v.ids[rid]
        req = v.requests[seq]
        durable = v.media.has_seq(seq)
        return _out(
            "write_resend", req.state, volume=v.name, rid=rid, seq=seq,
            detail={
                "mode": req.mode,
                "term": req.term,
                "media_durable": durable,
                "holders": self._holders(v, seq),
                "unconfirmed": seq in v.unconfirmed,
            },
            tick=tick,
        )

    def _try_accept(self, v: VolumeState, seq: int, tick: int) -> list[dict]:
        req = v.requests[seq]
        if req.state != SUBMITTED:
            return []
        if v.media.has_seq(seq):
            protected = True
        elif req.mode == "direct":
            protected = False
        else:
            primary_ok = self.controllers[v.primary].has_cache(v.name, seq)
            secondary_ok = self.controllers[v.secondary].has_cache(v.name, seq)
            protected = primary_ok and secondary_ok
        if not protected:
            return []
        req.state = ACCEPTED
        v.block_index.setdefault(req.block, []).append(seq)
        self._journal(v, "write_accepted", seq=seq, id=req.rid, block=req.block)
        return [_out("write_accepted", ACCEPTED, volume=v.name, rid=req.rid, seq=seq,
                     detail={"media_durable": v.media.has_seq(seq),
                             "holders": self._holders(v, seq)}, tick=tick)]

    # ---- mirrored ------------------------------------------------------

    def _h_mirrored(self, r: dict, tick: int) -> list[dict]:
        v = self._volume(r["volume"])
        seq = r["seq"]
        req = v.requests.get(seq)
        reason = self._screen_fact(v, req, r.get("source_term"), r.get("text"))
        if reason is not None:
            self._journal(v, "mirror_screened", seq=seq, reason=reason)
            return [_out("mirror_screened", REJECTED, volume=v.name, seq=seq,
                         detail={"reason": reason}, tick=tick)]
        # 备用端把该写持久化进自己的缓存日志。
        self.controllers[v.secondary].cache_write(
            v.name, seq, req.term, req.block, req.text
        )
        outcomes = [_out("mirror_screened", "ok", volume=v.name, seq=seq,
                         detail={"secondary": v.secondary}, tick=tick)]
        outcomes.extend(self._try_accept(v, seq, tick))
        return outcomes

    def _screen_fact(self, v: VolumeState, req: RequestRecord | None,
                     source_term: int | None, text: str | None) -> str | None:
        """迟到事实只有与网关真正登记过的写在 term 与 text 上一致才采信。"""
        if req is None:
            return "unknown-seq"
        if source_term != req.term:
            return "term-mismatch"
        if text != req.text:
            return "text-mismatch"
        return None

    # ---- media ---------------------------------------------------------

    def _h_media(self, r: dict, tick: int) -> list[dict]:
        v = self._volume(r["volume"])
        seq = r["seq"]
        req = v.requests.get(seq)
        reason = self._screen_fact(v, req, r.get("source_term"), r.get("text"))
        if reason is not None:
            self._journal(v, "media_screened", seq=seq, reason=reason)
            return [_out("media_screened", REJECTED, volume=v.name, seq=seq,
                         detail={"reason": reason}, tick=tick)]
        committed = v.media.commit(seq, req.term, req.block, req.text, tick)
        self._journal(v, "media_durable", seq=seq, id=req.rid, committed=committed)
        outcomes = [_out("media_screened", "ok", volume=v.name, seq=seq,
                         detail={"committed": committed}, tick=tick)]
        outcomes.extend(self._try_accept(v, seq, tick))
        # 介质回执可能在切换后才到：一致则填补确认并尝试解除降级。
        if seq in v.unconfirmed:
            v.unconfirmed.discard(seq)
            if not v.unconfirmed:
                v.degraded = False
                self._journal(v, "volume_recovered")
                outcomes.append(_out("volume_recovered", "ok", volume=v.name,
                                     detail={"term": v.term}, tick=tick))
        outcomes.extend(self._evaluate_barriers(v, tick))
        return outcomes

    # ---- flush ---------------------------------------------------------

    def _h_flush(self, r: dict, tick: int) -> list[dict]:
        v = self._volume(r["volume"])
        bid = r["id"]
        if bid in v.barriers:
            b = v.barriers[bid]
            return [_out("flush_resend",
                         "confirmed" if b.confirmed else "waiting",
                         volume=v.name, rid=bid, detail={"through": b.through}, tick=tick)]
        through = r["through"]
        if type(through) is not int or through < 1 or through >= v.next_seq:
            raise EngineError("through 必须指向已分配的写序号")
        barrier = Barrier(bid, through)
        v.barriers[bid] = barrier
        waiting = self._barrier_waiting(v, barrier)
        if waiting:
            self._journal(v, "barrier_pending", id=bid, through=through)
            return [_out("flush_waiting", "waiting", volume=v.name, rid=bid,
                         detail={"through": through, "waiting_on": waiting}, tick=tick)]
        barrier.confirmed = True
        self._journal(v, "barrier_confirmed", id=bid, through=through)
        return [_out("flush_confirmed", "confirmed", volume=v.name, rid=bid,
                     detail={"through": through}, tick=tick)]

    def _barrier_waiting(self, v: VolumeState, b: Barrier) -> list[int]:
        return [seq for seq in range(1, b.through + 1) if not v.media.has_seq(seq)]

    def _evaluate_barriers(self, v: VolumeState, tick: int) -> list[dict]:
        outcomes = []
        for barrier in v.barriers.values():
            if barrier.confirmed:
                continue
            if not self._barrier_waiting(v, barrier):
                barrier.confirmed = True
                self._journal(v, "barrier_confirmed", id=barrier.bid,
                              through=barrier.through)
                outcomes.append(_out("flush_confirmed", "confirmed", volume=v.name,
                                     rid=barrier.bid,
                                     detail={"through": barrier.through}, tick=tick))
        return outcomes

    # ---- read ----------------------------------------------------------

    def _h_read(self, r: dict, tick: int) -> list[dict]:
        v = self._volume(r["volume"])
        block = r["block"]
        if "flush" in r and r["flush"] is not None:
            return [self._read_barrier(v, block, r["flush"], tick)]
        return [self._read_latest(v, block, tick)]

    def _read_barrier(self, v: VolumeState, block: int, bid: str, tick: int) -> dict:
        barrier = v.barriers.get(bid)
        if barrier is None:
            return _out("read_rejected", REJECTED, volume=v.name,
                        detail={"reason": "unknown-barrier", "block": block}, tick=tick)
        if not barrier.confirmed:
            # 屏障未确认时不提供时点读，避免上层把两种保证混为一谈。
            return _out("read_rejected", REJECTED, volume=v.name, rid=bid,
                        detail={"reason": "barrier-not-confirmed", "block": block},
                        tick=tick)
        version = v.media.as_of(block, barrier.through)
        return _out(
            "read", "ok", volume=v.name, rid=bid,
            detail={
                "mode": "barrier",
                "block": block,
                "through": barrier.through,
                "text": None if version is None else version.text,
                "basis": MEDIA,
            },
            tick=tick,
        )

    def _read_latest(self, v: VolumeState, block: int, tick: int) -> dict:
        seqs = v.block_index.get(block, [])
        if not seqs:
            return _out("read", "ok", volume=v.name,
                        detail={"mode": "latest", "block": block, "text": None,
                                "basis": EMPTY}, tick=tick)
        seq = seqs[-1]
        req = v.requests[seq]
        if v.media.has_seq(seq):
            basis, holders = MEDIA, self._holders(v, seq)
        elif seq in v.unconfirmed:
            return _out(
                "read", UNCONFIRMED, volume=v.name,
                detail={
                    "mode": "latest", "block": block, "seq": seq,
                    "text": None, "basis": UNCONFIRMED,
                    "unconfirmed_ranges": self._unconfirmed_ranges(v),
                },
                tick=tick,
            )
        else:
            basis, holders = CACHE, self._holders(v, seq)
        return _out(
            "read", "ok", volume=v.name,
            detail={
                "mode": "latest", "block": block, "seq": seq,
                "text": req.text, "basis": basis, "holders": holders,
                "degraded": v.degraded,
            },
            tick=tick,
        )

    def _unconfirmed_ranges(self, v: VolumeState) -> list[list[int]]:
        """把不可确认 seq 集合压缩成闭区间，便于值班台与客户端表达范围。"""
        if not v.unconfirmed:
            return []
        ordered = sorted(v.unconfirmed)
        ranges = [[ordered[0], ordered[0]]]
        for seq in ordered[1:]:
            if seq == ranges[-1][1] + 1:
                ranges[-1][1] = seq
            else:
                ranges.append([seq, seq])
        return ranges

    # ---- promote -------------------------------------------------------

    def _h_promote(self, r: dict, tick: int) -> list[dict]:
        v = self._volume(r["volume"])
        new_primary = r["primary"]
        new_term = r["term"]
        if new_primary not in self.controllers:
            raise EngineError(f"控制器 {new_primary!r} 未注册")
        if new_term != v.term + 1:
            raise EngineError(f"term 必须递增：当前 {v.term}，收到 {new_term}")
        if new_primary == v.primary:
            raise EngineError("接管者必须是另一个控制器")
        candidate = self.controllers[new_primary]
        known = set(r.get("known", []))
        retrievable = candidate.retrievable(v.name)
        # 候选者自称能找回、但缓存文件里实际没有的序号不予采信。
        screened_known = sorted(known - retrievable)
        effective_known = sorted(known & retrievable)
        # 缓存里有、但候选者在切换时承认找不回（如缓存盘未同步）的条目
        # 同样剔除：任何来不及互相确认的数据都不能冒充已承诺。
        pruned = sorted(candidate.reconcile_cache(v.name, set(effective_known)))
        retrievable = candidate.retrievable(v.name)

        media_seqs = v.media.all_seqs()
        on_media, on_cache, missing = [], [], []
        for seq, req in sorted(v.requests.items()):
            if req.state != ACCEPTED:
                continue
            if seq in media_seqs:
                on_media.append(seq)
            elif seq in retrievable:
                on_cache.append(seq)
            else:
                missing.append(seq)
        # 切换前来不及互相确认的缓存数据不能冒充已承诺。
        orphaned = [seq for seq, req in sorted(v.requests.items())
                    if req.state == SUBMITTED]
        for seq in orphaned:
            v.requests[seq].state = ORPHANED
            self._journal(v, "write_orphaned", seq=seq)

        old_primary = v.primary
        v.primary = new_primary
        v.secondary = old_primary
        v.term = new_term
        # 旧主端被新 term 隔离：它断线前持有的缓存不再算承诺依据，
        # 直到它以重启方式重新融入（见 restart 处理）。
        v.fenced.discard(new_primary)
        v.fenced.add(old_primary)
        v.unconfirmed = set(missing)
        v.degraded = bool(missing)
        self._journal(v, "promote", primary=new_primary, secondary=old_primary,
                      term=new_term, on_media=on_media, on_cache=on_cache,
                      missing=missing, orphaned=orphaned, pruned=pruned,
                      fenced=sorted(v.fenced))
        outcomes = [_out(
            "promote", "degraded" if v.degraded else "ok", volume=v.name,
            detail={
                "primary": new_primary, "secondary": old_primary, "term": new_term,
                "accepted_on_media": on_media,
                "accepted_on_candidate_cache": on_cache,
                "unconfirmed": missing,
                "unconfirmed_ranges": self._unconfirmed_ranges(v),
                "orphaned_submitted": orphaned,
                "known_screened": screened_known,
                "known_effective": effective_known,
                "cache_pruned": pruned,
            },
            tick=tick,
        )]
        outcomes.extend(self._evaluate_barriers(v, tick))
        return outcomes

    # ---- restart -------------------------------------------------------

    def restart(self, controller_name: str, wipe_volumes: set[str] | None = None,
                tick: int | None = None) -> list[dict]:
        if controller_name not in self.controllers:
            raise EngineError(f"控制器 {controller_name!r} 未注册")
        if tick is None:
            tick = self._tick
            self._tick += 1
        controller = self.controllers[controller_name]
        controller.restart(wipe_volumes)
        outcomes = []
        for v in self.volumes.values():
            if controller_name in v.fenced:
                v.fenced.discard(controller_name)
                self._journal(v, "fence_cleared", controller=controller_name)
            before = set(v.unconfirmed)
            self._recompute_unconfirmed(v)
            newly_lost = sorted(v.unconfirmed - before)
            self._journal(v, "restart", controller=controller_name,
                          retrievable=sorted(controller.retrievable(v.name)),
                          newly_lost=newly_lost)
            outcomes.append(_out(
                "restart", "ok", volume=v.name,
                detail={
                    "controller": controller_name,
                    "retrievable": sorted(controller.retrievable(v.name)),
                    "newly_unconfirmed": newly_lost,
                    "degraded": v.degraded,
                },
                tick=tick,
            ))
        return outcomes

    def _h_restart(self, r: dict, tick: int) -> list[dict]:
        return self.restart(r["controller"], tick=tick)

    # ---- inspect -------------------------------------------------------

    def inspect(self, volume: str) -> dict:
        v = self._volume(volume)
        cache_protected = []
        for seq, req in sorted(v.requests.items()):
            if req.state != ACCEPTED or v.media.has_seq(seq):
                continue
            cache_protected.append({
                "seq": seq, "id": req.rid, "block": req.block,
                "holders": self._holders(v, seq),
            })
        barriers = [
            {
                "id": b.bid, "through": b.through, "confirmed": b.confirmed,
                "waiting_on": [] if b.confirmed else self._barrier_waiting(v, b),
            }
            for b in sorted(v.barriers.values(), key=lambda item: item.through)
        ]
        return {
            "volume": v.name,
            "primary": v.primary,
            "secondary": v.secondary,
            "term": v.term,
            "writable": not v.degraded,
            "degraded": v.degraded,
            "next_seq": v.next_seq,
            "accepted": [seq for seq, req in sorted(v.requests.items())
                         if req.state == ACCEPTED],
            "unconfirmed": sorted(v.unconfirmed),
            "unconfirmed_ranges": self._unconfirmed_ranges(v),
            "orphaned": [seq for seq, req in sorted(v.requests.items())
                         if req.state == ORPHANED],
            "media_seqs": sorted(v.media.all_seqs()),
            "cache_protected": cache_protected,
            "barriers": barriers,
            "read_preview": self._read_preview(v),
        }

    def _read_preview(self, v: VolumeState) -> dict:
        """值班台：接管前后两种读取模式各自能得到什么。"""
        blocks = sorted(v.block_index)
        latest, barrier_views = {}, {}
        for block in blocks:
            latest[block] = self._read_latest(v, block, tick=-1)["detail"]
        for bid, barrier in v.barriers.items():
            if not barrier.confirmed:
                continue
            barrier_views[bid] = {
                block: self._read_barrier(v, block, bid, tick=-1)["detail"]
                for block in blocks
            }
        return {"latest": latest, "confirmed_barriers": barrier_views}

    def _h_inspect(self, r: dict, tick: int) -> list[dict]:
        return [_out("inspect", "ok", volume=r["volume"],
                     detail=self.inspect(r["volume"]), tick=tick)]

    def close(self) -> None:
        for v in self.volumes.values():
            v.journal.close()
            v.media.close()
        for controller in self.controllers.values():
            controller.close()
