"""把 examples/ 下的 JSONL 演练记录回放为可断言的回执序列。

运行器只负责按输入契约驱动网关：镜像与介质事实来自记录本身，
网关负责全部裁决（接纳、筛选、屏障、降级、幂等）。
"""

from __future__ import annotations

import json
from pathlib import Path

from .controller import Controller
from .engine import Gateway

SUPPORTED = {
    "flush", "inspect", "media", "mirrored",
    "promote", "read", "restart", "volume", "write",
}


def iter_scenario(path: Path):
    # 复用仓库根的契约读取器，保证与 examples 校验同源。
    from scenario_reader import iter_messages

    yield from iter_messages(path, SUPPORTED)


class ScenarioRunner:
    def __init__(self, root: str | Path):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        # 控制器名在所有场景里汇总创建，未出现的控制器不会被触达。
        self.controller_objs: dict[str, Controller] = {}
        self.gateway: Gateway | None = None
        self.trace: list[dict] = []

    def _ensure_gateway(self, names: set[str]) -> None:
        if self.gateway is None:
            for name in sorted(names):
                self.controller_objs[name] = Controller(
                    name, self.root / "controllers"
                )
            self.gateway = Gateway(self.root / "gateway", self.controller_objs)

    def run_file(self, path: str | Path) -> list[dict]:
        path = Path(path)
        events = list(iter_scenario(path))
        names = {row["record"].get("controller") for row in events}
        names |= {row["record"].get("primary") for row in events}
        names |= {row["record"].get("secondary") for row in events}
        names.discard(None)
        self._ensure_gateway(names)

        local_trace = []
        for row in events:
            kind, record, at = row["kind"], row["record"], row["at"]
            try:
                outcomes = self.gateway.handle(kind, record)
            except Exception as error:  # 契约级错误也要留在轨迹里
                outcomes = [{"event": kind, "status": "engine-error",
                             "volume": record.get("volume"),
                             "id": record.get("id"), "seq": record.get("seq"),
                             "detail": {"error": str(error)}, "tick": at}]
            for outcome in outcomes:
                entry = {"at": at, "kind": kind, **outcome}
                self.trace.append(entry)
                local_trace.append(entry)
        return local_trace

    def close(self) -> None:
        if self.gateway is not None:
            self.gateway.close()


def format_trace(trace: list[dict]) -> str:
    lines = []
    for entry in trace:
        detail = entry.get("detail") or {}
        compact = json.dumps(detail, ensure_ascii=False, separators=(",", ":"))
        lines.append(
            f"t={entry['at']:>2} {entry['kind']:<8} -> {entry['event']} "
            f"[{entry['status']}] {compact}"
        )
    return "\n".join(lines)
