"""值班台：谁能写、哪些写仍靠缓存、刷新为何等待、两种读各得到什么。

两种用法：
  1. Python API：Console(fabric).report(volume)
  2. CLI：回放一个 JSONL 场景并打印每个卷的值班视图
       python3 -m gateway.console examples/screen-old-media-and-write.jsonl
"""

from __future__ import annotations

import argparse
import tempfile
from pathlib import Path

from .runner import ScenarioRunner, format_trace


class Console:
    def __init__(self, fabric):
        self.fabric = fabric

    def report(self, volume: str) -> dict:
        return self.fabric.inspect(volume)

    def render(self, volume: str) -> str:
        info = self.report(volume)
        lines = [
            f"卷 {info['volume']}　term={info['term']}　"
            f"主端={info['primary']}　备用={info['secondary']}　"
            f"可写={'是' if info['writable'] else '否（降级只读）'}",
            f"已接纳 seq={info['accepted']}　介质 seq={info['media_seqs']}　"
            f"不可确认={info['unconfirmed_ranges'] or '无'}　"
            f"孤儿提交={info['orphaned'] or '无'}",
        ]
        if info["cache_protected"]:
            lines.append("仍仅靠缓存保护的写：")
            for item in info["cache_protected"]:
                lines.append(
                    f"  seq={item['seq']} id={item['id']} block={item['block']} "
                    f"持有者={item['holders']}"
                )
        else:
            lines.append("仍仅靠缓存保护的写：无")
        lines.append("刷新屏障：")
        for barrier in info["barriers"]:
            if barrier["confirmed"]:
                lines.append(f"  {barrier['id']} through={barrier['through']} 已确认")
            else:
                lines.append(
                    f"  {barrier['id']} through={barrier['through']} 等待中，"
                    f"未落介质 seq={barrier['waiting_on']}"
                )
        lines.append("读取预览：")
        for block, detail in sorted(info["read_preview"]["latest"].items(),
                                    key=lambda item: int(item[0])):
            lines.append(
                f"  [最新读] block={block} basis={detail['basis']} "
                f"seq={detail.get('seq')} text={detail.get('text')!r}"
            )
        for bid, views in info["read_preview"]["confirmed_barriers"].items():
            for block, detail in sorted(views.items(), key=lambda item: int(item[0])):
                lines.append(
                    f"  [屏障 {bid}] block={block} through={detail['through']} "
                    f"text={detail.get('text')!r}（仅介质版本，时点解释）"
                )
        return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="本地卷存储网关值班台")
    parser.add_argument("scenario", type=Path, help="JSONL 演练记录")
    parser.add_argument("--data-dir", type=Path, default=None,
                        help="持久化目录（默认临时目录）")
    args = parser.parse_args()

    if args.data_dir is None:
        tmp = tempfile.TemporaryDirectory(prefix="volgw-console-")
        data_dir = Path(tmp.name)
    else:
        data_dir = args.data_dir
    runner = ScenarioRunner(data_dir)
    trace = runner.run_file(args.scenario)
    print(format_trace(trace))
    print()
    gateway_view = type("GatewayView", (), {"inspect": runner.gateway.inspect})()
    console = Console(gateway_view)
    for volume in sorted(runner.gateway.volumes):
        print(console.render(volume))
        print()
    if args.data_dir is None:
        runner.close()
        tmp.cleanup()
    else:
        runner.close()


if __name__ == "__main__":
    main()
