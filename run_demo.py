#!/usr/bin/env python3
"""端到端演练：本地块文件 + 合成控制器上的完整故障切换故事。

剧情：
  1. 双控正常，buffered 写双缓存后接纳，direct 写等介质；
  2. 屏障确认前的重叠写，演示屏障点读与最新读两种保证；
  3. 备用缓存盘损坏 + 主端被隔离，切换后卷降级、拒写、读显式范围；
  4. 迟到且一致的介质回执填补确认，卷恢复；伪造/串 term 的事实被筛掉；
  5. 客户端凭原请求号重送，取回原承诺与真实落盘状态。

运行：python3 -I run_demo.py
"""

import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from gateway.console import Console  # noqa: E402
from gateway.fabric import Fabric  # noqa: E402


def line(title: str) -> None:
    print(f"\n=== {title} ===")


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="volgw-demo-") as tmp:
        fabric = Fabric(root=Path(tmp) / "gw")
        console = Console(fabric)

        line("1. 登记卷与双控写")
        print(fabric.register_volume("orders", "A", "B")[0]["detail"])
        fabric.write("orders", "w1", block=0, text="alpha")
        fabric.write("orders", "w2", block=1, text="beta")
        print(fabric.read_latest("orders", 0)["detail"])

        line("2. 屏障与重叠写：f1 覆盖 seq<=1，之后同块再写 gamma")
        fabric.flush("orders", "f1", through=1)
        print("屏障最终状态：", fabric.inspect("orders")["barriers"][0]["confirmed"])
        fabric.write("orders", "w3", block=0, text="gamma")
        print("屏障点读：", fabric.read_barrier("orders", 0, "f1")["detail"]["text"])
        print("最新读　：", fabric.read_latest("orders", 0)["detail"]["text"],
              "basis=", fabric.read_latest("orders", 0)["detail"]["basis"])

        line("3. 备用缓存盘损坏，主端 A 被 term 隔离，B 接管但找不全已接纳写")
        fabric.restart("B", wipe_volumes={"orders"})
        print(fabric.failover("orders", known=[1])[0]["detail"])
        print("降级后新写：", fabric.write("orders", "w4", 2, "delta")[0]["detail"])
        print("不可确认读：", fabric.read_latest("orders", 1)["detail"])

        line("4. 迟到事实筛选：串 term 与伪造文本被拒，一致回执补齐")
        print(fabric._send("media", {"volume": "orders", "seq": 2,
                                     "source_term": 9, "text": "beta"})[0]["detail"])
        print(fabric._send("media", {"volume": "orders", "seq": 2,
                                     "source_term": 1, "text": "forged"})[0]["detail"])
        recovered = fabric._send("media", {"volume": "orders", "seq": 2,
                                           "source_term": 1, "text": "beta"})
        recovered += fabric._send("media", {"volume": "orders", "seq": 3,
                                            "source_term": 1, "text": "gamma"})
        print("引发事件：", sorted({o["event"] for o in recovered}))
        print("恢复后可写：", fabric.inspect("orders")["writable"])

        line("5. 幂等重送与旧端冻结")
        print("原请求号重送：", fabric.resend("orders", "w2", 1, "beta")[0]["detail"])
        print("旧端 A 迟到写：",
              fabric.write("orders", "w2", 1, "beta", controller="A")[0]["detail"])

        line("值班台")
        print(console.render("orders"))
        line("本地落盘文件")
        for path in sorted((Path(tmp) / "gw").rglob("*")):
            if path.is_file():
                print(" ", path.relative_to(Path(tmp) / "gw"), path.stat().st_size, "字节")
        fabric.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
