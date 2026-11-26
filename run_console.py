#!/usr/bin/env python3
"""值班台入口：回放 JSONL 场景并打印回执轨迹与各卷值班视图。

用法：python3 -I run_console.py examples/screen-old-media-and-write.jsonl
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from gateway.console import Console  # noqa: E402
from gateway.runner import ScenarioRunner, format_trace  # noqa: E402


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print(__doc__)
        return 2
    import tempfile

    with tempfile.TemporaryDirectory(prefix="volgw-console-") as data_dir:
        runner = ScenarioRunner(data_dir)
        trace = runner.run_file(Path(argv[1]))
        print(format_trace(trace))
        print()
        view = type("GatewayView", (), {"inspect": runner.gateway.inspect})()
        console = Console(view)
        for volume in sorted(runner.gateway.volumes):
            print(console.render(volume))
            print()
        runner.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
