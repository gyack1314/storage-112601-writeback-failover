# 存储网关的写回确认与双控制器接管

块号从 0 开始。term 对每卷选主生效，seq 是该卷分配给写操作的稳定顺序。数据段为合成字符串。

## 输入消息

每个 JSONL 文件是一段独立输入记录。每行包括整数秒点 at、消息名称 kind 与对象 record。at 代表中间件收到消息的时刻，同一秒内按行序提交。业务时间和对应回执引用写在 record 中。

- **volume**　登记卷 volume、初始 primary、secondary 和 term。
- **write**　卷的 controller 接到请求 id，写 block/text，mode 为 buffered 或 direct。
- **mirrored**　备用对 volume/seq 提供已经持久缓存的事实，携带 source_term 与 text。
- **media**　介质对 volume/seq 回报确实写入的 text，说明实际写属于哪个 source_term。
- **flush**　客户端申请 flush id 到此前已经接纳的写边界，through 为该屏障最后一项。
- **read**　按 volume/block 读取，flush 可附已经确认的屏障身份。
- **promote**　为卷更换 primary 并递增 term，known 是候选者可从自己缓存实际取回的序号列表。
- **restart**　指定 controller 重启。
- **inspect**　按 volume 查询。

## 示例

- screen-old-media-and-write.jsonl
- candidate-misses-an-accepted-sequence.jsonl

## 读取演练资料

运行环境为 Python 3.11，只使用标准库。在根目录运行以下命令可核对文件格式及读取接口。

    python3 scenario_reader.py examples
    python3 -m unittest discover -v

资料读取器会按文件统计各类参与方消息的数量。演练记录只描述各参与方交给系统的输入。

---

# 本地卷存储网关实现（gateway/）

只用标准库，全部状态落在本地块文件与 fsync 追加日志上，进程全部退出后可凭磁盘重建。
隔离模式（`-I`）下脚本目录仍在 `sys.path`，因此提供根目录入口脚本。

## 目录与落盘布局

    gateway/
      framing.py     长度前缀 JSON 帧的追加日志（append+fsync，残缺尾巴显式报错）
      media.py       合成介质：版本化 media.log + 对齐扁平 blocks.bin（4096B/块）
      controller.py  合成控制器：每控制器每卷一份持久缓存日志，支持重启与缓存盘抹除
      engine.py      网关核心：接纳裁决、屏障、筛选、term 隔离、切换降级与恢复
      fabric.py      合成环境：自动镜像/介质回执、故障注入与离散 tick 事件泵
      runner.py      JSONL 场景回放器（消费 examples/ 的九类消息）
      console.py     值班台渲染
    run_console.py   回放一个 JSONL 并打印回执轨迹与值班视图
    run_demo.py      不依赖 JSONL 的端到端故障切换故事
    run_tests.py     隔离模式全量测试入口
    tests/           29 个 unittest（持久化、语义、切换、恢复、场景契约）

运行后的数据目录（以 Fabric 为例）：

    controllers/<名>/cache-<卷>.log     控制器持久缓存帧
    gateway/vol-<卷>/requests.log      请求承诺、屏障、term/隔离等网关事实
    gateway/vol-<卷>/media.log         介质版本日志（屏障点读的唯一依据）
    gateway/vol-<卷>/blocks.bin        对齐扁平块文件，就地覆盖，可直接按偏移查看

## 承诺规则（engine.py）

- **buffered 接纳**：主端与备用端缓存都 fsync 可在重启后找回，**或**该 seq 已在介质
  版本日志中。单份普通缓存只得到 `submitted`，不会回复 `accepted`。
- **direct 接纳**：只认介质回执，镜像双份不能凑数。
- **屏障**：`through` 内每个 seq 都在介质日志中才 `confirmed`；缓存复制成功不算数。
  屏障先等待、后由迟到介质回执自动确认。未确认屏障不提供时点读。
- **两种读互不混淆**：最新读取该块最大已接纳 seq（标注 media/cache/unconfirmed）；
  屏障点读只解释介质日志中 `seq <= through` 的版本。重叠写因此可以乱序落盘，
  旧屏障永远读不到新数据——介质保留全部版本，不做"只留最新块"的合并。
- **切换（promote）**：term 必须 +1；旧主端进入 fenced 集合，其缓存不再算持有者，
  直到它重启重新融入。候选者 `known` 与其缓存文件对账：虚报的序号剔除，缓存里有但
  候选者承认找不回的条目同样剔除。已接纳写按 介质 / 候选缓存 / 缺失 三分类；
  有缺失即卷降级：拒写（`degraded-readonly`），读返回 `unconfirmed` 与压缩后的
  不可确认区间；其他卷照常写入。仅 `submitted` 的写标记为 `orphaned`，不构成承诺。
- **迟到事实筛选**：`mirrored`/`media` 必须命中请求日志中的真实 seq，且
  `source_term` 与 `text` 完全一致才采信，否则分别以 term-mismatch/text-mismatch/
  unknown-seq 拒绝并留审计。一致的介质回执可填补降级缺口并自动恢复可写。
- **幂等**：原请求号重送只查原承诺与当前真实落盘状态（`write_resend`），不分配
  新 seq、不形成新写；被拒请求号也记住原因。旧 term 的写一律 `stale-term`。

## 值班台（inspect）

按卷给出：当前主备与 term、是否可写及降级原因、已接纳/介质/不可确认 seq 与区间、
孤儿提交、仍仅靠缓存保护的写及其持有者、每个屏障的等待原因（未落介质 seq 列表）、
接管前后两种读取模式在每个块上的预览。

## 运行

    python3 -I run_console.py examples/screen-old-media-and-write.jsonl
    python3 -I run_console.py examples/candidate-misses-an-accepted-sequence.jsonl
    python3 -I run_demo.py
    python3 -I run_tests.py
    python3 -m unittest discover -v      # 原有契约读取器测试

## 编程接口速览

    from gateway.fabric import Fabric
    fabric = Fabric(root="./data")                 # 也可传入自定义控制器名
    fabric.register_volume("v", "A", "B")
    fabric.write("v", "w1", block=0, text="x")     # buffered/direct
    fabric.flush("v", "f1", through=1)
    fabric.read_latest("v", 0)
    fabric.read_barrier("v", 0, "f1")
    fabric.failover("v", known=[1])                # known 可显式制造缺口
    fabric.restart("B", wipe_volumes={"v"})        # 缓存盘损坏注入
    fabric.inject("v", "drop-mirror", "slow-mirror", "lose-media-ack")
    fabric.inspect("v")
