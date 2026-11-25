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
