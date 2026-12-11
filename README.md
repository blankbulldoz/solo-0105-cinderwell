# 炭槽

炭槽在同一 Python 进程中接收、封存和交付外存计算的临时字节。浏览器工作面可直接开槽、追加、取票、试读、撤名和调节现行策略。示例使用合成载荷。

## 运行

需要 Python 3.11 或更新版本，无第三方 Python 依赖。Linux 可显示 `/proc/self/io` 等进程计数。

```sh
python3 -m cinderwell --root /tmp/cinderwell-scratch --port 8769
```

在浏览器打开本机 8769 端口。需要隔离 Linux 时可用 Docker。用 `Ctrl+C` 正常关闭可回收本次进程的暂存目录。

```sh
docker build -t cinderwell-local .
docker run --rm -it -p 127.0.0.1:8769:8769 cinderwell-local
```

## 服务入口

| 方法 | 路径 | 输入或返回 |
|---|---|---|
| `POST` | `/cw/slots` | `name`、`size`，返回草稿身份 `id` |
| `PUT` | `/cw/drafts/{id}?offset=0` | 原始请求字节，返回已接纳进度 |
| `POST` | `/cw/drafts/{id}/seal` | 摘要与封存身份 |
| `POST` | `/cw/drafts/{id}/abort` | 草稿撤销 |
| `POST` | `/cw/slots/{name}/ticket` | `ttl_ms`，返回读票 `ticket` |
| `GET` | `/cw/read/{ticket}?start=0&end=10` | 半开窗字节和 `X-Cinder-*` 响应头 |
| `POST` | `/cw/read/{ticket}/close` | 关闭票据，已接纳读流继续 |
| `GET` | `/cw/read/{ticket}/progress` | 接力消费进度：确认区间并集、可靠续读起点 `resume`、缺口与确认记录 |
| `POST` | `/cw/read/{ticket}/progress/ack` | 分段确认 `{start,end,worker?,key?}`；或 `{segments:[...]}` 批量；`key` 幂等 |
| `GET` | `/cw/progress` | 全部未关闭票据的接力进度快照 |
| `POST` | `/cw/slots/{name}/retire` | `id`，校验身份后撤名 |
| `POST` | `/cw/reap` | 立即执行一轮有上限的回收 |
| `GET` | `/cw/status`、`/cw/process`、`/cw/events?after=0` | 状态、进程采样、事件页 |
| `GET` | `/cw/policy` | 现行策略和代次 |
| `POST` | `/cw/policy`、`/cw/policy/restore` | `expected` 与完整 `values`，恢复只需 `expected` |

名称采用 1 至 36 个 ASCII 字母、数字、连字符或下划线。单槽可声明 1 字节至 8 MiB。读票期限 100 至 60000 毫秒。安装位置可用 `disk_free` 观察卷总体余量。`charged_bytes` 是服务所有尚未解除的声明保留量，包括草稿、封存和待回收的槽。每个实例的票据和内容只在其生命周期内有效。

`.project-runtime.json` 列出各公开工作流的复演命令。示例驱动自己的临时服务和临时目录。`tests/` 下有标准库 `unittest` 覆盖进度合并、幂等与身份绑定；端到端接力验收见下节。

## 两工人接力消费进度

下载工人可能在半路上被替换：读流端点计量的是写入套接字的字节（断连时停在半路，记为 `read_left.result=peer_closed` 与 `sent`），它不等于工人真正处理并验收的位置。新增的消费进度以**分段确认**为唯一可信事实，按读票登记并绑定票据指向的封存身份：

- 确认区间允许乱序到达、允许重叠与重复；服务端只做区间并集合并，不把任何单个确认当成覆盖式游标。
- `resume`（等同 `contiguous_end`）是从 0 开始的**已确认连续前缀**末端。乱序确认的 `[32KiB,48KiB)` 不会把起点抬过 `[16KiB,32KiB)` 缺口；缺口未确认时 `resume` 不前进。
- 迟到的旧工人确认带相同 `key` 时原样返回首次记录（`replayed:true`）；落在已确认区间内的新确认只做并集。任何碰撞后连续前缀都只增不退。
- 进度随原票解析到原槽身份；交班期间撤名并以同名槽换上不同内容后，接班者凭原票查到的进度与读到的字节仍是原身份（响应头 `X-Cinder-Slot`/`X-Cinder-Digest` 可核对）。票据关闭或到期后进度入口随票据失效，回收仍受有效票据与在途引用阻挡。

完整场景固定使用 257024 字节槽（`bytes(range(251)) * 1024`）、4 KiB 分块与每块 8 ms 等待：第一位工人处理并确认 `[0,16KiB)`、`[32KiB,48KiB)`，交班前安排一次全槽慢读中途断连；接班者查到 `resume=16384`，补齐 `[16KiB,32KiB)` 后连续前缀到达 48 KiB，才读 `[48KiB,257024)` 并确认。脚本对照 `normal` 与 `chaos`（交班并发注入迟到确认、缺口读只收一块即断）两种工况，并断言全部不变量与字节/分段对账。

```sh
# 同一 Linux 进程内启动服务线程并完成两种工况；含 200ms 续读查询与 /cw/process p95<=60ms 硬指标
python3 examples/relay_handoff.py

# 经由 walkthrough 的子进程服务复演同一流程（默认正常交班，--contrast 为碰撞工况）
python3 examples/walkthrough.py relay
python3 examples/walkthrough.py relay --contrast

# 进度模块与 HTTP 契约的单元测试
python3 -m unittest discover -s tests -v
```

`relay_handoff.py` 以退出码 0 和 `RELAY_HANDOFF_OK` 表示通过，并打印每个工况的中断发送量、`resume` 序列、换名前后身份摘要、续读查询毫秒数与进程采样 p95。

## 运行态观察

`/cw/process` 的 `proc.io.rchar` 来自进程累计读取计数，覆盖缓存命中的读取及进程内其他输入。`disk_free` 属于整个暂存卷。运行态对照时记录前后差值，并与读流完成事件、声明量、字节摘要、策略代次和进程身份联合核对。`examples/walkthrough.py` 可复演关闭读票、撤名、请求断开以及恢复时的在途行为。
