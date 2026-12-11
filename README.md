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
| `POST` | `/cw/slots/{name}/retire` | `id`，校验身份后撤名 |
| `POST` | `/cw/reap` | 立即执行一轮有上限的回收 |
| `GET` | `/cw/status`、`/cw/process`、`/cw/events?after=0` | 状态、进程采样、事件页 |
| `GET` | `/cw/policy` | 现行策略和代次 |
| `POST` | `/cw/policy`、`/cw/policy/restore` | `expected` 与完整 `values`，恢复只需 `expected` |

名称采用 1 至 36 个 ASCII 字母、数字、连字符或下划线。单槽可声明 1 字节至 8 MiB。读票期限 100 至 60000 毫秒。安装位置可用 `disk_free` 观察卷总体余量。`charged_bytes` 是服务所有尚未解除的声明保留量，包括草稿、封存和待回收的槽。每个实例的票据和内容只在其生命周期内有效。

`.project-runtime.json` 列出各公开工作流的复演命令。示例驱动自己的临时服务和临时目录。自动化测试留待后续工作。

## 运行态观察

`/cw/process` 的 `proc.io.rchar` 来自进程累计读取计数，覆盖缓存命中的读取及进程内其他输入。`disk_free` 属于整个暂存卷。运行态对照时记录前后差值，并与读流完成事件、声明量、字节摘要、策略代次和进程身份联合核对。`examples/walkthrough.py` 可复演关闭读票、撤名、请求断开以及恢复时的在途行为。

## 读流生命周期与统一归还契约（r008）

另一种客户端复用读流时，一次交付的责任在同一处闭环：`Readers.start` 校验读票、槽身份、窗口与现行代次并预留一个在途读名额，成功打开卷文件后登记 `Slot.readers` 并发出 `read_entered`；传输层固定入场代次的分块与节拍；`Readers.settle` 是唯一归还入口且幂等，三种结局共用同一契约：

| 结局 `read_left.result` | 触发情形 | 归还动作 |
|---|---|---|
| `complete` | 窗口声明字节全部写入套接字（普通结束） | 关文件、`Slot.readers-1`、`Credits.reads-1`、恰好一条终止记录 |
| `peer_closed` | 对端在响应头刷出前或正文发送中关闭/重置连接 | 同上，`sent` 为已成功写入的字节 |
| `setup_failed` | 响应头建立前开读等可控 I/O 失败 | 读名额在入场路径即归还，槽引用从未登记；落一条 `phase=open` 终止记录，HTTP 层仍返回既有 503 |
| `disk_error` | 响应建立后读源文件或写套接字的其他 OSError | 同上 |

每个租约有 `lease_id`，通过响应头 `X-Cinder-Stream` 回给客户端，并写入 `read_entered`/`read_left` 的 `stream` 字段；客户端可用它把自己的连接与事件窗口里唯一的终止记录一一对应。终止记录还带 `ticket`、`edition`、`accepted`、`sent`、`phase` 与 `elapsed_ns`。结算幂等保证：重复收尾不会二次归还名额或产生第二条终止记录。回收循环仍只在 `Slot.readers == 0` 且无有效票据持有时删除文件并释放声明占额——关票、撤名都不会终止已入场的响应。

Linux 同实例四轮交错复演（257024 字节慢读、同票第二次读取、关票/撤名/日常回收交错、一中止一读完、响应头前可控 I/O 失败与正常对照、每轮核对事件/名额/字节/后续开槽、末连接离场 200ms 内手动回收确认占额、`/cw/process` p95 ≤ 60ms、他槽读写继续）：

```sh
python3 examples/r008_lifecycle.py
```

脚本自行拉起唯一服务进程（环回随机端口、临时根目录），通过环境变量 `CINDERWELL_FAULT_SEAM=1` 开启仅复演用的一次性故障武装文件 `.cw-fault-arm.json`（默认关闭，不影响正常行为）；全部断言通过时退出码为 0，并打印 `R008_REPORT` JSON。契约的快速回归测试：

```sh
PYTHONPATH=. python3 -m unittest discover -s tests -p 'test_*.py'
```
