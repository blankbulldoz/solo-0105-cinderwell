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
| `POST` | `/cw/retirements` | `items`（至多 64 个 `name`+`id`），整批原子撤名 |
| `POST` | `/cw/reap` | 立即执行一轮有上限的回收 |
| `GET` | `/cw/status`、`/cw/process`、`/cw/events?after=0` | 状态、进程采样、事件页 |
| `GET` | `/cw/policy` | 现行策略和代次 |
| `POST` | `/cw/policy`、`/cw/policy/restore` | `expected` 与完整 `values`，恢复只需 `expected` |

名称采用 1 至 36 个 ASCII 字母、数字、连字符或下划线。单槽可声明 1 字节至 8 MiB。读票期限 100 至 60000 毫秒。安装位置可用 `disk_free` 观察卷总体余量。`charged_bytes` 是服务所有尚未解除的声明保留量，包括草稿、封存和待回收的槽。每个实例的票据和内容只在其生命周期内有效。

整批撤名 `POST /cw/retirements` 先在同一把状态锁内校验全部条目，再一次性撤下所有名字：任一条目名字缺失（404）、身份已被同名新槽换代（409）或字段无效（400）时整批拒绝，不撤下同批其他名字，状态快照也观察不到部分撤名。成功后名称索引看不到批内任何成员，而旧读票仍按原身份交付原内容，票据关闭或到期后下一轮回收才真正删除文件并释放占额。`python3 examples/batch_verify.py` 复演八槽有效批、七在册加一过期身份对照批、两批有交集的并发请求，并记录同一实例下八槽撤名与进程采样的耗时报告。

`.project-runtime.json` 列出各公开工作流的复演命令。示例驱动自己的临时服务和临时目录。自动化测试留待后续工作。

## 运行态观察

`/cw/process` 的 `proc.io.rchar` 来自进程累计读取计数，覆盖缓存命中的读取及进程内其他输入。`disk_free` 属于整个暂存卷。运行态对照时记录前后差值，并与读流完成事件、声明量、字节摘要、策略代次和进程身份联合核对。`examples/walkthrough.py` 可复演关闭读票、撤名、请求断开以及恢复时的在途行为。
