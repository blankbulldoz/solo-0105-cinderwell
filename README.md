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
| `POST` | `/cw/policy/trial` | `expected`、完整 `values`、`deadline_ms`，登记候选并返回候选身份 |
| `GET` | `/cw/policy/trials`、`/cw/policy/trials/{id}` | 候选列表或单个候选的观察、条件、回执与结束状态 |
| `POST` | `/cw/policy/trial/{id}/withdraw` | 撤回仍在等待的候选 |

名称采用 1 至 36 个 ASCII 字母、数字、连字符或下划线。单槽可声明 1 字节至 8 MiB。读票期限 100 至 60000 毫秒。安装位置可用 `disk_free` 观察卷总体余量。`charged_bytes` 是服务所有尚未解除的声明保留量，包括草稿、封存和待回收的槽。每个实例的票据和内容只在其生命周期内有效。

带截止时间的试运行把候选写入独立记录而不改动现行代次。实际占额与在途读流数同时不高于候选上限并保持 20 毫秒后，服务才发布新代次并在候选记录上留下生效回执；截止前一直不满足则候选到期结束，现行代次和值保持不变。候选只绑定登记时的代次，期间任何发布或恢复都会让该候选随代次结束。等待中的候选可以由值守者撤回，撤回后即使条件随后满足也不会生效。

`.project-runtime.json` 列出各公开工作流的复演命令。示例驱动自己的临时服务和临时目录。自动化测试留待后续工作。

## 运行态观察

`/cw/process` 的 `proc.io.rchar` 来自进程累计读取计数，覆盖缓存命中的读取及进程内其他输入。`disk_free` 属于整个暂存卷。运行态对照时记录前后差值，并与读流完成事件、声明量、字节摘要、策略代次和进程身份联合核对。`examples/walkthrough.py` 可复演关闭读票、撤名、请求断开以及恢复时的在途行为。
