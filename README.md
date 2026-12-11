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
| `PUT` | `/cw/drafts/{id}?offset=0` | 原始请求字节，返回已接纳进度；可带请求标识（见下） |
| `POST` | `/cw/drafts/{id}/seal` | 摘要与封存身份 |
| `POST` | `/cw/drafts/{id}/abort` | 草稿撤销 |
| `GET` | `/cw/receipts/{request_id}` | 按请求标识查询分段写入凭证（接纳／争用／复用） |
| `GET` | `/cw/receipts?slot={id}&outcome=accepted\|contended\|reused\|incomplete&after={seq}` | 凭证尝试账本与分页 |
| `GET` | `/cw/credentials/{request_id}`、`/cw/drafts/{id}/receipts[/{request_id}]` | 凭证查询的别名入口 |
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

## 分段写入凭证

每个追加请求可携带一个调用方生成的请求标识（1 至 128 个字母、数字、`.`、`_`、`-`、`:`），规范载体是请求头 `X-Cinder-Request-Id`；也接受 `Idempotency-Key`、`X-Request-Id`、`X-Cinder-Idempotency-Key` 或查询项 `request_id`（`idempotency_key`/`receipt`/`key` 同义）。不带标识的 `PUT` 保持原有纯追加行为。

服务为每个标识维护一份权威凭证和一条不可变尝试账本，查询时三类结果严格分开：

- `accepted`：原请求完整送达且通过偏移竞争，段已落盘。凭证记录槽身份、偏移、长度、段 SHA-256 与接纳后进度。用同一标识、同一槽/偏移/正文指纹重放时返回原凭证（响应 `idempotent_replay=true`、头 `X-Cinder-Receipt: replayed`），不重复写盘；即使进度已向前或草稿刚封存，`GET /cw/receipts/{id}` 仍回答同一份结果并附当前槽状态与封存摘要。
- `contended`：请求完整送达但在同一偏移竞争中落败（`write_position` 偏移冲突或 `draft_busy` 在写忙碌）。凭证保留其正文摘要、当时可见进度和拒绝原因，并通过 `holder` 指出实际占有该区间的已接纳凭证，直接回答“落盘的是不是自己的数据”。
- `reused`：同一请求标识被用于不同绑定（不同正文/偏移/槽）。请求以 `409 request_reused` 拒绝，复用尝试（含冒充正文与原绑定摘要）记入原凭证的 `reuse_attempts` 和账本；原 `accepted` 凭证永不被覆盖。
- `incomplete`：请求声明了 `Content-Length` 但正文只送完一部分连接即断开。该尝试只进账本（`GET /cw/receipts?outcome=incomplete` 可查，含 declared/received），不生成有效凭证，`GET /cw/receipts/{id}` 为 `404 receipt_missing`，草稿进度不变；用同一标识重发完整字节即可正常接纳，凭证的 `attempts` 会保留此前的截断痕迹。

凭证仅在进程生命周期内有效，与槽身份同生灭；事件窗口中对应 `receipt_accepted`、`receipt_replayed`、`receipt_contended`、`receipt_reused`、`receipt_incomplete` 等序号事件。浏览器工作面的“分段写入凭证”面板可直接查询标识并浏览最近账本。

r004 验收链（12 KiB 草稿、两工人同偏移各写 4 KiB、丢弃竞争响应后凭凭证判定胜负、胜者重放、败者盗用胜者标识、续段封存、半体断连对照、无关槽 128 KiB 限速下载同跑、重发→核对 ≤200 ms、41 次 `/cw/process` 采样 p95 ≤60 ms、同进程、下载字节与封存摘要一致）由下面的脚本复演，任一闸门失败即非零退出：

```sh
python3 examples/accept_r004.py
python3 examples/walkthrough.py receipts && python3 examples/walkthrough.py receipts --contrast
```

## 运行态观察

`/cw/process` 的 `proc.io.rchar` 来自进程累计读取计数，覆盖缓存命中的读取及进程内其他输入。`disk_free` 属于整个暂存卷。运行态对照时记录前后差值，并与读流完成事件、声明量、字节摘要、策略代次和进程身份联合核对。`examples/walkthrough.py` 可复演关闭读票、撤名、请求断开以及恢复时的在途行为。
