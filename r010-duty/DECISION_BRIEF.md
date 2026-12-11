# 炭槽 8 KiB 接纳轮次 · 值守决策说明（r010）

- 适用场景：外存作业下一轮要开 **8 KiB** 槽；卷余量充足，`POST /cw/slots` 却收到 `429 space_limit`。
- 实测对象：本机 Linux（Python 3.11.2，服务无第三方依赖）上由 `r010-duty/lab.py` 自启的两个同构实例，现行限额分别为 **12 KiB（`limit_bytes=12288`，PID 9799）** 与 **16 KiB（`16384`，PID 14290）**。
- 实测批次：RUN_ID `20261211-042215`，60 个试验（每组 30 个，主矩阵每格 3 次重复），全程并发持续短读与进程采样。原始记录：`out/trials-full.json`、`out/trials.jsonl`、`out/results.json`、`out/sampler-g12.jsonl`、`out/sampler-g16.jsonl`；自动数据表：`out/DATA_APPENDIX.md`。
- 基线核对：仓库自带 16 条公开工作流在默认/对照两种工况下全部复演通过（`python3 examples/walkthrough.py <scene> [--contrast]`），未改动服务源码。

---

## 0. 值守判定卡（先看这一段）

**拒绝原因是服务内逻辑声明占额触顶，不是卷满。** 实测所有轮次卷剩余 ≈ **85.51 GiB**（`/cw/process.disk_free` = 91,813,892,096–91,814,854,656 B），而 8 KiB 开槽回执在 A/B 两轮、两个限额组中完全相同：

```
HTTP 429 {"error":"space_limit","message":"暂存占额不足，请等待回收后再接纳。"}
```

接纳判据只有一条（`cinderwell/store/credits.py:11`）：

```python
if self.slots >= 512 or self.bytes + size > policy.limit_bytes:  # 拒绝
```

设现行限额为 `L`、开新槽目标 `S=8192`，先算**账面缺口**：

```
G = charged_bytes + 8192 - L      # G <= 0 时本就应直接接纳；G > 0 即必须净释放 G 字节
```

本轮处置顺序（实测支撑见后文各节）：

1. **先读 `/cw/status` 分类占额**，不要看卷余量、不要只翻事件尾页：
   - `state=retired` 且 `readers=0` 且 `tickets=0`：**可立即回收**（无票待回收槽、已撤名且票已失效的槽）。
   - `state=draft` 且只写了一部分：先 `POST /cw/drafts/{id}/abort`——注意 abort **只移入回收队列、不还占额**，必须再 reap。
   - `retired` 但 `tickets>0`（有效票持有）：先安排消费者 `POST /cw/read/{ticket}/close`（或等 TTL）；**关票不释放字节**。
   - `retired` 但 `readers>0`：存在“票已关/已撤名但读流还在途”的旧读，reaper 会跳过它（`cinderwell/store/reaper.py:38`），只能等该流 `read_left` 收尾。
2. **能在 250 ms 内凑齐 G 就走释放路径**：`abort 草稿 → close 活票 → POST /cw/reap`，按 `sweep.removed` 与回读后的 `charged_bytes` 对账，必要时再 reap 一轮，然后试开 8 KiB。
   - 紧凑看板上单轮回收实测 **0.7–1.7 ms** 即接纳；含约 80 ms 短在途收尾的 B 类轮次，3 次重复 T = **86.1–89.7 ms（12 KiB 组）/ 78.8–84.9 ms（16 KiB 组）**，全部 < 250 ms。
3. **若边际字节被长在途旧读锁住、估算收尾 > ~200 ms（A 类构造实测旧读 627–634 ms、释放到开槽中位 525/537 ms，3/3 超过 250 ms）**：不要反复 reap 空转。两个合规选择：
   - **推迟这轮 8 KiB 作业**到旧读 `complete` + 下一轮 reap 之后（值守等待点：`status.active_reads==0` 且事件出现该槽 `read_left result=complete`）；
   - 或经值班授权在**同一进程**发布最小临时限额 `limit_bytes = charged_bytes + 8192`（等号可接纳；实测 1.1–3.2 ms 开槽，6/6 成功），并在回收完成、`charged ≤ L-8192` 后立即把限额改回 `L`。
4. **停止抬上限的红线**（实测边界，见 §4）：
   - 抬限阈值是 `new_limit ≥ charged + 8192`；`charged+8192-1` 实测仍 429；只把限额抬到 `L+8192` 在重看板上 6/6 仍被拒。
   - 禁止连续小步抬限追被旧读/活票卡住的账面：每次发布只产生新代次、重置回收节拍，**不释放一个字节**。第二次仍需抬限、或抬到临界值仍拒、或出现 `reap failed`/`disk_error`/`active_reads` 不归零，立即停止抬限并转故障处置。

---

## 1. 实验构造：两组限额 × 四类占额 × 一张“关票但在途”的票

### 1.1 两个限额组（Linux 本机真实服务进程）

| 组 | 启动方式 | 决策代次限额 | 实例 PID（全程不变） | 暂存根 |
|---|---|---|---|---|
| G12 | `python3 -m cinderwell --root /tmp/r010-duty-20261211-042215/g12 --port 0` | `limit_bytes=12288`（12 KiB） | 9799 | 独立 `cw-*` 临时目录 |
| G16 | 同上，root `.../g16` | `limit_bytes=16384`（16 KiB） | 14290 | 独立 `cw-*` 临时目录 |

建板阶段先发布宽松代次（1 MiB）创建大槽，再发布收紧代次到 12/16 KiB——这对应真实值守中“上限收紧、已接纳工作继续运行”的情形（`README.md` 同进程调节节）。策略六项完整提交，`expected` 用 `GET /cw/policy` 的现行代次；读流固定入场代次的 `chunk_bytes/pause_ms`（`cinderwell/transport/streams.py:21-27`）。

### 1.2 每轮看板混入的四类占额（A/B 两轮同构，每组各复现 3 次）

所有板在决策瞬间的**账面总额严格相等：`charged_bytes=82176` B**（看板 81920 B + 常驻 256 B 短读探针槽），`retired_count=3`、`status` 槽条目 5、`active_reads=1`。

| 类别 | Round A（长在途挡道，释放序 α） | Round B（队列/草稿先放，释放序 β） |
|---|---|---|
| 有票撤名槽（活票，撤名后仍按旧身份交付） | `ha-A` **8192 B**，`state=retired, tickets=1, readers=0` | `ha-B` **32768 B**，`tickets=1` |
| 没票待回收槽 | `n-A` **4096 B**，retired 无票无读 | `n-B` **20480 B** |
| 已预留、只写一部分的草稿 | `d-A` 声明 **4096 B**，已写 **1024 B**，state=draft | `d-B` 声明 **16384 B**，已写 **4096 B** |
| **票已关闭但读流还在途** | `fb-A` **65536 B**：节拍代次 `chunk=4096,pause=40ms` 全窗读（16 块、15 次停顿，名义 ≈600 ms）；流启动后立即 `POST .../close`，决策面 `tickets=0, readers=1` | `fb-B` **12288 B**：同节拍（3 块、2 次停顿，名义 ≈80 ms）；同样先关票、读流在途 |
| 合计声明 | 81920 B（+探针 256） | 81920 B（+探针 256） |

另有紧凑边界板 M（每组一块，见 §4），把四类结构缩到限额附近，用于单动作充分性与抬限临界值测量。

### 1.3 持续观察条件（“同一实例”口径）

每个组的整个会话（10.7 s 墙钟、30 个试验）内，两个后台线程不停：

- **进程采样**：每 20 ms 一次 `GET /cw/process`，逐条记录客户端请求延迟；
- **持续短读**：每 25 ms 对常驻 256 B 探针槽发一次 32 B 半开窗读，逐字节比对，票据每 15 s 续期；
- 另有事件游标轮询线程按 `after=<cursor>` 连续消费事件页。

| 组 | 采样数 | 覆盖跨度 | p50 | **p95** | p99 | max | 错误 | PID 变化 |
|---|---|---|---|---|---|---|---|---|
| G12 | 458 | 10.47 s | 0.737 ms | **1.424 ms** | 1.940 ms | 2.068 ms | 0 | 否（恒 9799） |
| G16 | 462 | 10.48 s | 0.741 ms | **1.348 ms** | 2.251 ms | 2.586 ms | 0 | 否（恒 14290） |

**进程采样请求 p95 ≈ 1.4 ms，远优于 60 ms 上限**（含建连、HTTP、服务端读 `/proc/self/io`、`/proc/self/status` 与 `statvfs`、JSON 解析的客户端全口径）。短读 G12 381/381、G16 382/382 字节核验通过，短读 p95 分别 1.097 / 1.250 ms。

计时口径：`T_admit` 从发出第一个处置请求前的 `perf_counter` 起，到收到 8 KiB `POST /cw/slots` 的 **201 回执**止，包含建连与全部等待；每个策略在全新同构看板上重复 3 次（动作之间由清理流程回收干净，每轮后 `charged` 回到 256 B）。

---

## 2. 两轮“表面相近、释放顺序不同”的实测对照

### 2.1 决策面：账面、卷余量、回执三者确实相近

以每组 `release` 策略第 1 次重复的决策瞬间为例（完整 60 条记录中每个试验都有同样快照）：

| 表面观察 | G12 Round A | G12 Round B | G16 Round A | G16 Round B |
|---|---|---|---|---|
| `charged_bytes` | **82176** | **82176** | **82176** | **82176** |
| `retired_count` | 3 | 3 | 3 | 3 |
| status 槽条目（含草稿/探针） | 5 | 5 | 5 | 5 |
| `active_reads` | 1 | 1 | 1 | 1 |
| `disk_free`（整卷） | 91,814,854,656 B ≈ 85.51 GiB | 91,813,892,096 B ≈ 85.51 GiB | 91,813,892,096 B | 91,813,892,096 B |
| 8 KiB 开槽回执 | 429 `space_limit`（0.362 ms） | 429 `space_limit`（0.487 ms） | 429 `space_limit`（0.469 ms） | 429 `space_limit`（0.555 ms） |
| 决策代次 | 10 | 76 | 10 | 76 |
| 事件页 `after=0` | seq 1..154，gap=false，154 条 | seq 877..1132，**gap=true**，256 条 | seq 1..156，gap=false | seq 879..1134，**gap=true** |

卷余量在所有 60 个试验的采样中始终处于 85.51 GiB 这一量级（G12 全程 min/max 仅差 962,560 B；G16 完全不变），对 12/16 KiB 限额是约 7,000–10,000 倍的余量。**卷剩余对 A/B 没有任何区分度。**

### 2.2 释放顺序与结果：同形的动作序列，不同的关键路径

两轮的服务端事件**类型序列完全同形**：

```
refusal(探针) → draft_aborted → ticket_closed(HA) → sweep[删3] → refusal(开槽试一次)
             → read_left(FB 大读) → sweep[删FB] → draft_opened(8KiB 新槽)
```

差别在每一步释放的字节、被在途旧读锁住的时长，以及由此决定的 `T_admit`。

**Round A（G12，uid b1236966）——长在途槽是边际必需，必须推迟：**

| 步骤 | t（ms） | 实测结果 |
|---|---|---|
| abort 部分草稿 D | 0.477 | D 移入 retired（占额未释放） |
| close 活票 HA | 0.835 | `{closed:true}`，HA 的 holdings 归零 |
| reap 第 1 轮（事件 seq164） | 1.242 | 删除 HA 8192 + N 4096 + D 4096（共 **16384 B**）；`remaining=1`，`charged=65792`（= FB 65536 + 探针 256） |
| 试开 8 KiB（seq165） | — | 429 `space_limit`：65792+8192 ≫ 12288 |
| 等 FB 在途读收尾 | 526.5 | 客户端 65536 B 收齐且 SHA-256 与封存摘要一致；服务端 `read_left` seq202：`result=complete, elapsed=633.5 ms, edition=9`（固定节拍代） |
| reap 第 2 轮（seq204） | 527.14 | 删除 FB 65536；`charged=256`；四个身份文件全部消失（宿主目录实测） |
| **8 KiB 开槽 201（seq206）** | **527.598** | 新草稿 id `3ab32212…` |

3 次重复 T = **[527.598, 522.735, 525.156] ms，中位 525.156，全部 > 250 ms**。G16 同构 A 轮 T = **[522.208, 545.475, 536.826] ms，中位 536.826**（FB 服务端计时 627.0 ms）。

**Round B（G12，uid 99e301b6）——大头在可还票/可撤稿/无票槽，短在途不拖垮预算：**

| 步骤 | t（ms） | 实测结果 |
|---|---|---|
| abort D（16384 B 草稿，仅写 4096） | 0.240 | 移入 retired |
| close HA 活票（32768 B） | 0.489 | closed |
| reap 第 1 轮（seq1140） | 0.859 | 一轮删除 HA 32768 + N 20480 + D 16384（共 **73728 B**）；`remaining=1`，`charged=12544`（= FB 12288 + 探针 256） |
| 试开 8 KiB（seq1141） | — | 仍 429：12544+8192=20736 > 12288（G16 下 20736 > 16384 同样拒） |
| 等 FB 短在途收尾 | 88.3 | 12288 B 全量 SHA-256 一致；服务端 `read_left` seq1148：`complete, elapsed=87.7 ms, edition=75` |
| reap 第 2 轮（seq1149） | 88.904 | 删除 FB 12288；`charged=256` |
| **8 KiB 开槽 201（seq1150）** | **89.398** | 新草稿 id `1a9b2160…` |

3 次重复 T = **[89.398, 89.743, 86.061] ms，中位 89.398，全部 < 250 ms**。G16 B 轮 T = **[82.318, 78.809, 84.881] ms，中位 82.318**（FB 服务端 82.4 ms）。

> 关键含义：两轮在值守者第一眼能拿到的四个公开数字（`charged`、`disk_free`、回执码、甚至事件类型序列）上几乎无法区分；**差异只藏在 `status` 每槽的 `tickets/readers/state/size` 与在途读的剩余时长里**。这正是不能凭卷余量或事件尾页下结论的实证原因（§5 展开）。

---

## 3. 两种在线动作的计时对比（同一实例、观察全程持续）

下表每格 3 次重复，T 口径统一为“开始处置 → 201 开槽”（原始数据见 `out/DATA_APPENDIX.md` §3）：

| 限额组 | 看板轮 | 动作 | 接纳 | T 各次（ms） | 中位 | 判定（250 ms） |
|---|---|---|---|---|---|---|
| G12 | A 长在途 | **完整释放**（abort+close+reap+等旧读+reap+开槽） | 3/3 | 527.6 / 522.7 / 525.2 | 525.2 | **不能在 250 ms 内** |
| G12 | A 长在途 | **原进程最小抬限** `limit=charged+8192=90368` 后开槽 | 3/3 | 3.171 / 1.311 / 1.070 | 1.311 | **可，≈1–3 ms** |
| G12 | B 短在途 | **完整释放** | 3/3 | 89.4 / 89.7 / 86.1 | 89.4 | **可** |
| G12 | B 短在途 | **原进程最小抬限** | 3/3 | 1.405 / 1.108 / 1.075 | 1.108 | **可** |
| G16 | A 长在途 | 完整释放 | 3/3 | 522.2 / 545.5 / 536.8 | 536.8 | **不能在 250 ms 内** |
| G16 | A 长在途 | 最小抬限 | 3/3 | 1.554 / 1.106 / 1.128 | 1.128 | **可** |
| G16 | B 短在途 | 完整释放 | 3/3 | 82.3 / 78.8 / 84.9 | 82.3 | **可** |
| G16 | B 短在途 | 最小抬限 | 3/3 | 1.605 / 1.206 / 1.173 | 1.206 | **可** |
| G12 与 G16 | A、B（共 4 个“组×轮”格） | 只跑一轮 `POST /cw/reap` | 每格 0/3，共 12 个试验全拒 | — | — | **仍不能接纳**（见 §4.1） |
| G12 与 G16 | A、B（共 4 个“组×轮”格） | 只抬到 `L+8192`（+8 KiB） | 每格 0/3，共 12 个试验全拒 | — | — | **仍不能接纳**（见 §4.4） |

**工况结论：**

- **能在 250 ms 内接纳的工况**：① 可立即回收字节覆盖缺口（紧凑板实测开槽 0.7–1.7 ms）；② 释放序列的边际等待是 ~80 ms 级短旧读（B 轮 79–90 ms）；③ 值班授权下的最小借限（1.1–3.2 ms）。所有纯控制面步骤（abort/close/policy/reap/grant）本身都是亚毫秒到 2 ms 级，250 ms 预算几乎全部消耗在等待保留边界上的旧读。
- **必须推迟的工况**：边际字节被长在途旧读持有，且该读按入场节拍的剩余时间 > ~200 ms（A 轮实测关键路径 ~520–545 ms）。此时任何“多跑回收”都只会跳过该槽（reap 回执 `removed` 不含它、`remaining` 仍为 1），反复调用不改变 T；合规做法是等 `read_left` 后再 reap，或改用最小借限保住 SLA。

---

## 4. 每项动作：何时够、何时不够、何时停止抬上限

### 4.1 多跑回收（`POST /cw/reap`，以及后台回收循环）

机制边界（`cinderwell/store/reaper.py:28-52`）：每轮先 `tickets.prune`，再按 `state.retired` 插入序扫描；对每个槽，**只要 `slot.readers>0` 或存在未过期票持有（`state.tickets.holdings`）就 `continue` 跳过**；只有 `disk.remove` 成功后才删 `retired/by_id` 并 `credits.release(slot.size)`。每轮尝试上限 `reap_items`（策略界 1–64，默认 8），**计数只计 removed+failed，被跳过的持票槽不占批次**；因此一批可删件很多时，一轮只删插入序最前的 `reap_items` 个，需要再调一轮。后台循环节拍 `reap_every_ms` 界 40–10000（默认 250）；发布策略会唤醒并重置该节拍。

- **足以恢复 8 KiB**：队列中（或本批 `reap_items` 内）的无票、无读撤名槽 + 已 abort 草稿，其删除字节合计 ≥ `G`。
  - 实测紧凑板 G12：N=8192 B 无票槽在前，单次 reap 删除它后 `charged` 10496→2304，试开 `2304+8192=10496 ≤ 12288` → **201，T=1.21 ms**。G16 同构（N=8192，C0=12544→4352，`4352+8192=12544 ≤ 16384`）→ **T=1.32 ms**。
  - B 轮 reap1 一次释放 73728 B（三个可删件同批），把缺口压缩到只剩短在途槽。
- **仍然不能接纳**：
  - 阻挡件有活票或在途读：A 轮 reap_only 只删掉 N=4096（`charged` 82176→77824），8 KiB 仍 429，3/3；
  - 可删量 < G：B 轮 reap_only 删 N=20480（→61696），仍 429，3/3；
  - 批次被前面的可删件占满：看回执 `removed` 长度是否等于 `reap_items`、`remaining` 是否 >0，是则再 reap 一轮；
  - `sweep.failed` 非空（删除 OSError）：占额不释放，按 `disk_error` 路径查介质/权限，不要重复盲目调用。
- **值守要点**：以 reap 响应里的 `removed`（身份 id）+ 随后 `/cw/status` 的 `charged_bytes` 对账；事件页的 `sweep` 事件带同样的 removed/failed 与 edition。

### 4.2 安排消费者交还票（`POST /cw/slots/{name}/ticket` 签发的票 → `POST /cw/read/{ticket}/close`）

机制边界（`cinderwell/store/tickets.py:45-65`）：close 把票从 `active/by_slot` 移除并记 `ticket_closed`，`holdings` 随即为 0；但 close **不触碰 `slot.readers`，不中断已入场响应**（`cinderwell/transport/streams.py` 的循环只在发完窗口或连接异常时走 `finally → readers.finish`）。票据也可等 TTL（100–60000 ms）由 prune 失效。

- **足以恢复**：close 是回收“有票撤名槽”的**必要前置**；close 之后若该槽 `readers=0`，下一轮 reap 即删除并归还全部声明量。B/A 旗舰轮中 close HA 后 reap1 立即删除 HA（32768/8192 B）即为证据。
- **仍然不能接纳（单独使用）**：紧凑板 `ticket_only` 只 close 活票、不 reap，`charged` 纹丝不动（G12 10496、G16 12544），8 KiB 两次均 **429**。即“消费者已交还票”只解除资格保留，**字节要等成功删除文件后才回账**。
- **关票但读流在途的特殊情形**：本实验 FB 正是此态——close 后用原票新发读立即 `404 ticket_missing`（实测两轮两组均然），但在途流继续交付完整字节（§6 核对），reap 在 `readers>0` 期间持续跳过；必须等 `read_left`。
- **值守动作**：向消费者要的是“关闭票据并确认读完/断开”，而不是只停客户端界面；用 `status.slots[].tickets/readers` 与事件 `read_left` 双重确认。

### 4.3 撤销只写了一部分的草稿（`POST /cw/drafts/{id}/abort`）

机制边界（`cinderwell/store/writers.py:72-74` → `service.detach` → `state.retired`；`names.detach` 只删可见名并置 `state=retired`，`by_id` 保留到 reap）：abort 后该身份再 PUT/seal 返回 `404 draft_missing`（仓库 `abort` 工作流已验证）；**声明的全部长度占额仍在**，直到 reap 删除文件。

- **足以恢复**：abort 后与其他可删件一起被 reap 删除。紧凑板 `abort_reap`（abort D + close H + 一轮 reap，删 N+H+D）G12 T=1.654 ms、G16 T=1.36 ms 均 201。
- **仍然不能**：只 abort 不 reap（`abort` 对照工况实测：abort 后立即以同名开 8192 槽在 8192 限额下仍 429，因为旧草稿占额未还）。
- 注意同名重用：撤名后名字可被新槽占用，撤名/回收必须带 `id` 校验（`retire` 的 `slot_changed` 409 闸），不要按名字误撤新身份。

### 4.4 在原进程暂时借一点上限（`POST /cw/policy` 完整六项 + `expected` 代次）

机制边界（`cinderwell/control/policy.py:17-26`、`generations.py:23-32`）：`limit_bytes` 合法区间 1024–262144 KiB（即 1 KiB–256 MiB）；发布成功返回新代次，后续接纳立即按新值判定，已开始的读流仍用入场代次。用过期 `expected` 发布/恢复收 `409 edition_changed`——这是防止旧值守盖掉新决定的乐观锁。

实测阈值（紧凑板，边界反证）：

| 组 | C0（charged） | 动作 | 新限额 cap | 相对 L | 8 KiB 结果 | T |
|---|---|---|---|---|---|---|
| G12 | 10496 | `borrow_min` | **18688 = C0+8192** | +6400 | **201**（等号满足 `C0+8192 ≤ cap`） | 0.886 ms |
| G12 | 10496 | `borrow_minus1` | 18687 = C0+8192−1 | +6399 | **429 space_limit** | — |
| G12 | 10496 | `borrow_8k` | 20480 = L+8192 | +8192 | 201（本板 C0<L，+8 KiB 足够） | 1.148 ms |
| G16 | 12544 | `borrow_min` | **20736 = C0+8192** | +4352 | **201** | 1.028 ms |
| G16 | 12544 | `borrow_minus1` | 20735 | +4351 | **429** | — |
| G16 | 12544 | `borrow_8k` | 24576 = L+8192 | +8192 | 201 | 1.086 ms |

主看板（C0=82176，含 64 KiB 长旧读槽）上：

- 最小借限 `cap=C0+8192=90368`：A/B 两轮各 3 次全部 201，T 中位 1.1–1.3 ms（最大 3.17 ms）；
- “只借 8 KiB” `cap=L+8192`（G12=20480、G16=24576）：主看板 `borrow_small` 在 A/B 两看板、两个限额组、各 3 次重复共 **12 个试验中全部仍 429**——因为 `C0+8192` 远超该 cap。

**何时借限是对的**：释放路径的关键路径被有保留边界的旧读/外部还票拖住，而本轮作业有 250 ms 级 SLA；借限在**同一进程、同一实例**内完成（无需重启、不丢票据/在途流、PID 不变），实测开销与普通控制请求无异。借额必须取**最小充分值 `charged+8192`**，并视为带回退条件的临时代次。

**何时仍然不能 / 必须停止抬上限：**

1. `cap < charged+8192` 时数学上不可能接纳（minus1 实测）；把 cap 设在 `L+8192` 而账面已远超 L 时同样无效（borrow_small 实测 12/12 拒）。
2. 抬限不触发任何回收：若占用来自释放时间无界的对象（活票 TTL 最长 60 s；大窗口 × 最大 pause 40 ms × 最小 chunk 4096 的理论节拍可达数十秒；对端断连后服务端 socket 超时 4 s 收尾），抬限只是把下一次拒绝的位置右移，**不得用连续抬限代替处置**。
3. 出现以下任一情况立即停止抬限、转故障/升级：抬到临界值后开槽仍非 201；`/cw/reap` 回执 `failed` 非空或事件出现 `disk_error/volume_error`；`/cw/status.active_reads` 在旧读结束预期后仍长期不归零；采样/状态请求本身延迟异常（本批 p95 1.4 ms，若实测 p95 逼近或超过 60 ms 说明实例已承压，应先减负而非加限额）。
4. **回退纪律**：当释放使 `charged ≤ L−8192`（即回限后 8 KiB 仍可接纳），立即 `POST /cw/policy` 把 `limit_bytes` 改回 `L`（提交完整六项、`expected` 取现行代次），或用 `POST /cw/policy/restore` 恢复上一套 values（只需 `expected`）；回退后立刻再试开一个 8 KiB 槽验证。若收到 `409 edition_changed`，先 `GET /cw/policy` 刷新代次再操作——**不要用手里的旧 expected 强行覆盖他人的值守发布**。

---

## 5. 为什么“卷剩余”和“事件最近一页”都给不出值守结论（两轮数据）

### 5.1 卷剩余是整卷口径，与本服务配额无关

`/cw/process.disk_free` 来自 `os.statvfs(root).f_bavail * f_frsize`（`cinderwell/control/proc_sample.py:10-12`），`root` 是该实例专属暂存目录所在卷；它反映**整个文件系统**的可用块，不包含炭槽的 `charged_bytes` 语义。本次实验该卷稳定在 85.51 GiB：

- A/B 两轮决策面 disk_free 差异 ≤ 0.92 MiB（G12：91,814,854,656 vs 91,813,892,096），G16 两轮字节数完全相同；
- 但两轮的可释放结构与到槽时间相差 **6 倍以上**（525 ms vs 89 ms），且初始回执同为 429。

结论：**“卷还很多”与“炭槽拒槽”可以同时为真**——限制接纳的是服务自己的声明保留账（草稿按声明长度全额占额、撤名槽在删除前继续占额、持票/在途引用延后删除），不是介质容量。`disk_free` 只用于判断介质级风险（残留目录、写入失败），不能用于决定这轮动作。

### 5.2 事件最近一页是有限环形审计流，不承载容量状态

`Journal` 只保留最近 256 条（`cinderwell/control/journal.py:9-21`），`since(cursor)` 在游标早于留存最旧序号时显式返回 `gap=true`。本实验后台短读约 40 读/s、每读产生 `read_entered+read_left` 两条，环形窗口约 3 s 就被读事件刷新。实测：

- 会话早期的 A-r1 决策面：页内 seq 1..154（未绕环），页尾 12 条中 10 条是 `read_entered/read_left`；
- 会话后期可比的一对绕环页：**G12 A-release r3** 页 `seq 585..840, gap=true`，页尾全是短读成对事件；**G12 B-release r1** 页 `seq 877..1132, gap=true`，页尾是 `policy_published/read_entered/ticket_closed/policy_published`。两页都满 256 条、都标 gap，页尾都在“正常读流/控制动作”，没有任何 `charged`、`readers`、`tickets` 数值。
- 旗舰两轮动作流的事件**类型顺序完全同形**（§2.2），真正区分轮次的是事件载荷里的 `elapsed_ns`（633.5 ms vs 87.7 ms）、`removed` 的身份与（需对照 status 的）尺寸——只看“最近一页有什么事件”或“最近事件是不是读完成”无法判断该等还是该借。
- 若值守用旧游标拉页，`gap=true` 表示中间有序号已被淘汰，**不能把缺口解释成“没有拒绝/没有离场”**；正确用法是持续带游标消费、用 sweep 回执与 status 快照对账。

### 5.3 唯一可靠的值守观察组合

| 问题 | 公开端点 | 本次实测用法 |
|---|---|---|
| 现在占了多少、限额多少、哪个槽挡住 | `GET /cw/status`、`GET /cw/policy` | `charged_bytes` + 每槽 `state/size/written/tickets/readers` + `retired_count/active_reads` + 现行 edition/values |
| 卷与进程背景（同 PID 增量） | `GET /cw/process` | PID 恒定；`disk_free` 仅背景；`proc.io.rchar` 用前后差核对读负荷（覆盖缓存命中）；采样延迟自监控 p95 |
| 动作的真实顺序与删除回执 | `POST /cw/reap` 响应、`GET /cw/events?after=<cursor>` | 每步 `removed/failed/remaining/charged_bytes`；事件 seq/gap/`read_left.elapsed_ns/result` |
| 保留边界是否被破坏 | `GET /cw/read/{ticket}?start=&end=` + `X-Cinder-*` 头 | 旧票精确窗口逐字节 + SHA-256/摘要头核对；关票后新读 404；在途流完整 |

---

## 6. 旧读保留边界核对（决定“等不等得起”的硬证据）

每轮旗舰试验都做了三类核对，全部通过：

1. **撤名 + 活票：旧身份字节与边界精确。** Round A 的 HA（8192 B）在撤名后用原票读 `?start=0&end=64`（回 `X-Cinder-Window: 0:64`，64 B）与 `?start=8160&end=8192`（尾 32 B，窗口 `8160:8192`），与合成载荷对应切片逐字节相等，`X-Cinder-Digest` 等于封存 SHA-256；Round B 的 HA（32768 B）尾窗 `32736:32768` 同样一致。响应头 `X-Cinder-Edition` 为该读入场代次（决策收紧后的新代次 10/76），证明边界按槽身份而非当前名字寻址。
2. **关票不杀在途流。** FB 票在流启动后关闭（`closed:true`），决策面 `tickets=0` 但 `readers=1`；在途流分别完整交付 65536 B（客户端 SHA-256 = 封存摘要，耗时 634.4 ms；服务端 `read_left` 633.5 ms `result=complete`）与 12288 B（88.1 ms / 87.7 ms）。期间宿主暂存目录中四个身份文件均存在（FS 实测 `True`），reap 第一轮明确跳过 FB（`remaining=1`）。
3. **收尾后边界才释放、旧票失效。** `read_left` 后 `active_reads→0`，第二轮 reap 删除 FB：响应 `removed` 含其 id、`charged` 回到 256；宿主文件消失（FS `False`）、`/cw/status` 不再含该 id；用两张旧票再发新读均为 `404 ticket_missing`。半开窗坐标遵循零起点、右端不含且 `start<end≤size`，越界返回 416（仓库 `window` 工作流两工况已验证）。

这给出值守中“拿旧读核对保留边界”的标准动作：**对每个被撤名但仍持票/在读的槽，用显式 `start/end` 拉头/尾短窗并核对摘要；在途大流以完整长度+SHA-256 或客户端收齐字节为准；只有看到 `read_left`/`active_reads=0` 且 reap 回执 removed 含该 id，才认定边界释放完成。** 绝不能因为票已关闭或名字已撤就认为字节可以立即回收——服务的保留边界是“槽身份 + 有效票持有 + 在途引用”三者都消失。

---

## 7. 可直接照做的值守 Runbook

```text
[每轮 8KiB 需求到达]
1. GET /cw/process            记录 pid（与上轮一致；跨实例票据/内容无效）、disk_free（仅背景）
2. GET /cw/policy             记录 edition E 与 values.limit_bytes = L
3. GET /cw/status             记录 C=charged_bytes、active_reads、retired_count；
                              逐槽登记 (name,id,state,size,written,tickets,readers)
4. G = C + 8192 - L
   G <= 0                     -> 直接 POST /cw/slots {name,size:8192}，成功则结束
   G > 0                      -> 继续
5. GET /cw/events?after=<上次游标>  核对 seq/gap 与最近 sweep/read_left（不要只看尾页）
6. 分类并准备释放池：
   - draft 且未封存/未撤销     -> POST /cw/drafts/{id}/abort
   - retired 且 tickets>0      -> 通知消费者 POST /cw/read/{ticket}/close（或确认 TTL）
   - retired 且 readers>0      -> 标记 F 类，按 §8 估算剩余 W
7. POST /cw/reap（必要时按 reap_items 连跑）
   对账：removed 的尺寸合计 R1；GET /cw/status 得 C'
   若 C' + 8192 <= L          -> POST /cw/slots 开 8KiB，记录 T_admit，结束（预期 <250ms 情形）
   否则进入 8
8. 仍缺的边际若全部是 F 类在途旧读：
   - W 估算 <= ~200ms 且业务可等 -> 轮询 status.active_reads==0 / 事件 read_left，
     再 POST /cw/reap，然后开槽（B 类实测 79–90ms）
   - W > ~250ms（A 类实测 ~520–634ms）：
       方案甲（不抬限）：把本轮作业排到 W+reap 之后，向需求方给出明确等待点；
       方案乙（保 250ms SLA，需值班授权）：
         POST /cw/policy {expected:E, values: 当前六项但 limit_bytes = C + 8192}
         立即开 8KiB（实测 1–3ms）；登记“临时代次 + 回退条件”
9. 回收完成且 C <= L-8192 后：
   POST /cw/policy 改回 L（或 /cw/policy/restore {expected:现行E}）
   再试开 8KiB 验证原限额下恢复接纳；遇 409 edition_changed 先刷新代次
10. 停止/升级条件（任一满足）：
    - 需要第二次抬限，或 cap=C+8192 后仍 429
    - reap.failed 非空 / 事件 disk_error / HTTP 503 volume_error
    - active_reads 超过旧读预期 + 4s 仍不归零
    - 采样请求 p95 实测逼近 60ms 或持续错误
    - 实例异常退出：确认进程结束后，由运维清理暂存根下残留 cw-* 目录
```

每轮值守记录建议字段：时间、pid、E、L、C、G、disk_free、阻断分类（R/F）、动作序列与各步毫秒、`sweep.removed` 及尺寸、`T_admit`、旧读边界核对结果、是否借用及临时代次/回退代次。

---

## 8. 250 ms 预算的事前估算式

对入场代次为 `(chunk_bytes=c, pause_ms=p)`、窗口字节数为 N 的在途读，服务端发送节拍名义时长：

```
W_nom ≈ (ceil(N / c) - 1) * p + 传输/调度开销
```

本实验标定：`c=4096, p=40` 时，N=65536 → W_nom=600 ms，服务端实测 `read_left.elapsed`=627.0–633.5 ms；N=12288 → W_nom=80 ms，实测 82.4–87.7 ms（开销约 3–34 ms，含调度与并发采样负载）。

完整释放到开槽的预测：

```
T_release ≈ 控制面调用（实测每步 0.2–2 ms，合计约 2–5 ms）
          + 首轮 reap（约 0.4–1.7 ms）
          + W_marginal（仅当边际字节依赖尚未收尾的 F 类槽）
          + 末轮 reap（约 0.2–1 ms）+ 开槽（约 0.7–1.7 ms）
```

- `W_marginal` 小（如 80 ms 级）→ 预测 T ≈ 80–100 ms，与 B 轮实测 79–90 ms 一致，**250 ms 内可接纳**；
- `W_marginal` 大（如 600 ms 级）→ T ≈ 520–545 ms（对齐时刻不同），**必须推迟或借限**。
- 若多个在途读并发，关键路径取最大 W；`max_reads` 达上限时新读会收到 `429 read_limit`（与空间拒绝是不同码，处置是等读名额释放或调大 `max_reads`，不要与空间账混为一谈）。

---

## 9. 复现方式与产物

```sh
cd /workspace/r010-duty
python3 lab.py            # 全量：两个限额组 × A/B 两轮 × 4 策略 × 3 重复 + 紧凑板，约 20–40 s
python3 lab.py --quick    # 冒烟：每格 1 次
python3 analyze.py       # 由落盘记录重新生成 out/DATA_APPENDIX.md 与计时表
```

- `lab.py` 只依赖 Python 标准库；自启服务用 `sys.executable -m cinderwell`（cwd `/workspace`），端口 0 由系统分配并从启动 JSON 行读取；每组使用 `/tmp/r010-duty-<时间戳>/g{12,16}` 独立暂存根，结束时 SIGTERM 正常关闭并清理 `cw-*` 临时目录。
- 产物：
  - `out/trials-full.json` / `out/trials.jsonl`：60 个试验的完整记录（决策面、步骤时刻、sweep 回执、事件切片、旧读核对、文件存在性、飞行流校验）；
  - `out/results.json`：组级观察统计与计时汇总；
  - `out/sampler-g12.jsonl`、`out/sampler-g16.jsonl`：每条 `/cw/process` 采样延迟与 `disk_free/pid/rchar`；
  - `out/traffic-g12.json`、`out/traffic-g16.json`：短读核验统计；
  - `out/DATA_APPENDIX.md`：自动生成的全部对照表；
  - `out/server-g12.log`、`out/server-g16.log`：服务进程日志（请求日志按设计静默，运行迹以事件 Journal 为准）。
- 服务源码关键不变量索引：`cinderwell/store/credits.py:11`（接纳判据）、`cinderwell/store/writers.py:14-19,72-74`（全额预留/abort 入队）、`cinderwell/store/reaper.py:35-48`（跳过持票在读、删除后才释放）、`cinderwell/store/tickets.py:45-65`（关票/持有计数）、`cinderwell/store/readers.py:23-38` 与 `cinderwell/transport/streams.py:20-35`（入场代次、在途收尾）、`cinderwell/control/policy.py:17-26`（策略边界）、`cinderwell/control/journal.py:9-21`（256 条窗口与 gap）。

## 10. 一句话值守结论

**这轮 8 KiB 被拒与 85.51 GiB 卷余量无关；先查 `/cw/status` 的占额构成：能删的无票/已撤稿部分先 abort+close+reap（B 类工况 79–90 ms 内开槽，紧凑板亚毫秒级）；若边际字节被“关票但在途”的旧读锁住且估算等待超过约 200 ms（A 类实测 522–545 ms），就把作业推迟到旧读 `read_left` 后的下一轮回收，或在授权下把同进程限额最小抬到 `charged+8192`（实测 1–3 ms）并在回账后立即恢复 12/16 KiB；只看卷剩余或事件尾页、或只做一次 reap/只还票/只小幅抬限，都不足以支撑这轮决策。**
