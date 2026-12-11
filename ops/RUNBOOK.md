# 炭槽快读策略切换 · 值守变更与复验手册

本手册面向下一班值守，说明如何在**不重启已运行 Linux 实例、同一服务进程内**把一个
257024 字节的慢流从「4 KiB 分块 + 8 ms 等待」切到快读策略，并完成名额挤占恢复、
代次冲突处置的自动验收。所有操作只依赖 Python 3.11 标准库，无第三方依赖。

## 1. 机制依据（与本仓库实现对应）

- **读流固定入场策略**：`cinderwell/store/readers.py` 在 `Readers.start` 捕获入场时的
  `Edition`，`cinderwell/transport/streams.py` 全程使用该代次的 `chunk_bytes/pause_ms`。
  因此发布新策略不影响已经在收字节的旧流，旧流持原代次完整接收。
- **代次前置（乐观并发）**：`cinderwell/control/generations.py` 的 `Editions.update` 校验
  `expected == 当前代次`，不符返回 `409 edition_changed`，回执携带 `current_edition`、
  `current_values`、过期的 `expected`、`requested_action` 与 `next_action`。
- **读流名额**：`cinderwell/store/credits.py` 的 `enter_read` 在 `active_reads >= max_reads`
  时返回 `429 read_limit`，回执携带 `current_edition`、`active_reads`、`max_reads`、
  `process_state=same_process` 与同进程重试指引。已接纳的读流继续运行，收紧上限只作用于后续决策。
- **同进程调节**：发布/恢复只改进程内状态，不换进程。`GET /cw/process` 的 `pid`
  在整个窗口保持不变，可作为「同进程」的客观证据。

## 2. 变更前确认

```sh
# 实例可达，记下 pid 与当前代次
curl -s http://127.0.0.1:8769/cw/process
curl -s http://127.0.0.1:8769/cw/policy
curl -s http://127.0.0.1:8769/cw/status
```

策略六项必须整体提交：`limit_bytes, max_reads, chunk_bytes, pause_ms, reap_every_ms, reap_items`。
取值边界见 `cinderwell/control/policy.py`（分块 4096–262144，等待 0–40 ms，名额 1–48）。

## 3. 标准变更步骤（可手工执行，验收器已自动串起）

1. 开槽、追加、封存 257024 字节，取得读票（封存返回 SHA-256）。
2. 发布慢速策略（`chunk_bytes=4096, pause_ms=8`），用返回的新代次作为后续前置。
3. 用读票打开整窗读流——该流固定慢速代次，即使随后发布新策略也不变。
4. 在慢流仍在接收时发布快读策略（如 `chunk_bytes=262144, pause_ms=0`，并收紧 `max_reads`）。
   发布必须携带步骤 2 返回的代次作为 `expected`。
5. 慢流收齐后核对字节数与 SHA-256；另开一个新读，确认响应头 `X-Cinder-Edition` 已是新代次，
   且读到的字节与封存摘要一致。
6. 名额挤占恢复：用候选对照读流占满 `max_reads`，新短读先收 `429 read_limit`；
   放走一个候选流后，在**同一进程**用原读票重试，直到 200。
7. 代次冲突：若另一操作者已抢先发布，持过期代次的 `restore` 收 `409 edition_changed`，
   按回执的 `current_edition` 调 `GET /cw/policy` 刷新，再用当前代次完成恢复。

> 说明：快读是相对慢流（8 ms 等待）而言。为了让「候选对照」能在回环上真实反压、稳定占住
> 读流名额，验收器在阶段 B 临时发布一套 `4 KiB / 40 ms / 名额 2` 的对照策略（40 ms 是策略
> 允许的等待上限），恢复演练结束后立即发布回快读策略。这是测试夹具，不是生产策略建议。

## 4. 自动验收（推荐，一条命令完成并留痕）

```sh
# 方式一：附加到已运行实例（值班场景，结束后自动把策略还原到窗口前的值）
python3 -I ops/acceptance.py --base-url http://127.0.0.1:8769

# 方式二：自建临时实例跑全流程，结束自动关闭（用于 CI/本机自检）
python3 -I ops/acceptance.py

# 指定产物目录
python3 -I ops/acceptance.py --base-url http://127.0.0.1:8769 --out /var/tmp/cw-accept
```

退出码 0 表示全部核验通过；非 0 时控制台与报告中会标出 FAIL 项。

### 内置判定阈值

| 指标 | 阈值 | 实测（见最新报告） |
|---|---|---|
| 首次观察到新读拒绝 → 重新允许一次短读 | ≤ 250 ms | 约 150–160 ms |
| 进程采样请求 p95（`GET /cw/process`） | ≤ 60 ms | 约 1.0–1.2 ms（n≈120） |
| 慢流完整性 | 257024 字节、SHA-256 与封存一致 | 逐字节一致 |
| 进程身份 | 窗口内 PID 不变 | 同一 PID |
| 探活 | 发布前到恢复后全部成功 | 100% 成功 |

## 5. 验收产物（留给下一班的时序与字节核验记录）

每次运行写入 `ops/acceptance-runs/`（或 `--out`），以 `run_id` 命名一套四件：

- `trace-<run_id>.jsonl`：**每条关联请求一行**，含纳秒时间戳、阶段、方法、路径、HTTP 状态、
  耗时、代次/摘要/窗口响应头、内容长度，以及 429/409 的完整处置字段；另有后台探活记录。
- `summary-<run_id>.json`：PID、代次链、慢流最终摘要、恢复耗时、探活窗口、p95、全部核验清单。
- `receipts-<run_id>.json`：发布前新读、发布后新读、429 拒绝、恢复后短读、409 冲突、
  刷新后恢复这六类关键回执与字节核验结果。
- `report-<run_id>.md`：人读版报告，含回执表格与勾选清单。

复用上一班记录时，先看 `report` 的勾选清单与 `summary` 的 `all_passed`，再按 `trace` 里的
`ts_ns` 重建时序，按 `X-Cinder-Digest`/字节长度复核字节。

## 6. 冲突与异常处置

- **409 edition_changed（有人抢先发布）**：不要盲目重试。读取回执 `current_edition` 与
  `current_values`，先 `GET /cw/policy` 对账，再决定是接受对方策略，还是以当前代次重新
  发布/恢复。验收器阶段 C 完整演练了「过期恢复 → 409 → 刷新 → 当前代次恢复成功」。
- **429 read_limit（名额满）**：读票仍然有效，无需重新开槽。观察 `GET /cw/status` 的
  `active_reads` 下降后用原票重试；验收器证明在同进程内可在 250 ms 内恢复。
- **探活失败或 PID 变化**：说明已不是同进程调节（票据与暂存内容随实例失效），
  本手册的同进程恢复前提不再成立，需按实例重启流程重新开槽取票。
- **回滚**：策略可通过 `POST /cw/policy/restore` 回到上一套（同样需要当前代次前置）；
  附着模式验收器在结束时会自动把策略值还原到窗口前。

## 7. 与基线复演的关系

`examples/walkthrough.py` 的 16 个场景（含 `publish`/`restore` 的对照工况）仍全部通过，
本次服务端改动只是在 429/409 回执上**追加**客观状态字段，未改变既有错误码与断言。
改动后请先跑一遍：

```sh
python3 -m compileall -q cinderwell examples ops
for s in reserve append seal ticket window close retire reap publish restore \
         abort status process events receipts reconnect; do
  python3 examples/walkthrough.py "$s" && python3 examples/walkthrough.py "$s" --contrast
done
```
