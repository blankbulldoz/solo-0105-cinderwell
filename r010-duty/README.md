# r010-duty · 炭槽 8 KiB 接纳轮次实测与值守决策包

主交付物：**[`DECISION_BRIEF.md`](./DECISION_BRIEF.md)**（可直接值守的决策说明，含判定卡、动作条件、250 ms 工况、停止抬限红线、旧读边界核对与 Runbook）。

## 复现

```sh
cd /workspace/r010-duty
python3 lab.py            # 全量矩阵：12 KiB / 16 KiB 两组限额 × A/B 两轮 × 多动作 × 3 重复（60 试验）
python3 lab.py --quick    # 冒烟（每格 1 次）
python3 analyze.py        # 由 out/ 落盘记录重新生成 out/DATA_APPENDIX.md
python3 duty_check.py --port 8769   # 对任意运行中的实例做只读缺口/阻挡分类
```

仅依赖 Python 3.11 标准库与仓库内 `cinderwell` 包（`lab.py` 以 `cwd=/workspace` 自启服务子进程，端口 0）。

## 文件

| 文件 | 内容 |
|---|---|
| `lab.py` | 实测台：自启两组限额实例、持续进程采样/短读/事件轮询、构造四类占额与关票在途、计时与边界核对、落盘 |
| `analyze.py` | 汇总 `trials-full.json` / `results.json` / 采样 jsonl，生成 `out/DATA_APPENDIX.md` |
| `duty_check.py` | 值守只读判定器：计算 `G=charged+8192-limit`，分类 R0/R1/R2/F 释放池并给出动作建议 |
| `DECISION_BRIEF.md` | 决策说明正文（结论、数据、动作条件、Runbook、复现索引） |
| `out/DATA_APPENDIX.md` | 自动生成的数据附录：表面对照、逐步骤时间线、计时汇总、阈值反证、事件页证据 |
| `out/trials-full.json` / `trials.jsonl` | 60 个试验的完整机器可读记录 |
| `out/results.json` | 组级观察统计与计时汇总 |
| `out/sampler-g12.jsonl` / `sampler-g16.jsonl` | 每条 `/cw/process` 采样延迟、disk_free、pid、rchar |
| `out/traffic-g12.json` / `traffic-g16.json` | 持续短读逐字节核验统计 |
| `out/server-g12.log` / `server-g16.log` | 两个服务实例日志 |

## 本次结论速览（RUN_ID 20261211-042215）

- 两组限额下 A/B 两轮决策面均为 `charged=82176 B`、`disk_free≈85.51 GiB`、回执同为 `429 space_limit`，但释放序不同：
  - B 轮（可放大头 + 80 ms 级短在途）完整释放到开槽中位 **89.4 ms（12 KiB）/ 82.3 ms（16 KiB）**，3/3 < 250 ms；
  - A 轮（64 KiB 长在途旧读 627–634 ms 挡边际）中位 **525.2 / 536.8 ms**，3/3 > 250 ms，须推迟或最小借限；
  - 最小抬限 `limit=charged+8192` 开槽中位 1.1–1.3 ms；`charged+8192-1` 与只抬到 `L+8192` 均实测仍拒。
- 进程采样 p95：**1.424 ms（458 样本）/ 1.348 ms（462 样本）**，远低于 60 ms；短读 381/382、382/382 全部逐字节通过；两个实例 PID 全程不变。
- 仓库 16 条公开工作流在默认/对照两种工况下全部复演通过（未改服务源码）。
