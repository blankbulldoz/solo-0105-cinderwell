# r010 实测数据附录（由 analyze.py 从落盘记录生成）

- RUN_ID: `20261211-042215`
- 目标槽: 8192 B（8 KiB）
- 试验记录数: 60

## 1. 持续观察：进程采样请求延迟与短读

| 限额组 | 服务 PID | 墙钟(s) | 采样数 | 覆盖跨度(s) | p50 ms | **p95 ms** | p99 ms | max ms | 采样错误 | PID 变化 |
|---|---|---|---|---|---|---|---|---|---|---|
| 12288 B | 9799 | 10.7 | 458 | 10.47 | 0.737 | **1.424** | 1.94 | 2.068 | 0 | False |
| 16384 B | 14290 | 10.72 | 462 | 10.48 | 0.741 | **1.348** | 2.251 | 2.586 | 0 | False |

短读流量（每 25 ms 一次 32 B 半开窗，逐字节比对）：

| 组 | 短读数 | 逐字节核验通过 | 失败 | 短读 p95 ms | 最大 ms |
|---|---|---|---|---|---|
| 12288 B | 381 | 381 | 0 | 1.097 | 3.05 |
| 16384 B | 382 | 382 | 0 | 1.25 | 2.102 |

## 2. 两轮表面相近、释放序不同的对照（每组取 release 第 1 次重复的决策面）

### 限额组 12 KiB（policy.limit_bytes=12288）

| 表面量 | Round A（长在途挡道） | Round B（队列/草稿先放） |
|---|---|---|
| charged_bytes（服务全部未解除声明） | 82176 | 82176 |
| retired_count（撤名待回收） | 3 | 3 |
| status 槽位条目数（含草稿/撤名） | 5 | 5 |
| active_reads（入场读流） | 1 | 1 |
| disk_free（整个暂存卷 statvfs） | 91814854656 B（≈85.51 GiB） | 91813892096 B（≈85.51 GiB） |
| 8KiB 开槽回执 | 429 space_limit（0.362 ms） | 429 space_limit（0.487 ms） |
| 决策代次 | 10 | 76 |
| 事件页 latest/first/gap/count | 154/1/False/154 | 1132/877/True/256 |

看板构成（surface.slots，大小单位 B；tickets=未过期有效票持有数，readers=在途读引用）：

| 轮 | 槽名角色 | state | size | written | tickets | readers |
|---|---|---|---|---|---|---|
| A | traffic-probe `traffic-probe` | sealed | 256 | 256 | 1 | 0 |
| A | 有票撤名槽(活票) `ha-A-b1236966` | retired | 8192 | 8192 | 1 | 0 |
| A | 票已关+读流在途 `fb-A-b1236966` | retired | 65536 | 65536 | 0 | 1 |
| A | 没票待回收槽 `n-A-b1236966` | retired | 4096 | 4096 | 0 | 0 |
| A | 部分写草稿 `d-A-b1236966` | draft | 4096 | 1024 | 0 | 0 |
| B | traffic-probe `traffic-probe` | sealed | 256 | 256 | 1 | 0 |
| B | 有票撤名槽(活票) `ha-B-99e301b6` | retired | 32768 | 32768 | 1 | 0 |
| B | 票已关+读流在途 `fb-B-99e301b6` | retired | 12288 | 12288 | 0 | 1 |
| B | 没票待回收槽 `n-B-99e301b6` | retired | 20480 | 20480 | 0 | 0 |
| B | 部分写草稿 `d-B-99e301b6` | draft | 16384 | 4096 | 0 | 0 |

#### Round A 处置时间线（t=0 为第一个处置请求发出；T 为收到 201 开槽回执）

| 步骤 | 相对时刻 ms | 结果 |
|---|---|---|
| abort_draft | 0.477 | {"id": "55eb38712a654e59bddf838da3b1cbfc", "name": "d-A-b1236966", "size": 4096, "written": 1024, "state": "retired", "sha256": null, "busy": false, "readers":  |
| close_ha_ticket | 0.835 | {"closed": true} |
| reap1 | 1.242 | removed=['dc0d5935:8192B', '4dda378f:4096B', '55eb3871:4096B'] remaining=1 charged=65792 |
| wait_flight | 526.541 | flight_done=True active_zero=True |
| reap2 | 527.14 | removed=['707f27cb:65536B'] remaining=0 charged=256 |
| **真正开槽** | **527.598** | status=201 id=`3ab32212` |

- 在途旧读核对：65536 B，SHA-256 一致=True，客户端耗时 634.398 ms，响应代次 9，摘要头匹配=True
- 服务端 read_left（该在途槽）：seq=202 result=complete accepted=65536 sent=65536 elapsed=633.5 ms，固定入场代次 9
- 动作窗口服务端 sweep 事件顺序：[(164, ['dc0d5935', '4dda378f', '55eb3871']), (204, ['707f27cb'])]
- 开槽成功事件 draft_opened seq=[206]（与客户端 201 回执对应）
- 旧活票窗口边界：{"head64": {"status": 200, "ok": true, "bytes": 64, "edition": "10", "digest_match": true, "window": "0:64", "ms": 0.35}, "tail32": {"status": 200, "ok": true, "bytes": 32, "edition": "10", "digest_match": true, "window": "8160:8192", "ms": 0.351}}
- 回收后旧票新读：{"fb_closed_ticket": {"status": 404, "error": "ticket_missing"}, "ha_ticket": {"status": 404, "error": "ticket_missing"}}
- 身份文件存在性：决策面 {'dc0d5935f5b1490b95495504d2444e59': True, '4dda378f1a57434299831e9f6d8ffac5': True, '707f27cb90f843bdbc9fdcf42fc27cd7': True, '55eb38712a654e59bddf838da3b1cbfc': True}；动作后 {'dc0d5935f5b1490b95495504d2444e59': False, '4dda378f1a57434299831e9f6d8ffac5': False, '707f27cb90f843bdbc9fdcf42fc27cd7': False, '55eb38712a654e59bddf838da3b1cbfc': False}

#### Round B 处置时间线（t=0 为第一个处置请求发出；T 为收到 201 开槽回执）

| 步骤 | 相对时刻 ms | 结果 |
|---|---|---|
| abort_draft | 0.24 | {"id": "a2579b562c9e4255b0720cff19823862", "name": "d-B-99e301b6", "size": 16384, "written": 4096, "state": "retired", "sha256": null, "busy": false, "readers": |
| close_ha_ticket | 0.489 | {"closed": true} |
| reap1 | 0.859 | removed=['de6218db:32768B', 'bda1e1bf:20480B', 'a2579b56:16384B'] remaining=1 charged=12544 |
| wait_flight | 88.306 | flight_done=True active_zero=True |
| reap2 | 88.904 | removed=['fef6111c:12288B'] remaining=0 charged=256 |
| **真正开槽** | **89.398** | status=201 id=`1a9b2160` |

- 在途旧读核对：12288 B，SHA-256 一致=True，客户端耗时 88.136 ms，响应代次 75，摘要头匹配=True
- 服务端 read_left（该在途槽）：seq=1148 result=complete accepted=12288 sent=12288 elapsed=87.7 ms，固定入场代次 75
- 动作窗口服务端 sweep 事件顺序：[(1140, ['de6218db', 'bda1e1bf', 'a2579b56']), (1149, ['fef6111c'])]
- 开槽成功事件 draft_opened seq=[1150]（与客户端 201 回执对应）
- 旧活票窗口边界：{"head64": {"status": 200, "ok": true, "bytes": 64, "edition": "76", "digest_match": true, "window": "0:64", "ms": 0.299}, "tail32": {"status": 200, "ok": true, "bytes": 32, "edition": "76", "digest_match": true, "window": "32736:32768", "ms": 0.234}}
- 回收后旧票新读：{"fb_closed_ticket": {"status": 404, "error": "ticket_missing"}, "ha_ticket": {"status": 404, "error": "ticket_missing"}}
- 身份文件存在性：决策面 {'a2579b562c9e4255b0720cff19823862': True, 'fef6111cfb434f81b70954c56f184a5b': True, 'bda1e1bf449145a3bea63378b9aa0add': True, 'de6218db48074998aa95eafe2778f783': True}；动作后 {'a2579b562c9e4255b0720cff19823862': False, 'fef6111cfb434f81b70954c56f184a5b': False, 'bda1e1bf449145a3bea63378b9aa0add': False, 'de6218db48074998aa95eafe2778f783': False}

### 限额组 16 KiB（policy.limit_bytes=16384）

| 表面量 | Round A（长在途挡道） | Round B（队列/草稿先放） |
|---|---|---|
| charged_bytes（服务全部未解除声明） | 82176 | 82176 |
| retired_count（撤名待回收） | 3 | 3 |
| status 槽位条目数（含草稿/撤名） | 5 | 5 |
| active_reads（入场读流） | 1 | 1 |
| disk_free（整个暂存卷 statvfs） | 91813892096 B（≈85.51 GiB） | 91813892096 B（≈85.51 GiB） |
| 8KiB 开槽回执 | 429 space_limit（0.469 ms） | 429 space_limit（0.555 ms） |
| 决策代次 | 10 | 76 |
| 事件页 latest/first/gap/count | 156/1/False/156 | 1134/879/True/256 |

看板构成（surface.slots，大小单位 B；tickets=未过期有效票持有数，readers=在途读引用）：

| 轮 | 槽名角色 | state | size | written | tickets | readers |
|---|---|---|---|---|---|---|
| A | traffic-probe `traffic-probe` | sealed | 256 | 256 | 1 | 0 |
| A | 有票撤名槽(活票) `ha-A-35e31fcb` | retired | 8192 | 8192 | 1 | 0 |
| A | 票已关+读流在途 `fb-A-35e31fcb` | retired | 65536 | 65536 | 0 | 1 |
| A | 没票待回收槽 `n-A-35e31fcb` | retired | 4096 | 4096 | 0 | 0 |
| A | 部分写草稿 `d-A-35e31fcb` | draft | 4096 | 1024 | 0 | 0 |
| B | traffic-probe `traffic-probe` | sealed | 256 | 256 | 1 | 0 |
| B | 有票撤名槽(活票) `ha-B-9df468bd` | retired | 32768 | 32768 | 1 | 0 |
| B | 票已关+读流在途 `fb-B-9df468bd` | retired | 12288 | 12288 | 0 | 1 |
| B | 没票待回收槽 `n-B-9df468bd` | retired | 20480 | 20480 | 0 | 0 |
| B | 部分写草稿 `d-B-9df468bd` | draft | 16384 | 4096 | 0 | 0 |

#### Round A 处置时间线（t=0 为第一个处置请求发出；T 为收到 201 开槽回执）

| 步骤 | 相对时刻 ms | 结果 |
|---|---|---|
| abort_draft | 0.526 | {"id": "1d84d8db4c82412e8b4868a7c5ef642a", "name": "d-A-35e31fcb", "size": 4096, "written": 1024, "state": "retired", "sha256": null, "busy": false, "readers":  |
| close_ha_ticket | 0.948 | {"closed": true} |
| reap1 | 1.743 | removed=['9b1aee83:8192B', '412309ec:4096B', '1d84d8db:4096B'] remaining=1 charged=65792 |
| wait_flight | 521.064 | flight_done=True active_zero=True |
| reap2 | 521.673 | removed=['0ee31a1f:65536B'] remaining=0 charged=256 |
| **真正开槽** | **522.208** | status=201 id=`3167da76` |

- 在途旧读核对：65536 B，SHA-256 一致=True，客户端耗时 627.581 ms，响应代次 9，摘要头匹配=True
- 服务端 read_left（该在途槽）：seq=204 result=complete accepted=65536 sent=65536 elapsed=627.0 ms，固定入场代次 9
- 动作窗口服务端 sweep 事件顺序：[(164, ['9b1aee83', '412309ec', '1d84d8db']), (205, ['0ee31a1f'])]
- 开槽成功事件 draft_opened seq=[206]（与客户端 201 回执对应）
- 旧活票窗口边界：{"head64": {"status": 200, "ok": true, "bytes": 64, "edition": "10", "digest_match": true, "window": "0:64", "ms": 0.485}, "tail32": {"status": 200, "ok": true, "bytes": 32, "edition": "10", "digest_match": true, "window": "8160:8192", "ms": 0.407}}
- 回收后旧票新读：{"fb_closed_ticket": {"status": 404, "error": "ticket_missing"}, "ha_ticket": {"status": 404, "error": "ticket_missing"}}
- 身份文件存在性：决策面 {'0ee31a1f3f1a4e63a034d9e555ef6b54': True, '1d84d8db4c82412e8b4868a7c5ef642a': True, '9b1aee83e80c4f18abb42b7d6b97aef7': True, '412309ec46964b42a953dd021a8b8f35': True}；动作后 {'0ee31a1f3f1a4e63a034d9e555ef6b54': False, '1d84d8db4c82412e8b4868a7c5ef642a': False, '9b1aee83e80c4f18abb42b7d6b97aef7': False, '412309ec46964b42a953dd021a8b8f35': False}

#### Round B 处置时间线（t=0 为第一个处置请求发出；T 为收到 201 开槽回执）

| 步骤 | 相对时刻 ms | 结果 |
|---|---|---|
| abort_draft | 0.302 | {"id": "d95626dcf91f4543a5ede41ea808c54d", "name": "d-B-9df468bd", "size": 16384, "written": 4096, "state": "retired", "sha256": null, "busy": false, "readers": |
| close_ha_ticket | 0.588 | {"closed": true} |
| reap1 | 1.238 | removed=['44ea1d2e:32768B', 'fddd1767:20480B', 'd95626dc:16384B'] remaining=1 charged=12544 |
| wait_flight | 81.093 | flight_done=True active_zero=True |
| reap2 | 81.772 | removed=['abada1c7:12288B'] remaining=0 charged=256 |
| **真正开槽** | **82.318** | status=201 id=`c71cf980` |

- 在途旧读核对：12288 B，SHA-256 一致=True，客户端耗时 82.923 ms，响应代次 75，摘要头匹配=True
- 服务端 read_left（该在途槽）：seq=1150 result=complete accepted=12288 sent=12288 elapsed=82.4 ms，固定入场代次 75
- 动作窗口服务端 sweep 事件顺序：[(1142, ['44ea1d2e', 'fddd1767', 'd95626dc']), (1151, ['abada1c7'])]
- 开槽成功事件 draft_opened seq=[1152]（与客户端 201 回执对应）
- 旧活票窗口边界：{"head64": {"status": 200, "ok": true, "bytes": 64, "edition": "76", "digest_match": true, "window": "0:64", "ms": 0.434}, "tail32": {"status": 200, "ok": true, "bytes": 32, "edition": "76", "digest_match": true, "window": "32736:32768", "ms": 0.684}}
- 回收后旧票新读：{"fb_closed_ticket": {"status": 404, "error": "ticket_missing"}, "ha_ticket": {"status": 404, "error": "ticket_missing"}}
- 身份文件存在性：决策面 {'fddd1767c2414e8ab82fdcea22c5569a': True, 'd95626dcf91f4543a5ede41ea808c54d': True, 'abada1c7414841bcb5285fda4cd54021': True, '44ea1d2eee1446f7b323a24ac1777a31': True}；动作后 {'fddd1767c2414e8ab82fdcea22c5569a': False, 'd95626dcf91f4543a5ede41ea808c54d': False, 'abada1c7414841bcb5285fda4cd54021': False, '44ea1d2eee1446f7b323a24ac1777a31': False}

## 3. 在线动作计时汇总（从开始处置到真正开槽；同一实例、观察线程全程持续）

| 组 | 轮 | 动作 | 重复 | 成功接纳次数 | 各次 T ms | 中位 ms | 最小 ms | 最大 ms | ≤250ms |
|---|---|---|---|---|---|---|---|---|---|
| g12KiB | A | 原进程抬限到 charged+8192 | 3 | 3 | [3.171, 1.311, 1.07] | 1.311 | 1.07 | 3.171 | 是 |
| g12KiB | A | 只抬到 L+8192（反证） | 3 | 0 | — | None | None | None | 否/未接纳 |
| g12KiB | A | 只跑一轮回收 | 3 | 0 | — | None | None | None | 否/未接纳 |
| g12KiB | A | 还票+撤稿+回收(含等旧读) | 3 | 3 | [527.598, 522.735, 525.156] | 525.156 | 522.735 | 527.598 | 否/未接纳 |
| g12KiB | B | 原进程抬限到 charged+8192 | 3 | 3 | [1.405, 1.108, 1.075] | 1.108 | 1.075 | 1.405 | 是 |
| g12KiB | B | 只抬到 L+8192（反证） | 3 | 0 | — | None | None | None | 否/未接纳 |
| g12KiB | B | 只跑一轮回收 | 3 | 0 | — | None | None | None | 否/未接纳 |
| g12KiB | B | 还票+撤稿+回收(含等旧读) | 3 | 3 | [89.398, 89.743, 86.061] | 89.398 | 86.061 | 89.743 | 是 |
| g16KiB | A | 原进程抬限到 charged+8192 | 3 | 3 | [1.554, 1.106, 1.128] | 1.128 | 1.106 | 1.554 | 是 |
| g16KiB | A | 只抬到 L+8192（反证） | 3 | 0 | — | None | None | None | 否/未接纳 |
| g16KiB | A | 只跑一轮回收 | 3 | 0 | — | None | None | None | 否/未接纳 |
| g16KiB | A | 还票+撤稿+回收(含等旧读) | 3 | 3 | [522.208, 545.475, 536.826] | 536.826 | 522.208 | 545.475 | 否/未接纳 |
| g16KiB | B | 原进程抬限到 charged+8192 | 3 | 3 | [1.605, 1.206, 1.173] | 1.206 | 1.173 | 1.605 | 是 |
| g16KiB | B | 只抬到 L+8192（反证） | 3 | 0 | — | None | None | None | 否/未接纳 |
| g16KiB | B | 只跑一轮回收 | 3 | 0 | — | None | None | None | 否/未接纳 |
| g16KiB | B | 还票+撤稿+回收(含等旧读) | 3 | 3 | [82.318, 78.809, 84.881] | 82.318 | 78.809 | 84.881 | 是 |

## 4. 紧凑边界板：单项动作充分性与抬限阈值

- g12 KiB `reap_only`：C0=10496 B，初始回执 429/space_limit；动作后 admitted=True，T=1.21 ms；cap=None（相对 L None）；步骤=[('reap', 0.384)]
- g12 KiB `ticket_only`：C0=10496 B，初始回执 429/space_limit；动作后 admitted=False，T=None ms；cap=None（相对 L None）；步骤=[('close_ticket', 0.359)]
- g12 KiB `abort_reap`：C0=10496 B，初始回执 429/space_limit；动作后 admitted=True，T=1.654 ms；cap=None（相对 L None）；步骤=[('abort+close+reap', 1.025)]
- g12 KiB `borrow_8k`：C0=10496 B，初始回执 429/space_limit；动作后 admitted=True，T=1.148 ms；cap=20480（相对 L 8192）；步骤=[('policy_raise', 0.768)]
- g12 KiB `borrow_min`：C0=10496 B，初始回执 429/space_limit；动作后 admitted=True，T=0.886 ms；cap=18688（相对 L 6400）；步骤=[('policy_raise', 0.579)]
- g12 KiB `borrow_minus1`：C0=10496 B，初始回执 429/space_limit；动作后 admitted=False，T=None ms；cap=18687（相对 L 6399）；步骤=[('policy_raise', 0.513)]
- g16 KiB `reap_only`：C0=12544 B，初始回执 429/space_limit；动作后 admitted=True，T=1.32 ms；cap=None（相对 L None）；步骤=[('reap', 0.889)]
- g16 KiB `ticket_only`：C0=12544 B，初始回执 429/space_limit；动作后 admitted=False，T=None ms；cap=None（相对 L None）；步骤=[('close_ticket', 0.261)]
- g16 KiB `abort_reap`：C0=12544 B，初始回执 429/space_limit；动作后 admitted=True，T=1.36 ms；cap=None（相对 L None）；步骤=[('abort+close+reap', 1.015)]
- g16 KiB `borrow_8k`：C0=12544 B，初始回执 429/space_limit；动作后 admitted=True，T=1.086 ms；cap=24576（相对 L 8192）；步骤=[('policy_raise', 0.726)]
- g16 KiB `borrow_min`：C0=12544 B，初始回执 429/space_limit；动作后 admitted=True，T=1.028 ms；cap=20736（相对 L 4352）；步骤=[('policy_raise', 0.658)]
- g16 KiB `borrow_minus1`：C0=12544 B，初始回执 429/space_limit；动作后 admitted=False，T=None ms；cap=20735（相对 L 4351）；步骤=[('policy_raise', 0.614)]

## 5. “事件最近一页”实测（release r1 决策面抓取的 /cw/events?after=0）

- g12 A：seq first=1 latest=154 gap=False 本页 154 条；类型直方图={"draft_opened": 9, "append_committed": 9, "slot_sealed": 7, "ticket_issued": 5, "read_entered": 51, "read_left": 50, "policy_published": 9, "slot_retired": 6, "ticket_closed": 3, "refusal": 2, "sweep": 2, "draft_aborted": 1}
  - 页尾 12 条 kind：['policy_published', 'read_entered', 'read_entered', 'read_left', 'ticket_closed', 'policy_published', 'read_entered', 'read_left', 'read_entered', 'read_left', 'read_entered', 'read_left']
- g12 B：seq first=877 latest=1132 gap=True 本页 256 条；类型直方图={"read_left": 73, "read_entered": 72, "sweep": 6, "draft_opened": 18, "draft_aborted": 5, "policy_published": 22, "append_committed": 16, "slot_sealed": 12, "ticket_issued": 8, "slot_retired": 12, "ticket_closed": 7, "refusal": 5}
  - 页尾 12 条 kind：['ticket_issued', 'slot_retired', 'draft_opened', 'append_committed', 'slot_sealed', 'slot_retired', 'draft_opened', 'append_committed', 'policy_published', 'read_entered', 'ticket_closed', 'policy_published']
- g16 A：seq first=1 latest=156 gap=False 本页 156 条；类型直方图={"draft_opened": 9, "append_committed": 9, "slot_sealed": 7, "ticket_issued": 5, "read_entered": 52, "read_left": 51, "policy_published": 9, "slot_retired": 6, "ticket_closed": 3, "refusal": 2, "sweep": 2, "draft_aborted": 1}
  - 页尾 12 条 kind：['policy_published', 'read_entered', 'ticket_closed', 'policy_published', 'read_entered', 'read_left', 'read_entered', 'read_left', 'read_entered', 'read_left', 'read_entered', 'read_left']
- g16 B：seq first=879 latest=1134 gap=True 本页 256 条；类型直方图={"read_left": 73, "read_entered": 72, "sweep": 6, "draft_opened": 18, "draft_aborted": 5, "policy_published": 22, "append_committed": 16, "slot_sealed": 12, "ticket_issued": 8, "slot_retired": 12, "ticket_closed": 7, "refusal": 5}
  - 页尾 12 条 kind：['ticket_issued', 'slot_retired', 'draft_opened', 'append_committed', 'slot_sealed', 'slot_retired', 'draft_opened', 'append_committed', 'policy_published', 'read_entered', 'ticket_closed', 'policy_published']

> 说明：后台短读约 40 读/s、每读产生 read_entered+read_left 两条事件，256 条环形窗口约 3 s 即被短读事件刷新；决策相关的撤名/关票/sweep 很快不在最近页尾部，旧游标还会显式 gap=true。事件页是审计流，不是容量判定面。
