#!/usr/bin/env python3
"""读取 lab.py 落盘结果，生成 out/DATA_APPENDIX.md 与控制台关键表。"""
import json
from pathlib import Path
from statistics import median

OUT = Path(__file__).resolve().parent / 'out'


def load(name):
    p = OUT / name
    return json.loads(p.read_text(encoding='utf-8')) if p.exists() else None


def size_map(t):
    return {s['id']: s['size'] for s in t.get('surface', {}).get('slots', [])}


def gross_removed(t, key):
    sweep = t.get(key)
    if not sweep:
        return []
    sm = size_map(t)
    return [{'id': i, 'size': sm.get(i)} for i in sweep.get('removed', [])]


def p95(values):
    if not values:
        return None
    v = sorted(values)
    idx = min(len(v) - 1, max(0, int(__import__('math').ceil(0.95 * len(v))) - 1))
    return round(v[idx], 3)


def main():
    results = load('results.json')
    trials = load('trials-full.json') or []
    lines = []
    w = lines.append

    w('# r010 实测数据附录（由 analyze.py 从落盘记录生成）')
    w('')
    w(f"- RUN_ID: `{results['run_id'] if results else '?'}`")
    w(f"- 目标槽: {results['target_bytes'] if results else 8192} B（8 KiB）")
    w(f"- 试验记录数: {len(trials)}")
    w('')

    # ---- 观察线程 ----
    w('## 1. 持续观察：进程采样请求延迟与短读')
    w('')
    w('| 限额组 | 服务 PID | 墙钟(s) | 采样数 | 覆盖跨度(s) | p50 ms | **p95 ms** | p99 ms | max ms | 采样错误 | PID 变化 |')
    w('|---|---|---|---|---|---|---|---|---|---|---|')
    for g in results['groups']:
        tag = g['tag']
        rows = [json.loads(l) for l in (OUT / f'sampler-{tag}.jsonl').read_text().splitlines() if l.strip()]
        span = round(max(r['t_s'] for r in rows) - min(r['t_s'] for r in rows), 2) if rows else None
        lat = [r['ms'] for r in rows]
        s = g['sampler']
        w(f"| {g['limit_bytes']} B | {s['pid']} | {g.get('wall_s')} | {len(rows)} | {span} | "
          f"{s['p50_ms']} | **{s['p95_ms']}** | {s['p99_ms']} | {s['max_ms']} | {s['errors']} | {s['pid_changed']} |")
    w('')
    w('短读流量（每 25 ms 一次 32 B 半开窗，逐字节比对）：')
    w('')
    w('| 组 | 短读数 | 逐字节核验通过 | 失败 | 短读 p95 ms | 最大 ms |')
    w('|---|---|---|---|---|---|')
    for g in results['groups']:
        tr = g['traffic']
        w(f"| {g['limit_bytes']} B | {tr['reads']} | {tr['verified_ok']} | {tr['failure_count']} | {tr['p95_ms']} | {tr['max_ms']} |")
    w('')

    # ---- A/B 表面对照（取每组 release r1 决策轮）----
    w('## 2. 两轮表面相近、释放序不同的对照（每组取 release 第 1 次重复的决策面）')
    w('')
    for L in (12288, 16384):
        g = L // 1024
        w(f'### 限额组 {g} KiB（policy.limit_bytes={L}）')
        w('')
        w('| 表面量 | Round A（长在途挡道） | Round B（队列/草稿先放） |')
        w('|---|---|---|')
        rowA = next(t for t in trials if t['group'] == g and t['kind'] == 'main' and t['profile'] == 'A'
                    and t['strategy'] == 'release' and t['rep'] == 1)
        rowB = next(t for t in trials if t['group'] == g and t['kind'] == 'main' and t['profile'] == 'B'
                    and t['strategy'] == 'release' and t['rep'] == 1)
        sA, sB = rowA['surface'], rowB['surface']
        def fmt_disk(x):
            return f"{x} B（≈{x/1024/1024/1024:.2f} GiB）" if x else '?'
        pairs = [
            ('charged_bytes（服务全部未解除声明）', sA['charged_bytes'], sB['charged_bytes']),
            ('retired_count（撤名待回收）', sA['retired_count'], sB['retired_count']),
            ('status 槽位条目数（含草稿/撤名）', len(sA['slots']), len(sB['slots'])),
            ('active_reads（入场读流）', sA['active_reads'], sB['active_reads']),
            ('disk_free（整个暂存卷 statvfs）', fmt_disk(sA['disk_free']), fmt_disk(sB['disk_free'])),
            ('8KiB 开槽回执', f"{sA['refusal']['status']} {sA['refusal']['error']}（{sA['refusal']['latency_ms']} ms）",
             f"{sB['refusal']['status']} {sB['refusal']['error']}（{sB['refusal']['latency_ms']} ms）"),
            ('决策代次', rowA.get('decision_edition'), rowB.get('decision_edition')),
            ('事件页 latest/first/gap/count', f"{sA['events_page']['latest']}/{sA['events_page']['first']}/{sA['events_page']['gap']}/{sA['events_page']['count']}",
             f"{sB['events_page']['latest']}/{sB['events_page']['first']}/{sB['events_page']['gap']}/{sB['events_page']['count']}"),
        ]
        for name, a, b in pairs:
            w(f'| {name} | {a} | {b} |')
        w('')
        w('看板构成（surface.slots，大小单位 B；tickets=未过期有效票持有数，readers=在途读引用）：')
        w('')
        w('| 轮 | 槽名角色 | state | size | written | tickets | readers |')
        w('|---|---|---|---|---|---|---|')
        role = {'ha': '有票撤名槽(活票)', 'fb': '票已关+读流在途', 'n-': '没票待回收槽', 'd-': '部分写草稿'}
        for tag, t in (('A', rowA), ('B', rowB)):
            for s in sA['slots'] if tag == 'A' else sB['slots']:
                role_name = next((v for k, v in role.items() if s['name'].startswith(k)), s['name'])
                w(f"| {tag} | {role_name} `{s['name'][:22]}` | {s['state']} | {s['size']} | {s['written']} | {s['tickets']} | {s['readers']} |")
        w('')

        # 释放时间线
        for tag, t in (('A', rowA), ('B', rowB)):
            w(f'#### Round {tag} 处置时间线（t=0 为第一个处置请求发出；T 为收到 201 开槽回执）')
            w('')
            w('| 步骤 | 相对时刻 ms | 结果 |')
            w('|---|---|---|')
            for st in t['steps']:
                r = st['result']
                if st['step'] in ('reap', 'reap1', 'reap2'):
                    rem = gross_removed(t, 'sweep1' if st['step'] in ('reap1',) else 'sweep2' if st['step'] == 'reap2' else 'sweep1')
                    rdesc = f"removed={[x['id'][:8] + ':' + str(x['size']) + 'B' for x in rem]} remaining={r.get('remaining')} charged={r.get('charged_bytes')}"
                elif st['step'] == 'wait_flight':
                    rdesc = f"flight_done={r.get('flight_done')} active_zero={r.get('active_zero')}"
                else:
                    rdesc = json.dumps(r, ensure_ascii=False)[:160]
                w(f"| {st['step']} | {st['at_ms']} | {rdesc} |")
            w(f"| **真正开槽** | **{t['grant']['at_ms']}** | status={t['grant']['status']} id=`{str(t['grant'].get('grant_id'))[:8]}` |")
            fl = t.get('flight', {})
            w('')
            w(f"- 在途旧读核对：{fl.get('bytes')} B，SHA-256 一致={fl.get('complete')}，"
              f"客户端耗时 {fl.get('client_ms')} ms，响应代次 {fl.get('edition')}，摘要头匹配={fl.get('digest_header') == fl.get('payload_sha256')}")
            fsize = {'A': 65536, 'B': 12288}[tag]
            big_left = next((e for e in t.get('action_events', [])
                             if e.get('kind') == 'read_left' and e.get('accepted') == fsize), None)
            if big_left:
                w(f"- 服务端 read_left（该在途槽）：seq={big_left['seq']} result={big_left.get('result')} "
                  f"accepted={big_left.get('accepted')} sent={big_left.get('sent')} "
                  f"elapsed={round(big_left.get('elapsed_ns', 0)/1e6, 1)} ms，固定入场代次 {big_left.get('edition')}")
            sweeps = [e for e in t.get('action_events', []) if e.get('kind') == 'sweep']
            w(f"- 动作窗口服务端 sweep 事件顺序：{[(e['seq'], [x[:8] for x in e.get('removed', [])]) for e in sweeps]}")
            drafts = [e for e in t.get('action_events', []) if e.get('kind') == 'draft_opened']
            w(f"- 开槽成功事件 draft_opened seq={[e['seq'] for e in drafts]}（与客户端 201 回执对应）")
            w(f"- 旧活票窗口边界：{json.dumps(t.get('ha_boundary'), ensure_ascii=False)}")
            w(f"- 回收后旧票新读：{json.dumps(t.get('post_read'), ensure_ascii=False)}")
            w(f"- 身份文件存在性：决策面 {t.get('fs_at_surface')}；动作后 {t.get('fs_after_action')}")
            w('')

    # ---- 计时汇总表 ----
    w('## 3. 在线动作计时汇总（从开始处置到真正开槽；同一实例、观察线程全程持续）')
    w('')
    w('| 组 | 轮 | 动作 | 重复 | 成功接纳次数 | 各次 T ms | 中位 ms | 最小 ms | 最大 ms | ≤250ms |')
    w('|---|---|---|---|---|---|---|---|---|---|')
    strat_cn = {'reap_only': '只跑一轮回收', 'release': '还票+撤稿+回收(含等旧读)',
                'borrow': '原进程抬限到 charged+8192', 'borrow_small': '只抬到 L+8192（反证）',
                'ticket_only': '只还票不回收', 'abort_reap': '撤稿+还票+回收（紧凑板）',
                'borrow_8k': '抬到 L+8192（紧凑板）', 'borrow_min': '抬到 charged+8192（临界）',
                'borrow_minus1': '抬到 charged+8192-1（临界反证）'}
    for g in results['groups']:
        for key, tb in sorted(g['timing_table'].items()):
            grp, prof, strat = key.split('|')
            w(f"| {grp}KiB | {prof or 'M'} | {strat_cn.get(strat, strat)} | {tb['runs']} | "
              f"{tb['admitted_runs']} | {tb['t_ms_admitted'] or '—'} | {tb['t_median']} | "
              f"{tb['t_min']} | {tb['t_max']} | {'是' if tb['within_250'] else '否/未接纳'} |")
    w('')

    # ---- 紧凑板阈值 ----
    w('## 4. 紧凑边界板：单项动作充分性与抬限阈值')
    w('')
    for t in trials:
        if t['kind'] != 'mini':
            continue
        s = t['surface']
        w(f"- g{t['group']} KiB `{t['strategy']}`：C0={s['charged_bytes']} B，"
          f"初始回执 {s['refusal']['status']}/{s['refusal']['error']}；"
          f"动作后 admitted={t.get('admitted')}，T={t.get('t_ms')} ms；"
          f"cap={t.get('borrow_cap')}（相对 L {t.get('borrow_over_limit')}）；"
          f"步骤={[(st['step'], st['at_ms']) for st in t['steps']]}")
    w('')

    # ---- 事件页证据 ----
    w('## 5. “事件最近一页”实测（release r1 决策面抓取的 /cw/events?after=0）')
    w('')
    for L in (12288, 16384):
        g = L // 1024
        for prof in ('A', 'B'):
            t = next(t for t in trials if t['group'] == g and t['kind'] == 'main' and t['profile'] == prof
                     and t['strategy'] == 'release' and t['rep'] == 1)
            ep = t['surface']['events_page']
            w(f"- g{g} {prof}：seq first={ep['first']} latest={ep['latest']} gap={ep['gap']} "
              f"本页 {ep['count']} 条；类型直方图={json.dumps(ep['histogram'], ensure_ascii=False)}")
            w(f"  - 页尾 12 条 kind：{ep['tail_kinds']}")
    w('')
    w('> 说明：后台短读约 40 读/s、每读产生 read_entered+read_left 两条事件，'
      '256 条环形窗口约 3 s 即被短读事件刷新；决策相关的撤名/关票/sweep 很快不在最近页尾部，'
      '旧游标还会显式 gap=true。事件页是审计流，不是容量判定面。')
    w('')

    out_md = OUT / 'DATA_APPENDIX.md'
    out_md.write_text('\n'.join(lines), encoding='utf-8')
    print(f'wrote {out_md} ({len(lines)} lines)')

    # 控制台打印关键计时表
    for g in results['groups']:
        print(f"\n== {g['tag']} L={g['limit_bytes']} wall={g.get('wall_s')}s sampler_p95={g['sampler']['p95_ms']}ms ==")
        for key, tb in sorted(g['timing_table'].items()):
            print(f"  {key:<28} admit={tb['admitted_runs']}/{tb['runs']} T={tb['t_ms_admitted']} "
                  f"med={tb['t_median']} max={tb['t_max']} <=250={tb['within_250']}")


if __name__ == '__main__':
    main()
