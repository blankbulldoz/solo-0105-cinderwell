#!/usr/bin/env python3
"""炭槽值守只读判定器：对运行中的 cinderwell 实例计算 8 KiB 缺口并分类占额。

不做任何变更，只调用公开 GET 观察面。用法：

    python3 duty_check.py --port 8769 [--target 8192] [--host 127.0.0.1]

判定公式与 r010 实测决策说明一致：
    G = charged_bytes + target - limit_bytes
    G <= 0                         现在就能开目标槽
    可立即回收池 R0 = retired 且 readers=0 且 tickets=0 的声明量
    还票后可放池 R1 = retired 且 readers=0 且 tickets>0（需先 close 票再 reap）
    草稿池   R2 = state=draft 的声明量（需先 abort 再 reap）
    在途锁   F  = readers>0 的槽声明量（必须等 read_left 后 reap）
"""
from __future__ import annotations

import argparse
import json
import sys
import urllib.request


def fetch(host: str, port: int, path: str, timeout: float = 5.0):
    url = f'http://{host}:{port}/cw/{path}'
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        return json.loads(resp.read().decode('utf-8'))


def gib(x: int) -> str:
    return f'{x / 1024 / 1024 / 1024:.2f} GiB'


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--host', default='127.0.0.1')
    ap.add_argument('--port', type=int, required=True)
    ap.add_argument('--target', type=int, default=8192, help='下一轮要开的槽字节数（默认 8192）')
    args = ap.parse_args()

    try:
        policy = fetch(args.host, args.port, 'policy')
        status = fetch(args.host, args.port, 'status')
        proc = fetch(args.host, args.port, 'process')
    except Exception as exc:  # noqa: BLE001
        print(f'无法连接 {args.host}:{args.port} 的 /cw 观察面：{exc!r}')
        return 2

    values = policy['values']
    limit = values['limit_bytes']
    edition = policy['edition']
    charged = status['charged_bytes']
    target = args.target
    gap = charged + target - limit

    r0 = r1 = r2 = flight = 0
    rows = []
    for s in status.get('slots', []):
        size = s['size']
        state = s['state']
        tickets = s.get('tickets', 0)
        readers = s.get('readers', 0)
        notes = []
        if state == 'draft':
            r2 += size
            notes.append(f'草稿 已写 {s["written"]}/{size}：abort 后仍需 reap 才还额')
        elif state == 'retired':
            if readers > 0:
                flight += size
                notes.append(f'读流在途 readers={readers}：reap 跳过，等 read_left')
            if tickets > 0:
                r1 += size if readers == 0 else 0
                notes.append(f'有效票 tickets={tickets}：先 close 票')
            if readers == 0 and tickets == 0:
                r0 += size
                notes.append('无票无读：下一轮 reap 可删')
            elif readers > 0 and tickets == 0:
                notes.append('票已关但流未收尾：等在途结束')
        rows.append((s['name'], s['id'], state, size, s['written'], tickets, readers, '；'.join(notes)))

    print('=' * 78)
    print(f'炭槽值守判定  {args.host}:{args.port}  pid={proc.get("pid")}  实例={status.get("instance")}')
    print('=' * 78)
    print(f'政策代次 E={edition}  limit_bytes={limit}（{limit / 1024:.1f} KiB）  '
          f'reap_every={values["reap_every_ms"]}ms reap_items={values["reap_items"]} '
          f'chunk={values["chunk_bytes"]} pause={values["pause_ms"]}ms max_reads={values["max_reads"]}')
    print(f'charged_bytes={charged} B（{charged / 1024:.2f} KiB）  目标槽={target} B（{target / 1024:.0f} KiB）')
    print(f'账面缺口 G = charged + target - limit = {gap} B')
    print(f'卷余量 disk_free={proc.get("disk_free")} B（{gib(proc["disk_free"])}）——仅介质背景，不参与接纳判据')
    print(f'retired_count={status["retired_count"]}  active_reads={status["active_reads"]}  '
          f'采样 rchar={ (proc.get("proc") or {}).get("io", {}).get("rchar") }')
    print('-' * 78)
    if rows:
        print(f'{"name":<24}{"state":<9}{"size":>8}{"written":>9}{"tk":>4}{"rd":>4}  判定')
        for name, sid, state, size, written, tk, rd, note in rows:
            print(f'{name[:24]:<24}{state:<9}{size:>8}{written:>9}{tk:>4}{rd:>4}  {note}')
    else:
        print('（无槽位条目）')
    print('-' * 78)
    print(f'释放池：R0 立即可 reap = {r0} B；R1 还票后可放 = {r1} B；'
          f'R2 草稿 abort 后可放 = {r2} B；F 在途读锁定 = {flight} B')
    print('-' * 78)
    if gap <= 0:
        verdict = f'G={gap} ≤ 0：当前限额下直接 POST /cw/slots（size={target}）应返回 201。'
    elif r0 >= gap:
        verdict = (f'G={gap} 可由 R0={r0} 覆盖：直接 POST /cw/reap（必要时连跑至 removed 对账），'
                   f'随后开 {target} B；r010 实测此类工况 T≈0.7–1.7 ms。')
    elif r0 + r1 + r2 >= gap:
        verdict = (f'G={gap} 需组合释放（R0+R1+R2={r0 + r1 + r2}）：'
                   f'对草稿 abort、对活票 close、然后 POST /cw/reap 并按 removed/charged 对账，再开槽；'
                   f'B 类短在途工况实测 T≈79–90 ms（<250 ms）。')
    elif flight > 0:
        verdict = (f'G={gap} 的边际字节被在途旧读/活票锁定（F={flight}）：'
                   f'先按窗口与入场代次 chunk/pause 估算剩余 W；W≤~200ms 可等 read_left 后 reap 再开（<250ms）；'
                   f'W>~250ms 应推迟作业，或经授权发布最小临时限额 limit_bytes={charged + target}（等号可接纳），'
                   f'回收使 charged≤{limit - target} 后立即恢复 limit={limit}。'
                   f'严禁只抬到 limit+{target}（={limit + target}）而 charged 远大于该值。')
    else:
        verdict = (f'G={gap} 无法由现有可见释放池覆盖：核对事件 gap/sweep.failed 与实例状态，'
                   f'或经授权把限额最小抬到 charged+{target}={charged + target}；'
                   f'若仍拒绝或采样 p95 异常，停止抬限并转故障处置。')
    print('值守建议：' + verdict)
    print('=' * 78)
    return 0


if __name__ == '__main__':
    sys.exit(main())
