#!/usr/bin/env python3
"""r008 · 读流生命周期统一归还契约的 Linux 同实例四轮交错复演。

一个脚本拉起**同一个** cinderwell 进程（环回端口、专属临时根目录、
开启受控故障缝），在四轮交错中逐项核对：

1. ``slow_dual`` —— 257024 字节慢读（``bytes(range(251)) * 1024`` 恰好
   257024）与同票第二次读取；撤名、关票、日常回收与读流交错；
   一个连接提前中止（``peer_closed``），另两个同票连接仍读完；
   中止路径只归还自己的在途名额，每个连接恰好一条终止记录；
   活动引用（槽引用 / 有效票据）消失前回收一律跳过。
2. ``preheader_fault`` —— 武装一次“响应头建立前开读失败”的可控
   I/O 故障（``setup_failed`` + 503），同一槽票随即正常完成作为对照；
   故障尝试不得滞留读名额，并发健康读不受影响。
3. ``abort_isolation`` —— 一中止两完成（全窗 / 区间），``reap_items=1``
   的有界日常回收在在读期间逐件推进，另一槽的写与读同时继续。
4. ``final_timing`` —— 最后一个读连接离场后 200ms 内一次手动回收必须
   确认 123456 字节占额归还；``/cw/process`` 采样 p95 ≤ 60ms；
   采样负荷下其他槽的慢读与写入仍能完成。

每一轮都检查：事件（入场/唯一离场/回收）、名额（``active_reads`` 与
槽 ``readers``）、字节（前缀/全量/摘要）、后续开槽（新槽 201 并
读写回环）。

运行：``python3 examples/r008_lifecycle.py``（仅需 Python 3.11 与标准库）。
退出码 0 表示全部断言通过。
"""
import hashlib
import json
import math
import os
import subprocess
import sys
import tempfile
import threading
import traceback
from http.client import HTTPConnection
from pathlib import Path
from time import monotonic, monotonic_ns, sleep

SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPT_DIR))

from client import Client  # noqa: E402

ROOT = SCRIPT_DIR.parents[0]

SLOW = bytes(range(251)) * 1024          # 251 * 1024 = 257024，任务指定慢读载荷
SMALL = bytes(range(256)) * 16          # 4096
FAULT = bytes(range(256)) * 256         # 65536
PEER2 = SLOW[:131072]                   # 131072
FINAL = (bytes(range(256)) * ((123456 // 256) + 1))[:123456]
STEADY = bytes(range(256)) * 512         # 131072
A_PREFIX = 32768
X_PREFIX = 16384
PROCESS_SAMPLES = 51
REAP_DEADLINE_MS = 200
PROCESS_P95_LIMIT_MS = 60


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def slot_of(status, identity):
    return next((s for s in status['slots'] if s['id'] == identity), None)


def read_quota_zero(status, identity=None):
    """在途读名额归零；若指定槽已被日常回收删除，同样视为引用已消失。"""
    if status['active_reads'] != 0:
        return False
    if identity is None:
        return True
    slot = slot_of(status, identity)
    return slot is None or slot['readers'] == 0


# --------------------------------------------------------------------------- #
# 进程与连接夹具
# --------------------------------------------------------------------------- #

class ReplayServer:
    def __init__(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='cw-r008-root-')
        self.root = Path(self.tmp.name)
        self.log = open(self.root / 'server.log', 'wb')
        env = dict(os.environ, PYTHONDONTWRITEBYTECODE='1',
                   CINDERWELL_FAULT_SEAM='1')
        self.proc = subprocess.Popen(
            [sys.executable, '-m', 'cinderwell', '--root', str(self.root),
             '--port', '0'],
            cwd=ROOT, stdout=subprocess.PIPE,
            stderr=self.log, env=env,
        )
        try:
            line = self.proc.stdout.readline()
            info = json.loads(line.decode('utf-8'))
        except Exception:
            self.close(keep=True)
            raise RuntimeError('炭槽服务启动失败，见 ' + str(self.root / 'server.log'))
        self.port = info['port']
        self.instance = info['instance']
        self.pid = self.proc.pid
        self.client = Client(self.port)
        self.instance_dir = next(self.root.glob('cw-*'))

    def arm_open_fault(self, slot_id, once=True):
        arm = self.root / '.cw-fault-arm.json'
        arm.write_text(json.dumps({'phase': 'read_open', 'slot': slot_id,
                                   'once': once}), encoding='utf-8')

    def fault_arm_present(self):
        return (self.root / '.cw-fault-arm.json').exists()

    def file_exists(self, slot_id):
        return (self.instance_dir / slot_id).exists()

    def close(self, keep=False):
        try:
            self.proc.terminate()
            self.proc.wait(timeout=8)
        except Exception:
            try:
                self.proc.kill()
                self.proc.wait(timeout=5)
            except Exception:
                pass
        for stream in (self.proc.stdout,):
            try:
                stream.close()
            except Exception:
                pass
        try:
            self.log.close()
        except Exception:
            pass
        if not keep:
            self.tmp.cleanup()


class ReadHandle:
    """一个真实 HTTP 读连接；后台线程排空或主线程按前缀读取。"""

    def __init__(self, port, path, name):
        self.name = name
        self.conn = HTTPConnection('127.0.0.1', port, timeout=10)
        self.conn.request('GET', path)
        self.reply = self.conn.getresponse()
        self.status = self.reply.status
        self.headers = {k.lower(): v for k, v in self.reply.getheaders()}
        self.lease = self.headers.get('x-cinder-stream')
        self.buf = bytearray()
        self.thread = None
        self.done = threading.Event()
        self.error = None
        self.start_ns = monotonic_ns()
        self.end_ns = None

    def start_drain(self):
        def worker():
            try:
                while True:
                    chunk = self.reply.read(65536)
                    if not chunk:
                        break
                    self.buf.extend(chunk)
            except Exception as exc:  # 记录客户端侧异常，交由断言核对
                self.error = f'{type(exc).__name__}: {exc}'
            finally:
                self.end_ns = monotonic_ns()
                self.done.set()
        self.thread = threading.Thread(target=worker, name=f'r008-{self.name}',
                                       daemon=True)
        self.thread.start()
        return self

    def wait_bytes(self, minimum, timeout=8.0):
        deadline = monotonic() + timeout
        while len(self.buf) < minimum and monotonic() < deadline:
            sleep(0.005)
        return len(self.buf) >= minimum

    def read_prefix(self, prefix_len, timeout=10.0):
        deadline = monotonic() + timeout
        while len(self.buf) < prefix_len and monotonic() < deadline:
            chunk = self.reply.read(min(8192, prefix_len - len(self.buf)))
            if not chunk:
                break
            self.buf.extend(chunk)
        return bytes(self.buf[:prefix_len])

    def wait_done(self, timeout=20.0):
        if not self.done.wait(timeout):
            raise AssertionError(f'{self.name} 读线程 {timeout}s 未结束: {self.error}')
        if self.thread is not None:
            self.thread.join(5)

    def close(self):
        for obj in (self.reply, self.conn):
            try:
                obj.close()
            except Exception:
                pass


def drain_all(handle):
    out = bytearray()
    while True:
        chunk = handle.reply.read(65536)
        if not chunk:
            break
        out.extend(chunk)
    return bytes(out)


# --------------------------------------------------------------------------- #
# 事件游标观察
# --------------------------------------------------------------------------- #

class Watch:
    def __init__(self, replay):
        self.r = replay
        self.cursor = replay.client.get('events?after=0')['latest']
        self.events = []
        self.gap = False

    def pump(self):
        page = self.r.client.get(f'events?after={self.cursor}')
        if page.get('gap'):
            self.gap = True
        self.events.extend(page['events'])
        self.cursor = page['latest']
        return page['events']

    def wait_for(self, predicate, timeout=10.0):
        deadline = monotonic() + timeout
        while monotonic() < deadline:
            self.pump()
            for event in self.events:
                if predicate(event):
                    return event
            sleep(0.005)
        self.pump()
        for event in reversed(self.events):
            if predicate(event):
                return event
        return None

    def drain(self):
        self.pump()
        return list(self.events)


# --------------------------------------------------------------------------- #
# 复演主体
# --------------------------------------------------------------------------- #

class Replay:
    def __init__(self):
        self.server = ReplayServer()
        self.client = self.server.client
        self.c = self.client
        self.checks = []
        self.failures = []
        self.rounds = {}
        self.kept_reads = []  # (ticket_dict, expected_bytes, label)

    # -- 断言与小工具 ------------------------------------------------------- #

    def check(self, condition, label, detail=''):
        ok = bool(condition)
        self.checks.append((ok, label))
        mark = 'PASS' if ok else 'FAIL'
        print(f'    [{mark}] {label}' + (f' —— {detail}' if detail and not ok else ''),
              flush=True)
        if not ok:
            self.failures.append(f'{label}: {detail}')
        return ok

    def policy(self, **changes):
        current = self.c.get('policy')
        values = dict(current['values'])
        values.update(changes)
        return self.c.post('policy', {'expected': current['edition'], 'values': values})

    def make_slot(self, name, payload):
        slot = self.c.draft(name, len(payload))
        assert slot['size'] == len(payload)
        if payload:
            self.c.put(slot, payload, 0)
        sealed = self.c.post(f"drafts/{slot['id']}/seal")
        assert sealed['sha256'] == sha256(payload)
        return sealed

    def ticket(self, name, ttl=60000):
        return self.c.ticket(name, ttl)

    def retire(self, slot):
        return self.c.retire(slot)

    def close_ticket(self, token):
        return self.c.close(token)

    def reap(self):
        return self.c.post('reap')

    def status(self):
        return self.c.get('status')

    def wait_status(self, predicate, timeout=10.0, label='状态条件'):
        deadline = monotonic() + timeout
        last = None
        while monotonic() < deadline:
            last = self.status()
            try:
                if predicate(last):
                    return last
            except Exception:
                pass
            sleep(0.005)
        raise AssertionError(f'等待状态条件超时：{label}；last={json.dumps(last, ensure_ascii=False)[:600]}')

    def read_handle(self, token, query='', name='read'):
        path = f"/cw/read/{token['ticket']}{query}" if isinstance(token, dict) \
            else f'/cw/read/{token}{query}'
        return ReadHandle(self.server.port, path, name)

    def lease_event(self, watch, handle, timeout=10.0):
        return watch.wait_for(
            lambda e: e.get('kind') == 'read_left' and e.get('stream') == handle.lease,
            timeout=timeout)

    def confirm_slot_reaped(self, watch, slot, size, label):
        """确认槽在活动引用消失后被回收（手动或日常回收均可）。

        调用前通常已把回收节拍拉长，使本轮手动回收成为确定性动作；
        若日常线程抢先删除，事件窗中必有且仅有一条包含该 id 的 sweep
        记录——两种路径都核对文件消失与（手动路径的）精确占额 delta。
        返回 'manual' / 'routine' / 'missing'。
        """
        sid = slot['id']
        status = self.status()
        if slot_of(status, sid) is None:
            events = watch.drain()
            hits = [e for e in events if e.get('kind') == 'sweep'
                    and sid in e.get('removed', [])]
            self.check(len(hits) == 1,
                       f'{label} 由日常回收在引用消失后删除，且仅一条回收记录',
                       f'sweep 命中={len(hits)}')
            self.check(not self.server.file_exists(sid), f'{label} 实际文件已移除')
            return 'routine'
        charged_before = status['charged_bytes']
        rr = self.reap()
        if sid in rr['removed']:
            self.check(rr['charged_bytes'] == charged_before - size,
                       f'{label} 手动回收精确归还 {size} 字节占额',
                       f'before={charged_before} after={rr["charged_bytes"]}')
            self.check(not self.server.file_exists(sid), f'{label} 实际文件已移除')
            return 'manual'
        self.check(False, f'{label} 回收未确认', f'manual reap={rr}')
        return 'missing'

    # -- 第一轮：257024 慢读 + 同票第二读 + 交错 -------------------------------- #

    def round_slow_dual(self):
        print('\n=== 第一轮 slow_dual：257024 慢读 / 同票第二读 / 撤名关票回收交错 ===',
              flush=True)
        watch = Watch(self)
        p1 = self.policy(chunk_bytes=4096, pause_ms=12, reap_every_ms=120,
                         reap_items=8, max_reads=12, limit_bytes=33554432)
        e_paced = p1['edition']

        slow = self.make_slot('r008-slow', SLOW)
        self.check(len(SLOW) == 257024, '载荷长度恰为 257024 字节', str(len(SLOW)))
        t1 = self.ticket('r008-slow')
        t2 = self.ticket('r008-slow')

        d1 = self.make_slot('r008-d1', SMALL)
        d2 = self.make_slot('r008-d2', SMALL[::-1])
        self.retire(d1)
        self.retire(d2)

        # B：第一次 257024 完整慢读（后台排空）。
        hb = self.read_handle(t1, name='B-first-slow')
        self.check(hb.status == 200 and bool(hb.lease), 'B 慢读入场 200 且回传 X-Cinder-Stream',
                   f'status={hb.status} lease={hb.lease}')
        hb.start_drain()
        self.check(hb.wait_bytes(4096), 'B 已收到首个分块，读流在途')
        b_start = hb.start_ns

        # A：同一读票上的提前中止连接，先取 32768 字节正确前缀再离场。
        ha = self.read_handle(t1, name='A-abort')
        self.check(ha.status == 200, 'A 中止连接同样入场 200', f'status={ha.status}')
        prefix_a = ha.read_prefix(A_PREFIX)
        self.check(prefix_a == SLOW[:A_PREFIX], 'A 中止前收到的前缀与 257024 载荷一致',
                   f'got={len(prefix_a)}')
        ha.close()
        ev_a = self.lease_event(watch, ha)
        self.check(ev_a is not None and ev_a['result'] == 'peer_closed',
                   'A 的唯一终止记录为 peer_closed', json.dumps(ev_a, ensure_ascii=False))
        if ev_a:
            self.check(ev_a['ticket'] == t1['ticket'] and ev_a['edition'] == e_paced,
                       'A 终止记录绑定本票与入场代次',
                       f"ticket={ev_a.get('ticket')} edition={ev_a.get('edition')} want={e_paced}")
            self.check(A_PREFIX <= ev_a['sent'] <= len(SLOW),
                       'A 归还记录的已发送字节落在前缀与窗口之间',
                       f"sent={ev_a['sent']}")

        # C：同票第二次完整读取（与 B 并发，入场时仍是慢节奏代次）。
        hc = self.read_handle(t1, name='C-second-same-ticket')
        self.check(hc.status == 200, 'C 同票第二读入场 200')
        hc.start_drain()
        self.check(hc.wait_bytes(4096), 'C 已开始收字节，与 B 并发在途')

        # 关键名额快照：A 已结算，B/C 仍在途——中止只归还 A 自己的槽位。
        st_mid = self.status()
        ms_mid = slot_of(st_mid, slow['id'])
        self.check(st_mid['active_reads'] == 2 and ms_mid['readers'] == 2,
                   '中止只归还 A 自己的在途槽位：B/C 的两个名额与槽引用完好',
                   f"active_reads={st_mid['active_reads']} readers={ms_mid and ms_mid['readers']} "
                   f"tickets={ms_mid and ms_mid['tickets']}")

        # 入场后发布更快的新代次：B/C 必须继续固定旧代次参数。
        p2 = self.policy(chunk_bytes=65536, pause_ms=0, reap_every_ms=120, reap_items=8)
        e_fast = p2['edition']
        self.check(e_fast == e_paced + 1, '策略发布产生连续新代次',
                   f'{e_paced} -> {e_fast}')

        # 撤名 + 再添一个待回收件 + 手动回收：慢槽有引用必须被跳过。
        self.retire(slow)
        d3 = self.make_slot('r008-d3', SMALL)
        self.retire(d3)
        sweep1 = self.reap()
        self.check(slow['id'] not in sweep1['removed'],
                   '在读期间手动回收不得删除有读引用的慢槽',
                   f"removed={sweep1['removed']}")

        # 关票与在途读交错：已入场的 B/C 不受影响；票据持有数立刻下降。
        closed = self.close_ticket(t1)
        self.check(closed['closed'] is True, 'T1 关闭成功（新读将被拒，在途继续）')
        st_closed = self.status()
        ms_closed = slot_of(st_closed, slow['id'])
        self.check(ms_closed['readers'] == 2 and ms_closed['tickets'] == 1,
                   '关票只移除票据资格：B/C 槽引用仍为 2，仅剩 T2 持有',
                   f"readers={ms_closed['readers']} tickets={ms_closed['tickets']}")
        sweep2 = self.reap()
        self.check(slow['id'] not in sweep2['removed'],
                   '票关闭但槽引用仍在时回收继续跳过慢槽',
                   f"removed={sweep2['removed']}")

        # 仅靠日常回收线程（不再手动 reap）清掉新撤的 dR，且必须与读流时间重叠。
        dr = self.make_slot('r008-dR', SMALL)
        self.retire(dr)
        overlap_reads = []
        dr_deadline = monotonic() + 4.0
        dr_gone = False
        while monotonic() < dr_deadline:
            st = self.status()
            overlap_reads.append(st['active_reads'])
            if slot_of(st, dr['id']) is None:
                dr_gone = True
                break
            sleep(0.02)
        self.check(dr_gone, '日常回收循环在交错期间自行删除撤名件 dR')
        self.check(max(overlap_reads) >= 1, '日常回收推进时确有读流在途',
                   f'active_reads 采样={overlap_reads}')

        # 等待 B/C 完整交付并核对字节。
        hb.wait_done()
        hc.wait_done()
        self.check(hb.error is None and bytes(hb.buf) == SLOW,
                   'B（另一连接）读完 257024 字节且逐字节正确',
                   f'len={len(hb.buf)} error={hb.error}')
        self.check(hc.error is None and bytes(hc.buf) == SLOW,
                   'C（同票第二次读取）读完 257024 字节且逐字节正确',
                   f'len={len(hc.buf)} error={hc.error}')
        b_end = hb.end_ns
        ev_b = self.lease_event(watch, hb)
        ev_c = self.lease_event(watch, hc)
        self.check(ev_b is not None and ev_b['result'] == 'complete'
                   and ev_b['sent'] == len(SLOW) and ev_b['edition'] == e_paced,
                   'B 恰好一条 complete 终止记录且固定旧代次',
                   json.dumps(ev_b, ensure_ascii=False))
        self.check(ev_c is not None and ev_c['result'] == 'complete'
                   and ev_c['sent'] == len(SLOW) and ev_c['edition'] == e_paced,
                   'C 恰好一条 complete 终止记录且固定入场代次',
                   json.dumps(ev_c, ensure_ascii=False))

        # 新代次下用第二张票 T2 做对照读（撤名后仍按旧身份交付）。
        hd = self.read_handle(t2, name='D-new-edition')
        self.check(hd.status == 200, 'T2 在撤名后仍可按旧身份读')
        body_d = drain_all(hd)
        hd.close()
        self.check(body_d == SLOW, 'D 在新代次下读得同一 257024 字节')
        ev_d = self.lease_event(watch, hd)
        self.check(ev_d is not None and ev_d['result'] == 'complete'
                   and ev_d['edition'] == e_fast,
                   'D 的终止记录属于发布后的新代次', json.dumps(ev_d, ensure_ascii=False))
        self.close_ticket(t2)

        # 拉长日常节拍，避免收尾竞态：此后回收循环进入 10s 等待。
        self.policy(chunk_bytes=4096, pause_ms=12, reap_every_ms=10000, reap_items=8)

        # 全部连接离场后的名额快照（槽若已被日常线程抢先回收也视为引用清空）。
        st_zero = self.wait_status(
            lambda s: read_quota_zero(s, slow['id']),
            timeout=8, label='全部读流离场')
        self.check(st_zero['active_reads'] == 0,
                   '所有连接离场后全局在途读名额归零')

        reap_mode = self.confirm_slot_reaped(watch, slow, len(SLOW), '第一轮慢槽')
        self.wait_status(lambda s: slot_of(s, slow['id']) is None,
                         timeout=5, label='慢槽从状态消失')

        # 后续开槽：占额归还后新槽立即被接纳并可读写。
        n1_payload = SMALL
        n1 = self.make_slot('r008-r1-next', n1_payload)
        n1t = self.ticket('r008-r1-next')
        hn1 = self.read_handle(n1t, name='R1-next')
        self.check(hn1.status == 200 and drain_all(hn1) == n1_payload,
                   '第一轮后续开槽 r008-r1-next 读写回环正确')
        hn1.close()
        self.kept_reads.append((n1t, n1_payload, 'r1-next'))

        events = watch.drain()
        term = [e for e in events if e.get('kind') == 'read_left'
                and e.get('ticket') in (t1['ticket'], t2['ticket'])]
        by_stream = {}
        for e in term:
            by_stream.setdefault(e.get('stream'), []).append(e)
        self.check(len(term) == 4 and all(len(v) == 1 for v in by_stream.values()),
                   'T1/T2 四条连接各产生且仅产生一条终止记录',
                   f'terminal={len(term)} streams={len(by_stream)}')
        entered = {e.get('stream') for e in events if e.get('kind') == 'read_entered'}
        self.check(all(h.lease in entered for h in (ha, hb, hc, hd)),
                   '每条连接都有与之关联的入场记录（stream 关联完整）')
        sweep_during = [e for e in events if e.get('kind') == 'sweep'
                        and e['ns'] >= b_start and e['ns'] <= (b_end or monotonic_ns())]
        self.check(bool(sweep_during), '存在与 B 慢读时间窗重叠的回收轮次事件',
                   f'sweeps={len([e for e in events if e.get("kind")=="sweep"])}')

        self.rounds['round1_slow_dual'] = {
            'payload_bytes': len(SLOW), 'a_prefix': A_PREFIX,
            'terminal_results': [e['result'] for e in term],
            'terminal_count': len(term), 'sweep_events': len(
                [e for e in events if e.get('kind') == 'sweep']),
            'edition_paced': e_paced, 'edition_fast': e_fast,
            'reclamation': reap_mode,
        }

    # -- 第二轮：响应头前可控 I/O 失败 + 正常对照 -------------------------------- #

    def round_preheader_fault(self):
        print('\n=== 第二轮 preheader_fault：响应头前可控 I/O 失败与正常对照 ===',
              flush=True)
        watch = Watch(self)
        p4 = self.policy(chunk_bytes=4096, pause_ms=12, reap_every_ms=10000,
                         reap_items=8)

        fault = self.make_slot('r008-fault', FAULT)
        tf = self.ticket('r008-fault')
        ok = self.make_slot('r008-ok', SMALL)
        to = self.ticket('r008-ok')
        peer = self.make_slot('r008-r2-peer', PEER2)
        tp = self.ticket('r008-r2-peer')
        drop = self.make_slot('r008-r2-drop', SMALL)
        self.retire(drop)

        hp = self.read_handle(tp, name='R2-healthy-peer')
        self.check(hp.status == 200, '并发健康读（对照负载）入场 200')
        hp.start_drain()
        self.check(hp.wait_bytes(4096), '健康 peer 读已在途')

        # 武装一次可控的“响应头建立前开读 I/O 失败”。
        self.server.arm_open_fault(fault['id'])
        hf = self.read_handle(tf, name='R2-preheader-fault')
        body = drain_all(hf)
        self.check(hf.status == 503, '故障在响应头建立前失败，HTTP 层维持 503',
                   f'status={hf.status}')
        try:
            err = json.loads(body.decode('utf-8'))
        except Exception:
            err = {}
        self.check(err.get('error') == 'volume_error', '503 体为既有 volume_error 契约',
                   body[:120].decode('utf-8', 'replace'))
        self.check(hf.lease is None and 'x-cinder-digest' not in hf.headers,
                   '失败响应没有任何 X-Cinder-* 读流头（头尚未建立）')
        hf.close()

        ev_setup = watch.wait_for(
            lambda e: e.get('kind') == 'read_left' and e.get('id') == fault['id']
            and e.get('result') == 'setup_failed', timeout=8)
        self.check(ev_setup is not None, '故障尝试经统一契约落 setup_failed 终止记录',
                   json.dumps(ev_setup, ensure_ascii=False))
        if ev_setup:
            self.check(ev_setup['sent'] == 0 and ev_setup.get('phase') == 'open'
                       and ev_setup.get('ticket') == tf['ticket'],
                       'setup_failed 记录：0 字节、open 阶段、绑定本票',
                       json.dumps(ev_setup, ensure_ascii=False))
        ev_disk = watch.wait_for(
            lambda e: e.get('kind') == 'disk_error' and e.get('operation') == 'GET',
            timeout=5)
        self.check(ev_disk is not None, 'HTTP 层另留一条 disk_error 运维事件')
        self.check(not self.server.fault_arm_present(), '故障武装一次性撤防')

        st = self.status()
        fslot = slot_of(st, fault['id'])
        self.check(st['active_reads'] == 1 and fslot is not None and fslot['readers'] == 0,
                   '失败尝试已归还自己的读名额：仅剩健康 peer 的 1 个在途，故障槽引用为 0',
                   f"active_reads={st['active_reads']} fault_readers={fslot and fslot['readers']}")

        # 同一槽、同一票的正常完成对照（故障是一次性、可控的）。
        hok = self.read_handle(tf, name='R2-fault-control-ok')
        self.check(hok.status == 200 and bool(hok.lease), '撤防后同票对照读入场 200')
        body_ok = drain_all(hok)
        ev_ok = self.lease_event(watch, hok)
        hok.close()
        self.check(body_ok == FAULT and ev_ok is not None
                   and ev_ok['result'] == 'complete' and ev_ok['sent'] == len(FAULT),
                   '同一故障槽随即正常读完 65536 字节（正常完成对照）',
                   f'len={len(body_ok)} result={ev_ok and ev_ok.get("result")}')
        body_ok2 = self.c.pull(to)
        self.check(body_ok2 == SMALL, '另一对照槽 r008-ok 读取正常')

        # 回收动作与在途健康读交错：只删已撤名的 drop。
        rr = self.reap()
        self.check(drop['id'] in rr['removed']
                   and fault['id'] not in rr['removed']
                   and peer['id'] not in rr['removed'],
                   '交错回收只删除撤名件，不碰可见/在途槽',
                   f"removed={rr['removed']}")

        hp.wait_done()
        self.check(hp.error is None and bytes(hp.buf) == PEER2,
                   '故障轮中的健康 peer 仍读完 131072 字节',
                   f'len={len(hp.buf)} error={hp.error}')
        ev_peer = self.lease_event(watch, hp)
        self.check(ev_peer is not None and ev_peer['result'] == 'complete',
                   '健康 peer 终止记录为 complete')
        hp.close()

        # 清理本轮三个已用槽：关票后手动回收，核对占额。
        for token in (tf, to, tp):
            self.close_ticket(token)
        self.retire(fault)
        self.retire(ok)
        self.retire(peer)
        charged_before = self.status()['charged_bytes']
        rr2 = self.reap()
        expected_removed = {fault['id'], ok['id'], peer['id']}
        self.check(set(rr2['removed']) == expected_removed,
                   '第二轮收尾回收删除三个已失引用槽', f"removed={rr2['removed']}")
        expected_delta = len(FAULT) + len(SMALL) + len(PEER2)
        self.check(rr2['charged_bytes'] == charged_before - expected_delta,
                   '第二轮回收占额精确归还',
                   f'before={charged_before} after={rr2["charged_bytes"]} delta={expected_delta}')

        n2_payload = bytes(range(256)) * 8
        n2 = self.make_slot('r008-r2-next', n2_payload)
        n2t = self.ticket('r008-r2-next')
        hn2 = self.read_handle(n2t, name='R2-next')
        self.check(hn2.status == 200 and drain_all(hn2) == n2_payload,
                   '第二轮后续开槽 r008-r2-next 读写回环正确')
        hn2.close()
        self.kept_reads.append((n2t, n2_payload, 'r2-next'))

        events = watch.drain()
        setup_records = [e for e in events if e.get('kind') == 'read_left'
                         and e.get('result') == 'setup_failed']
        self.check(len(setup_records) == 1, '第二轮 setup_failed 终止记录恰好一条',
                   f'count={len(setup_records)}')
        self.rounds['round2_preheader_fault'] = {
            'fault_status': hf.status, 'setup_records': len(setup_records),
            'control_bytes': len(body_ok), 'peer_bytes': len(PEER2),
            'reap_removed': rr2['removed'], 'edition': p4['edition'],
        }

    # -- 第三轮：中止隔离 + 有界日常回收 + 其他槽写读 --------------------------- #

    def round_abort_isolation(self):
        print('\n=== 第三轮 abort_isolation：一中止两完成 / 有界回收 / 他槽续写 ===',
              flush=True)
        watch = Watch(self)
        # 刻意放慢第三轮节拍：区间读（100000B）也要约 1s、全窗读约 2.5s，
        # 保证 X 中止后的名额快照取到 Y/Z 仍在途的确定状态；回收节拍仍为
        # 100ms 且每轮一件，用于有界日常回收交错。
        p6 = self.policy(chunk_bytes=4096, pause_ms=40, reap_every_ms=100,
                         reap_items=1)
        multi = self.make_slot('r008-multi', SLOW)
        tm = self.ticket('r008-multi')
        decoys = [self.make_slot(f'r008-m3-{tag}', SMALL) for tag in ('a', 'b', 'c')]
        for d in decoys:
            self.retire(d)

        hy = self.read_handle(tm, '?start=100000&end=200000', name='R3-range')
        self.check(hy.status == 200, '区间读 Y 入场 200')
        hy.start_drain()
        hz = self.read_handle(tm, name='R3-full-z')
        self.check(hz.status == 200, '全窗读 Z 入场 200')
        hz.start_drain()
        self.check(hy.wait_bytes(4096) and hz.wait_bytes(4096), 'Y/Z 均已在途收字节')

        hx = self.read_handle(tm, name='R3-abort-x')
        self.check(hx.status == 200, '中止连接 X 入场 200')
        px = hx.read_prefix(X_PREFIX)
        self.check(px == SLOW[:X_PREFIX], 'X 中止前缀正确')
        hx.close()
        ev_x = self.lease_event(watch, hx)
        self.check(ev_x is not None and ev_x['result'] == 'peer_closed'
                   and ev_x['sent'] >= X_PREFIX,
                   'X 唯一终止记录 peer_closed 且只含本连接已发字节',
                   json.dumps(ev_x, ensure_ascii=False))

        st = self.status()
        ms = slot_of(st, multi['id'])
        self.check(st['active_reads'] == 2 and ms['readers'] == 2,
                   'X 离场后名额精确回到 2：Y/Z 各自的槽位未被牵连',
                   f"active={st['active_reads']} readers={ms and ms['readers']}")

        self.retire(multi)
        self.close_ticket(tm)

        # 另一槽在读流交错期间完成两段写入与封存。
        write_payload = bytes(range(256)) * 32  # 8192
        wslot = self.c.draft('r008-r3-write', len(write_payload))
        self.c.put(wslot, write_payload[:4096], 0)
        self.c.put(wslot, write_payload[4096:], 4096)
        wsealed = self.c.post(f"drafts/{wslot['id']}/seal")
        self.check(wsealed['sha256'] == sha256(write_payload),
                   '交错期间另一槽两段追加并封存成功，摘要一致')

        # reap_items=1 的日常回收：每轮至多删一件，等待三件撤名件被后台清空，
        # 并记录与在途读的时间重叠。
        poll_active = []
        deadline = monotonic() + 6.0
        gone = set()
        while monotonic() < deadline and len(gone) < 3:
            st = self.status()
            poll_active.append(st['active_reads'])
            for d in decoys:
                if slot_of(st, d['id']) is None:
                    gone.add(d['id'])
            watch.pump()
            sleep(0.02)
        self.check(len(gone) == 3, '有界日常回收逐件删除三个撤名件',
                   f'gone={len(gone)}')
        self.check(max(poll_active) >= 1, '逐件回收期间读流仍在途',
                   f'active 采样峰值={max(poll_active)}')
        bounded_sweeps = [e for e in watch.events if e.get('kind') == 'sweep'
                          and len(e.get('removed', [])) == 1]
        self.check(len(bounded_sweeps) >= 2, '事件中可见每轮一件的有界回收记录',
                   f'bounded sweeps={len(bounded_sweeps)}')
        overlap_sweep = [e for e in bounded_sweeps
                         if hy.start_ns <= e['ns'] <= (hy.end_ns or monotonic_ns())
                         or hz.start_ns <= e['ns'] <= (hz.end_ns or monotonic_ns())]
        self.check(bool(overlap_sweep), '至少一次有界回收与 Y/Z 读流时间窗重叠')

        # 三件撤名件已由有界日常回收清空：立刻把节拍拉长，避免收尾时
        # 日常线程在“流刚结束、检查未完成”的窗口里抢先删除主槽造成竞态。
        self.policy(chunk_bytes=4096, pause_ms=12, reap_every_ms=10000, reap_items=8)

        hy.wait_done()
        hz.wait_done()
        self.check(hy.error is None and bytes(hy.buf) == SLOW[100000:200000],
                   'Y 区间读精确返回 [100000,200000) 的 100000 字节',
                   f'len={len(hy.buf)} error={hy.error}')
        self.check(hz.error is None and bytes(hz.buf) == SLOW,
                   'Z 全窗读完整返回 257024 字节', f'len={len(hz.buf)} error={hz.error}')
        ev_y = self.lease_event(watch, hy)
        ev_z = self.lease_event(watch, hz)
        self.check(ev_y is not None and ev_y['result'] == 'complete'
                   and ev_y['sent'] == 100000, 'Y 终止记录 complete/sent=100000')
        self.check(ev_z is not None and ev_z['result'] == 'complete'
                   and ev_z['sent'] == 257024, 'Z 终止记录 complete/sent=257024')
        hy.close()
        hz.close()
        hx.close()

        wt = self.ticket('r008-r3-write')
        wback = self.c.pull(wt)
        self.check(wback == write_payload, '第三轮另一槽写入的 8192 字节可原样读回')

        st_zero = self.wait_status(
            lambda s: read_quota_zero(s, multi['id']),
            timeout=8, label='R3 读流归零')
        self.check(st_zero['active_reads'] == 0, '第三轮结束在途名额归零')

        reap_mode_r3 = self.confirm_slot_reaped(watch, multi, len(SLOW), '第三轮主槽')

        n3_payload = bytes(range(256)) * 4
        n3 = self.make_slot('r008-r3-next', n3_payload)
        n3t = self.ticket('r008-r3-next')
        hn3 = self.read_handle(n3t, name='R3-next')
        self.check(hn3.status == 200 and drain_all(hn3) == n3_payload,
                   '第三轮后续开槽 r008-r3-next 读写回环正确')
        hn3.close()
        self.kept_reads.append((n3t, n3_payload, 'r3-next'))
        self.kept_reads.append((wt, write_payload, 'r3-write'))

        events = watch.drain()
        term = [e for e in events if e.get('kind') == 'read_left'
                and e.get('ticket') == tm['ticket']]
        self.check(len(term) == 3
                   and [e['result'] for e in term].count('peer_closed') == 1
                   and [e['result'] for e in term].count('complete') == 2,
                   '第三轮同票三条连接结局恰为 1 中止 + 2 完成，各一条记录',
                   json.dumps([(e.get('stream'), e['result'], e['sent']) for e in term],
                              ensure_ascii=False))
        self.rounds['round3_abort_isolation'] = {
            'prefix_aborted': X_PREFIX, 'range_bytes': 100000,
            'full_bytes': len(SLOW), 'bounded_sweeps': len(bounded_sweeps),
            'decoy_removed': sorted(gone), 'write_bytes': len(write_payload),
            'terminal_results': [e['result'] for e in term],
            'reclamation': reap_mode_r3,
        }

    # -- 第四轮：200ms 手动回收 + p95 采样 + 他槽继续 --------------------------- #

    def round_final_timing(self):
        print('\n=== 第四轮 final_timing：离场 200ms 内回收 / process p95 / 他槽继续 ===',
              flush=True)
        watch = Watch(self)
        p8 = self.policy(chunk_bytes=4096, pause_ms=12, reap_every_ms=10000,
                         reap_items=8)

        steady_payload = STEADY
        steady = self.make_slot('r008-steady', steady_payload)
        ts = self.ticket('r008-steady')

        final = self.make_slot('r008-final', FINAL)
        t4 = self.ticket('r008-final')
        self.retire(final)

        hf = self.read_handle(t4, name='R4-final')
        self.check(hf.status == 200, '最终计时读入场 200')
        final_bytes = drain_all(hf)
        self.check(final_bytes == FINAL, '最终读完整收到 123456 字节',
                   f'len={len(final_bytes)}')

        # 最后一个读连接离场，随后只做：观察结算 -> 关票 -> 一次手动回收。
        t_leave = monotonic_ns()
        hf.close()
        st = self.wait_status(
            lambda s: s['active_reads'] == 0 and (f := slot_of(s, final['id'])) is not None
            and f['readers'] == 0,
            timeout=5, label='最终连接离场结算')
        t_settled = monotonic_ns()
        charged_before = st['charged_bytes']
        self.close_ticket(t4)
        t_ticket_closed = monotonic_ns()

        t_reap0 = monotonic_ns()
        rr = self.reap()
        t_reap1 = monotonic_ns()
        leave_to_reap_ms = (t_reap1 - t_leave) / 1_000_000
        settle_ms = (t_settled - t_leave) / 1_000_000
        ticket_close_ms = (t_ticket_closed - t_settled) / 1_000_000
        reap_call_ms = (t_reap1 - t_reap0) / 1_000_000

        self.check(leave_to_reap_ms <= REAP_DEADLINE_MS,
                   f'最后连接离场后 {leave_to_reap_ms:.1f}ms 内完成一次手动回收（≤{REAP_DEADLINE_MS}ms）',
                   f'settle={settle_ms:.1f}ms ticket_close={ticket_close_ms:.1f}ms reap={reap_call_ms:.1f}ms')
        self.check(rr['removed'] == [final['id']],
                   '这一次手动回收正是最终槽（活动引用与票据均已消失）',
                   f"removed={rr['removed']}")
        self.check(rr['charged_bytes'] == charged_before - len(FINAL),
                   '手动回收确认 123456 字节在途/声明占额归还',
                   f'before={charged_before} after={rr["charged_bytes"]}')
        self.check(not self.server.file_exists(final['id']), '最终槽文件已删除')
        ev_final = self.lease_event(watch, hf, timeout=5)
        self.check(ev_final is not None and ev_final['result'] == 'complete'
                   and ev_final['sent'] == len(FINAL),
                   '最终读的唯一终止记录为 complete/123456')

        # 进程采样 p95：在另一槽慢读 + 并发写入的负荷下连续采样。
        sample_writer = self.c.draft('r008-sample-write', 4096)
        hsteady = self.read_handle(ts, name='R4-steady-load')
        self.check(hsteady.status == 200, '采样负荷中的他槽慢读入场 200')
        hsteady.start_drain()
        self.check(hsteady.wait_bytes(4096), '他槽慢读在途，与采样并发')

        writer_error = []

        def writer():
            try:
                payload = bytes(range(256)) * 16  # 4096
                self.c.put(sample_writer, payload, 0)
                sealed = self.c.post(f"drafts/{sample_writer['id']}/seal")
                writer_error.append(sealed['sha256'])
            except Exception as exc:  # noqa: BLE001
                writer_error.append(f'{type(exc).__name__}: {exc}')

        wt_thread = threading.Thread(target=writer, name='r008-sample-writer', daemon=True)
        wt_thread.start()

        latencies_ms = []
        pid_seen = set()
        for _ in range(PROCESS_SAMPLES):
            t0 = monotonic_ns()
            sample = self.c.get('process')
            t1 = monotonic_ns()
            latencies_ms.append((t1 - t0) / 1_000_000)
            pid_seen.add(sample['pid'])
        wt_thread.join(10)
        hsteady.wait_done()

        latencies_ms.sort()
        rank = math.ceil(0.95 * len(latencies_ms))
        p95 = latencies_ms[rank - 1]
        p50 = latencies_ms[len(latencies_ms) // 2]
        pmax = latencies_ms[-1]
        self.check(p95 <= PROCESS_P95_LIMIT_MS,
                   f'/cw/process 采样 p95={p95:.2f}ms ≤ {PROCESS_P95_LIMIT_MS}ms '
                   f'(p50={p50:.2f} max={pmax:.2f} n={len(latencies_ms)})')
        self.check(pid_seen == {self.server.pid} == {self.c.get('process')['pid']},
                   '全部进程采样来自同一 PID（同一实例）', str(pid_seen))

        self.check(hsteady.error is None and bytes(hsteady.buf) == steady_payload,
                   '采样负荷下其他槽的 131072 字节慢读仍完整交付',
                   f'len={len(hsteady.buf)} error={hsteady.error}')
        ev_steady = self.lease_event(watch, hsteady)
        self.check(ev_steady is not None and ev_steady['result'] == 'complete',
                   '负荷下他槽慢读终止记录 complete')
        hsteady.close()

        self.check(len(writer_error) == 1 and writer_error[0] == sha256(bytes(range(256)) * 16),
                   '采样并发期间另一槽写入并封存成功，摘要一致', str(writer_error))
        sw_ticket = self.ticket('r008-sample-write')
        sw_back = self.c.pull(sw_ticket)
        self.check(sw_back == bytes(range(256)) * 16, '并发写入的槽随后可原样读回')
        self.kept_reads.append((sw_ticket, bytes(range(256)) * 16, 'sample-write'))

        self.rounds['round4_final_timing'] = {
            'final_bytes': len(FINAL),
            'leave_to_reap_ms': round(leave_to_reap_ms, 3),
            'settle_ms': round(settle_ms, 3),
            'ticket_close_ms': round(ticket_close_ms, 3),
            'reap_call_ms': round(reap_call_ms, 3),
            'process_latency_ms': {'n': len(latencies_ms), 'p50': round(p50, 3),
                                   'p95': round(p95, 3), 'max': round(pmax, 3)},
            'steady_bytes': len(STEADY),
        }

    # -- 全局收尾与同一实例核对 -------------------------------------------------- #

    def final_audit(self):
        print('\n=== 全局核对：同一实例 / 账面守恒 / 保留槽复读 / 末尾开槽 ===', flush=True)
        st = self.status()
        self.check(st['instance'] == self.server.instance, '状态实例 ID 与启动实例一致')
        proc = self.c.get('process')
        self.check(proc['pid'] == self.server.pid, '进程 PID 全程未变（Linux 同一实例）')

        for token, payload, label in self.kept_reads:
            got = self.c.pull(token)
            self.check(got == payload, f'保留槽 {label} 收尾仍可完整读取',
                       f'len={len(got) if isinstance(got, bytes) else got}')

        last_payload = bytes(512)
        last = self.make_slot('r008-final-open', last_payload)
        last_t = self.ticket('r008-final-open')
        h2 = self.read_handle(last_t, name='final-open-verify')
        body = drain_all(h2)
        h2.close()
        self.check(h2.status == 200 and body == last_payload and last['size'] == 512,
                   '四轮结束后后续开槽仍被接纳且读写正确（512 全零字节）')

        # 收尾读也走同一归还契约：等最后一个工作线程结算后再核名额与账面。
        st = self.wait_status(lambda s: s['active_reads'] == 0,
                              timeout=8, label='全局读流全部结算')
        self.check(st['active_reads'] == 0, '收尾时全局在途读名额为 0')
        sum_sizes = sum(s['size'] for s in st['slots'])
        self.check(st['charged_bytes'] == sum_sizes,
                   '账面保留量等于全部在册槽声明长度之和（含可见与任何残留）',
                   f"charged={st['charged_bytes']} slots_sum={sum_sizes}")

    def run(self):
        print(f'[r008] 启动同一炭槽实例 port={self.server.port} '
              f'instance={self.server.instance[:8]} pid={self.server.pid}', flush=True)
        for name, fn in (
            ('round1_slow_dual', self.round_slow_dual),
            ('round2_preheader_fault', self.round_preheader_fault),
            ('round3_abort_isolation', self.round_abort_isolation),
            ('round4_final_timing', self.round_final_timing),
        ):
            try:
                fn()
            except Exception:
                self.failures.append(f'{name} 抛异常:\n{traceback.format_exc()}')
                print(f'    [ERROR] {name} 场景异常：\n{traceback.format_exc()}', flush=True)
        try:
            self.final_audit()
        except Exception:
            self.failures.append('final_audit 抛异常:\n' + traceback.format_exc())
            print(traceback.format_exc(), flush=True)

        passed = sum(1 for ok, _ in self.checks if ok)
        report = {
            'scenario': 'r008-read-lifecycle',
            'ok': not self.failures,
            'checks': {'passed': passed, 'failed': len(self.checks) - passed,
                       'total': len(self.checks)},
            'thresholds': {'reap_within_ms': REAP_DEADLINE_MS,
                           'process_p95_limit_ms': PROCESS_P95_LIMIT_MS},
            'rounds': self.rounds,
            'failures': self.failures,
        }
        print('\nR008_REPORT ' + json.dumps(report, ensure_ascii=False, indent=2), flush=True)
        return report


def main():
    replay = None
    keep_root = False
    try:
        replay = Replay()
        report = replay.run()
        keep_root = not report['ok']
        sys.exit(0 if report['ok'] else 1)
    finally:
        if replay is not None:
            replay.server.close(keep=keep_root)


if __name__ == '__main__':
    main()
