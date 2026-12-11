#!/usr/bin/env python3
"""r010 值守实测台：炭槽 8 KiB 接纳决策的构造与计时。

对每个限额组 L in (12288, 16384)：
  * 自启一个同 PID 的 cinderwell 实例（独立暂存根、端口 0）；
  * 全程运行 /cw/process 采样线程（记录每次请求延迟，算 p95）与
    持续短读线程（对固定探针槽做 32B 窗口读并逐字节核对）；
  * 事件轮询线程按游标连续消费 /cw/events，保留试验切片；
  * 构造两轮表面相近（charged 相同、retired/slots/active_reads 计数相同、
    disk_free 同卷、8KiB 回执同为 429 space_limit）但释放序不同的看板：
      A 轮：大块“票已关、读流仍在途”槽 F_A=64KiB（服务端节拍约 600ms）挡道；
      B 轮：在途槽 F_B=12KiB（节拍约 80ms），其余字节分布在可还票/可撤稿/
            无票待回收槽，先释放其余部分再等短读收尾；
  * 每个策略在全新同构看板上计时：reap_only / ticket_only / release /
    borrow（最小抬限到 charged+8192）/ borrow_small（只抬到 L+8192）/
    borrow_boundary（cap=charged+8192-1，边界反证）；
  * 紧凑边界板 M 给出“单靠一轮回收即可接纳”“只还票不释放”“借 4KiB/8KiB”
    的阈值证据；
  * 旧读边界核对：活票旧窗口逐字节比对、在途流全量 SHA-256、关闭后新读 404、
    回收后身份文件消失、/cw/status 槽位消失。

输出：out/trials.jsonl（逐试验）、out/results.json（汇总）、
      out/sampler-<tag>.jsonl、out/traffic-<tag>.json、out/server-<tag>.log。
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import statistics
import subprocess
import sys
import threading
import time
import uuid
from http.client import HTTPConnection
from pathlib import Path
from time import perf_counter_ns

REPO = Path('/workspace')
HERE = Path(__file__).resolve().parent
OUT = HERE / 'out'
RUN_ID = time.strftime('%Y%m%d-%H%M%S')
WORK = Path('/tmp') / f'r010-duty-{RUN_ID}'

TARGET = 8192
TRAFFIC_SIZE = 256
BUILD_LIMIT = 1 << 20  # 1 MiB：建板阶段的宽松代次，决策前再收紧到 L
TICKET_TTL = 60000

# 主对照两轮：四种类别齐全，且 A/B 在同组内 charged 完全相等（81920）。
PROFILES = {
    # A：F 为 64KiB 长节拍在途读（chunk=4096,pause=40 -> 15 次停顿 ≈ 600ms），
    #     且 F 的字节是恢复 8KiB 的边际必需 -> 释放路径越过 250ms。
    'A': {'f': 65536, 'h': 8192, 'n': 4096, 'd': 4096, 'dw': 1024, 'align': 0.100},
    # B：F 为 12KiB 短节拍在途读（2 次停顿 ≈ 80ms），大头在 H(活票)/N(无票)/D(草稿)，
    #     先还票+撤稿+一轮回收释放 73728，再等短读收尾 -> 全程 <250ms。
    'B': {'f': 12288, 'h': 32768, 'n': 20480, 'd': 16384, 'dw': 4096, 'align': 0.000},
}
# 紧凑边界板：账面接近限额，用于单个动作充分性与抬限阈值。
MINI = {
    12288: {'n': 8192, 'h': 1024, 'd': 1024, 'dw': 256},
    16384: {'n': 8192, 'h': 2048, 'd': 2048, 'dw': 512},
}

DECISION_VALUES = {'max_reads': 12, 'chunk_bytes': 4096, 'pause_ms': 0,
                   'reap_every_ms': 10000, 'reap_items': 8}
BUILD_VALUES = dict(DECISION_VALUES, limit_bytes=BUILD_LIMIT)
PACE_VALUES = dict(BUILD_VALUES, pause_ms=40)


def payload(size: int) -> bytes:
    pat = bytes(range(256))
    return (pat * ((size + 255) // 256))[:size]


def ms(ns: int) -> float:
    return round(ns / 1_000_000, 3)


# ---------------------------------------------------------------- HTTP 客户端

class Api:
    def __init__(self, port: int, tag: str):
        self.port = port
        self.tag = tag

    def request(self, method: str, path: str, body=None, timeout: float = 8.0):
        t0 = perf_counter_ns()
        conn = HTTPConnection('127.0.0.1', self.port, timeout=timeout)
        try:
            data = None
            headers = {}
            if body is not None:
                data = json.dumps(body).encode() if isinstance(body, (dict, list)) else body
                headers['Content-Type'] = 'application/json'
            conn.request(method, '/cw/' + path, body=data, headers=headers)
            resp = conn.getresponse()
            raw = resp.read()
            dt_ms = ms(perf_counter_ns() - t0)
            return resp.status, dict(resp.getheaders()), raw, dt_ms
        finally:
            conn.close()

    def json(self, method: str, path: str, body=None):
        st, _h, raw, dt = self.request(method, path, body)
        try:
            obj = json.loads(raw.decode('utf-8'))
        except Exception:
            obj = {'_raw': raw.decode('latin1', 'replace')}
        return st, obj, dt

    def must(self, method, path, body=None, status=200):
        st, obj, dt = self.json(method, path, body)
        if st != status:
            raise RuntimeError(f'{self.tag} {method} {path} -> {st}: {obj} (expected {status})')
        return obj, dt


# ---------------------------------------------------------------- 后台观察线程

class Sampler(threading.Thread):
    """持续 GET /cw/process；逐条记录客户端请求延迟与 disk_free/pid。"""

    def __init__(self, api: Api):
        super().__init__(name='cw-sampler', daemon=True)
        self.api = api
        self.stop_evt = threading.Event()
        self.rows = []
        self.errors = 0
        self.pid = None
        self.pid_changed = False
        self.disk_free_series = []

    def run(self):
        t_start = time.monotonic()
        while not self.stop_evt.is_set():
            t0 = perf_counter_ns()
            try:
                st, obj, _dt = self.api.json('GET', 'process')
                latency = ms(perf_counter_ns() - t0)  # 含建连+请求+读体+JSON
                if st == 200:
                    self.rows.append({'ms': latency, 't_s': round(time.monotonic() - t_start, 3),
                                      'disk_free': obj.get('disk_free'),
                                      'pid': obj.get('pid'),
                                      'rchar': (obj.get('proc') or {}).get('io', {}).get('rchar')})
                    self.disk_free_series.append(obj.get('disk_free'))
                    if self.pid is None:
                        self.pid = obj.get('pid')
                    elif obj.get('pid') != self.pid:
                        self.pid_changed = True
                else:
                    self.errors += 1
            except Exception:
                self.errors += 1
            self.stop_evt.wait(0.020)

    def stop(self):
        self.stop_evt.set()
        self.join(timeout=3)

    def stats(self):
        lat = sorted(r['ms'] for r in self.rows)
        n = len(lat)

        def pct(q):
            if not lat:
                return None
            idx = min(n - 1, max(0, int(__import__('math').ceil(q * n)) - 1))
            return round(lat[idx], 3)

        return {'samples': n, 'errors': self.errors, 'pid': self.pid,
                'pid_changed': self.pid_changed,
                'min_ms': round(lat[0], 3) if lat else None,
                'p50_ms': pct(0.50), 'p95_ms': pct(0.95), 'p99_ms': pct(0.99),
                'max_ms': round(lat[-1], 3) if lat else None,
                'disk_free_min': min(x for x in self.disk_free_series if x is not None),
                'disk_free_max': max(x for x in self.disk_free_series if x is not None)}


class Traffic(threading.Thread):
    """持续短读：对固定 256B 探针槽做 32B 半开窗，逐字节核对，定期换票。"""

    def __init__(self, api: Api):
        super().__init__(name='cw-traffic', daemon=True)
        self.api = api
        self.stop_evt = threading.Event()
        self.records = []
        self.token = None
        self.slot_id = None
        self.failures = []

    def setup(self):
        slot = self.api.must('POST', 'slots', {'name': 'traffic-probe', 'size': TRAFFIC_SIZE}, 201)[0]
        self.slot_id = slot['id']
        self.api.must('PUT', f"drafts/{slot['id']}?offset=0", payload(TRAFFIC_SIZE))
        self.api.must('POST', f"drafts/{slot['id']}/seal")
        tok = self.api.must('POST', 'slots/traffic-probe/ticket', {'ttl_ms': TICKET_TTL}, 201)[0]
        self.token = tok['ticket']

    def _renew(self):
        tok = self.api.must('POST', 'slots/traffic-probe/ticket', {'ttl_ms': TICKET_TTL}, 201)[0]
        self.token = tok['ticket']

    def run(self):
        i = 0
        last_renew = time.monotonic()
        while not self.stop_evt.is_set():
            if time.monotonic() - last_renew > 15:
                try:
                    self._renew()
                    last_renew = time.monotonic()
                except Exception as exc:
                    self.failures.append(f'renew:{exc!r}')
            start = (i * 37) % (TRAFFIC_SIZE - 32)
            end = start + 32
            t0 = perf_counter_ns()
            try:
                st, _h, raw, _dt = self.api.request(
                    'GET', f'read/{self.token}?start={start}&end={end}')
                latency = ms(perf_counter_ns() - t0)
                ok = (st == 200 and raw == payload(TRAFFIC_SIZE)[start:end])
                self.records.append({'i': i, 'status': st, 'ms': latency, 'ok': ok})
                if not ok:
                    self.failures.append(f'read i={i} st={st} len={len(raw)}')
            except Exception as exc:
                self.failures.append(f'read i={i}:{exc!r}')
            i += 1
            self.stop_evt.wait(0.025)

    def stop(self):
        self.stop_evt.set()
        self.join(timeout=3)

    def stats(self):
        ok = [r for r in self.records if r['ok']]
        lat = sorted(r['ms'] for r in self.records)
        n = len(lat)
        return {'reads': len(self.records), 'verified_ok': len(ok),
                'failures': self.failures[:10], 'failure_count': len(self.failures),
                'p95_ms': round(lat[min(n - 1, int(n * 0.95))], 3) if lat else None,
                'max_ms': round(lat[-1], 3) if lat else None}


class EventPoller(threading.Thread):
    """按游标连续拉事件页；保留全量带客户端到达时间的事件供试验切片。"""

    INTEREST = {'draft_opened', 'append_committed', 'slot_sealed', 'ticket_issued',
                'ticket_closed', 'slot_retired', 'draft_aborted', 'draft_failed',
                'sweep', 'refusal', 'read_entered', 'read_left', 'ticket_expired',
                'policy_published', 'policy_restored'}

    def __init__(self, api: Api):
        super().__init__(name='cw-events', daemon=True)
        self.api = api
        self.stop_evt = threading.Event()
        self.events = []
        self.cursor = 0
        self.lock = threading.Lock()
        self.errors = 0

    def run(self):
        while not self.stop_evt.is_set():
            try:
                st, obj, _dt = self.api.json('GET', f'events?after={self.cursor}')
                if st == 200:
                    got = obj.get('events', [])
                    with self.lock:
                        for e in got:
                            self.events.append(e)
                        self.cursor = obj.get('latest', self.cursor)
                else:
                    self.errors += 1
            except Exception:
                self.errors += 1
            self.stop_evt.wait(0.003)

    def stop(self):
        self.stop_evt.set()
        self.join(timeout=3)

    def mark(self):
        with self.lock:
            return self.cursor

    def slice(self, after_seq: int, before_seq: int):
        with self.lock:
            return [dict(e) for e in self.events if after_seq < e['seq'] <= before_seq]

    def decision_slice(self, after_seq: int, before_seq: int):
        evs = self.slice(after_seq, before_seq)
        out = []
        read_events = 0
        flight_left = None
        for e in evs:
            if e['kind'] in ('read_entered', 'read_left'):
                read_events += 1
                if e['kind'] == 'read_left' and e.get('result') == 'complete':
                    flight_left = e
            else:
                out.append(e)
        return {'decision_events': out, 'read_event_count': read_events,
                'last_read_left': flight_left}


def flight_thread(api_port: int, token: str, size: int, holder: dict):
    """在独立线程里完整拉取一个在途读流；服务端按入场代次节拍发送。"""
    t0 = perf_counter_ns()
    conn = HTTPConnection('127.0.0.1', api_port, timeout=15)
    try:
        conn.request('GET', f'/cw/read/{token}?start=0&end={size}')
        resp = conn.getresponse()
        holder['status'] = resp.status
        holder['edition'] = int(resp.getheader('X-Cinder-Edition') or 0)
        holder['slot_id'] = resp.getheader('X-Cinder-Slot')
        holder['digest_header'] = resp.getheader('X-Cinder-Digest')
        buf = b''
        while len(buf) < size:
            piece = resp.read(min(65536, size - len(buf)))
            if not piece:
                break
            buf += piece
        holder['bytes'] = len(buf)
        holder['sha256'] = hashlib.sha256(buf).hexdigest()
        holder['payload_sha256'] = hashlib.sha256(payload(size)).hexdigest()
        holder['client_ms'] = ms(perf_counter_ns() - t0)
        holder['complete'] = (resp.status == 200 and len(buf) == size
                              and holder['sha256'] == holder['payload_sha256'])
    except Exception as exc:
        holder['error'] = repr(exc)
        holder['complete'] = False
    finally:
        conn.close()
        holder['done'] = True


# ---------------------------------------------------------------- 服务进程

class Server:
    def __init__(self, tag: str, root: Path):
        self.tag = tag
        root.mkdir(parents=True, exist_ok=True)
        self.log_path = OUT / f'server-{tag}.log'
        self.logf = open(self.log_path, 'wb')
        env = dict(os.environ, PYTHONDONTWRITEBYTECODE='1', PYTHONPATH=str(REPO))
        self.proc = subprocess.Popen(
            [sys.executable, '-m', 'cinderwell', '--root', str(root), '--port', '0'],
            cwd=str(REPO), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=env)
        line = self.proc.stdout.readline()
        info = json.loads(line.decode())
        self.port = info['port']
        self.instance = info['instance']
        self.root = root
        self.spool_dir = next(root.glob('cw-*'))
        self.api = Api(self.port, tag)

    def stop(self):
        try:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        finally:
            try:
                rest = self.proc.stdout.read()
                if rest:
                    self.logf.write(rest)
            except Exception:
                pass
            self.logf.close()


# ---------------------------------------------------------------- 业务辅助

def get_policy(api: Api):
    return api.must('GET', 'policy')[0]


def set_policy(api: Api, **over):
    cur = get_policy(api)
    vals = dict(cur['values'])
    vals.update(over)
    return api.must('POST', 'policy', {'expected': cur['edition'], 'values': vals})[0]


def make_sealed(api: Api, name: str, size: int):
    slot = api.must('POST', 'slots', {'name': name, 'size': size}, 201)[0]
    st, put_obj, _dt = api.json('PUT', f"drafts/{slot['id']}?offset=0", payload(size))
    if st != 200 or put_obj.get('written') != size:
        raise RuntimeError(f'sealed append failed {name}: {st} {put_obj}')
    sealed = api.must('POST', f"drafts/{slot['id']}/seal")[0]
    return sealed


def status(api: Api):
    return api.must('GET', 'status')[0]


def wait_active_zero(api: Api, deadline_s: float = 3.0):
    until = time.monotonic() + deadline_s
    last = None
    while time.monotonic() < until:
        s = status(api)
        last = s['active_reads']
        if s['active_reads'] == 0:
            return True, s
        time.sleep(0.005)
    return False, status(api)


def cleanup(api: Api, spool_dir: Path, trial_tokens, flight_threads):
    """关闭本试验票据、等在途读收尾、撤销所有草稿、有界回收至仅剩探针槽。"""
    for tok in trial_tokens:
        try:
            api.json('POST', f'read/{tok}/close')
        except Exception:
            pass
    for th in flight_threads:
        th.join(timeout=3.0)
    wait_active_zero(api, 3.0)
    for slot in status(api)['slots']:
        if slot['state'] == 'draft':
            try:
                api.json('POST', f"drafts/{slot['id']}/abort")
            except Exception:
                pass
    set_policy(api, **dict(DECISION_VALUES, limit_bytes=BUILD_LIMIT, reap_items=64))
    final = None
    for _ in range(16):
        sweep = api.must('POST', 'reap')[0]
        final = status(api)
        if final['retired_count'] == 0 and final['charged_bytes'] <= TRAFFIC_SIZE:
            break
        time.sleep(0.02)
    return {'final_charged': final['charged_bytes'], 'retired_count': final['retired_count'],
            'last_sweep_removed': sweep.get('removed', [])}


def fs_state(spool_dir: Path, ids):
    return {sid: (spool_dir / sid).exists() for sid in ids}


# ---------------------------------------------------------------- 试验

TRIAL_LOCK = threading.Lock()


def record_trial(rec: dict, jsonl: Path):
    with TRIAL_LOCK:
        with open(jsonl, 'a', encoding='utf-8') as f:
            f.write(json.dumps(rec, ensure_ascii=False) + '\n')
    print(f"  [{rec['group']}KiB {rec['kind']:>5} {rec['profile'] or '-'} "
          f"r{rec['rep']} {rec['strategy']:<15}] "
          f"admit={rec.get('admitted')} T={rec.get('t_ms')} "
          f"charged0={rec.get('surface', {}).get('charged_bytes')} "
          f"released={rec.get('released_bytes')}")


def run_main_trial(server: Server, poller: EventPoller, L: int, profile: str,
                   strategy: str, rep: int, jsonl: Path):
    api = server.api
    spec = PROFILES[profile]
    uid = uuid.uuid4().hex[:8]
    g = L // 1024
    rec = {'group': g, 'kind': 'main', 'profile': profile, 'strategy': strategy, 'rep': rep,
           'uid': uid, 'started_ns': time.time_ns()}
    tokens = []
    flights = []
    try:
        rec['cleanup_before'] = cleanup(api, server.spool_dir, [], [])
        # 1) 建板（宽松代次）
        set_policy(api, **BUILD_VALUES)
        ha = make_sealed(api, f'ha-{profile}-{uid}', spec['h'])
        ha_tok = api.must('POST', f"slots/{ha['name']}/ticket", {'ttl_ms': TICKET_TTL}, 201)[0]
        tokens.append(ha_tok['ticket'])
        ha_ret = api.must('POST', f"slots/{ha['name']}/retire", {'id': ha['id']})[0]

        fb = make_sealed(api, f'fb-{profile}-{uid}', spec['f'])
        fb_tok = api.must('POST', f"slots/{fb['name']}/ticket", {'ttl_ms': TICKET_TTL}, 201)[0]
        tokens.append(fb_tok['ticket'])
        fb_ret = api.must('POST', f"slots/{fb['name']}/retire", {'id': fb['id']})[0]

        nslot = make_sealed(api, f'n-{profile}-{uid}', spec['n'])
        n_ret = api.must('POST', f"slots/{nslot['name']}/retire", {'id': nslot['id']})[0]

        dslot = api.must('POST', 'slots', {'name': f'd-{profile}-{uid}', 'size': spec['d']}, 201)[0]
        partial = payload(spec['dw'])
        dput = api.must('PUT', f"drafts/{dslot['id']}?offset=0", partial)[0]
        assert dput['written'] == spec['dw']

        # 2) 节拍代次启动长/短在途读，随后关闭该票（新读拒绝、在途继续）
        pace = set_policy(api, **PACE_VALUES)
        holder = {}
        th = threading.Thread(target=flight_thread,
                              args=(server.port, fb_tok['ticket'], spec['f'], holder), daemon=True)
        flights.append(th)
        th.start()
        # 等到 active_reads>=1（读流已入场并持有槽引用/名额/代次）
        entered = False
        dl = time.monotonic() + 2.0
        while time.monotonic() < dl:
            if status(api)['active_reads'] >= 1:
                entered = True
                break
            time.sleep(0.002)
        rec['flight_entered'] = entered
        close_fb = api.must('POST', f"read/{fb_tok['ticket']}/close")[0]
        rec['fb_ticket_closed'] = close_fb

        # 3) 收紧到本组限额（新接纳/新短读用新代；在途读固定节拍代）
        decision = set_policy(api, limit_bytes=L, **{k: v for k, v in DECISION_VALUES.items() if k != 'limit_bytes'})
        rec['decision_edition'] = decision['edition']
        rec['pace_edition'] = pace['edition']
        if spec['align']:
            time.sleep(spec['align'])

        # 4) 决策面公开观察（A/B 表面对照数据）
        st_now = status(api)
        _pst, proc, _ = api.json('GET', 'process')
        _est, page0, _ = api.json('GET', 'events?after=0')
        kinds = [e['kind'] for e in page0.get('events', [])]
        hist = {}
        for k in kinds:
            hist[k] = hist.get(k, 0) + 1
        probe_name = f'probe-{uid}'
        pst, pobj, pdt = api.json('POST', 'slots', {'name': probe_name, 'size': TARGET})
        surface = {
            'charged_bytes': st_now['charged_bytes'],
            'active_reads': st_now['active_reads'],
            'retired_count': st_now['retired_count'],
            'slots': [{'name': s['name'], 'id': s['id'], 'state': s['state'], 'size': s['size'],
                       'written': s['written'], 'tickets': s['tickets'], 'readers': s['readers']}
                      for s in st_now['slots']],
            'disk_free': proc.get('disk_free'),
            'proc_pid': proc.get('pid'),
            'events_page': {'latest': page0.get('latest'), 'first': page0.get('first'),
                            'gap': page0.get('gap'), 'count': len(page0.get('events', [])),
                            'histogram': hist,
                            'tail_kinds': kinds[-12:]},
            'refusal': {'status': pst, 'error': pobj.get('error'), 'code_message': pobj.get('message'),
                        'latency_ms': pdt},
        }
        rec['surface'] = surface

        # 旧读保留边界核对（活票 HA 的两个半开窗 + 摘要头）
        boundary = {}
        for label, a, b in [('head64', 0, min(64, spec['h'])), ('tail32', spec['h'] - 32, spec['h'])]:
            qst, qh, qraw, qdt = api.request('GET', f"read/{ha_tok['ticket']}?start={a}&end={b}")
            boundary[label] = {'status': qst, 'ok': qst == 200 and qraw == payload(spec['h'])[a:b],
                               'bytes': len(qraw), 'edition': qh.get('X-Cinder-Edition'),
                               'digest_match': qh.get('X-Cinder-Digest') == ha['sha256'],
                               'window': qh.get('X-Cinder-Window'), 'ms': qdt}
        rec['ha_boundary'] = boundary
        rec['fs_at_surface'] = fs_state(server.spool_dir, {ha['id'], fb['id'], nslot['id'], dslot['id']})

        # 5) 计时处置
        mark_seq = poller.mark()
        t0 = perf_counter_ns()
        steps = []

        def offset():
            return ms(perf_counter_ns() - t0)

        def step(name, fn):
            r = fn()
            steps.append({'step': name, 'at_ms': offset(), 'result': r})
            return r

        def grant(label):
            gst, gobj, gdt = api.json('POST', 'slots',
                                       {'name': f'grant-{label}-{uid}', 'size': TARGET})
            return {'label': label, 'status': gst, 'error': gobj.get('error'),
                    'latency_ms': gdt, 'at_ms': offset(),
                    'grant_id': gobj.get('id') if gst == 201 else None,
                    'name': gobj.get('name') if gst == 201 else None}

        sweep1 = None
        if strategy == 'reap_only':
            sweep1 = step('reap', lambda: api.must('POST', 'reap')[0])
            g = grant('g1')
        elif strategy == 'ticket_only':
            step('close_ha_ticket', lambda: api.must('POST', f"read/{ha_tok['ticket']}/close")[0])
            g = grant('g1')
        elif strategy == 'release':
            step('abort_draft', lambda: api.must('POST', f"drafts/{dslot['id']}/abort")[0])
            step('close_ha_ticket', lambda: api.must('POST', f"read/{ha_tok['ticket']}/close")[0])
            sweep1 = step('reap1', lambda: api.must('POST', 'reap')[0])
            g = grant('after_reap1')
            if g['status'] != 201:
                # 等在途旧读收尾（保留边界：不中断、不杀流），再做第二轮有界回收
                done = False
                dl = time.monotonic() + 3.0
                while time.monotonic() < dl:
                    if holder.get('done') and status(api)['active_reads'] == 0:
                        done = True
                        break
                    time.sleep(0.005)
                steps.append({'step': 'wait_flight', 'at_ms': offset(),
                              'result': {'flight_done': holder.get('done'), 'active_zero': done,
                                         'wait_timeout': not done}})
                sweep2 = step('reap2', lambda: api.must('POST', 'reap')[0])
                g = grant('after_reap2')
                rec['sweep2'] = sweep2
        elif strategy in ('borrow', 'borrow_small', 'borrow_boundary'):
            c0 = st_now['charged_bytes']
            if strategy == 'borrow':
                cap = c0 + TARGET
            elif strategy == 'borrow_small':
                cap = L + TARGET
            else:
                cap = c0 + TARGET - 1
            pol = step('policy_raise', lambda: set_policy(api, limit_bytes=cap))
            g = grant('after_policy')
            rec['borrow_cap'] = cap
            rec['borrow_over_limit'] = cap - L
            rec['policy_edition_after'] = pol['edition']
        else:
            raise ValueError(strategy)

        t_grant = perf_counter_ns()
        rec['steps'] = steps
        rec['grant'] = g
        rec['admitted'] = (g['status'] == 201)
        rec['t_ms'] = g['at_ms'] if rec['admitted'] else None
        if sweep1 is not None:
            rec['sweep1'] = sweep1
        rec['charged_after_action'] = status(api)['charged_bytes']
        rec['released_net'] = surface['charged_bytes'] - rec['charged_after_action']

        # 直取动作窗口内的服务端事件（响应返回时事件已入 Journal），补轮询游标尾差
        time.sleep(0.02)
        _es2, page_act, _ = api.json('GET', f'events?after={mark_seq}')
        rec['action_events'] = [dict(e) for e in page_act.get('events', [])
                                if e['kind'] != 'read_entered' or True]
        end_seq = poller.mark()
        rec['event_slice'] = poller.decision_slice(mark_seq, end_seq)
        # 在途流核对结果（等待线程收尾）
        for th in flights:
            th.join(timeout=3.0)
        rec['flight'] = {k: v for k, v in holder.items() if k != 'done'}
        # 回收后文件边界（release 路径在 reap2 后；其余策略记录当前 FS）
        rec['fs_after_action'] = fs_state(server.spool_dir, {ha['id'], fb['id'], nslot['id'], dslot['id']})
        # 旧票关闭后新读必须 404（FB 票在建板时已关；HA 票在 release/ticket_only 中关）
        for label, tok in [('fb_closed_ticket', fb_tok['ticket']), ('ha_ticket', ha_tok['ticket'])]:
            qst, qobj, _ = api.json('GET', f'read/{tok}?start=0&end=16')
            rec.setdefault('post_read', {})[label] = {'status': qst, 'error': qobj.get('error')}
    except Exception as exc:
        rec['error'] = repr(exc)
        rec['traceback'] = __import__('traceback').format_exc(limit=3)
        print(f"  !! trial error {rec['group']} {profile} {strategy} r{rep}: {exc!r}")
    finally:
        rec['cleanup_after'] = cleanup(api, server.spool_dir, tokens, flights)
        record_trial(rec, jsonl)
    return rec


def run_mini_trial(server: Server, poller: EventPoller, L: int, strategy: str, jsonl: Path):
    api = server.api
    spec = MINI[L]
    uid = uuid.uuid4().hex[:8]
    g = L // 1024
    rec = {'group': g, 'kind': 'mini', 'profile': 'M', 'strategy': strategy, 'rep': 1, 'uid': uid}
    tokens = []
    try:
        rec['cleanup_before'] = cleanup(api, server.spool_dir, [], [])
        set_policy(api, **BUILD_VALUES)
        nslot = make_sealed(api, f'mn-{uid}', spec['n'])
        api.must('POST', f"slots/{nslot['name']}/retire", {'id': nslot['id']})[0]
        ha = make_sealed(api, f'mh-{uid}', spec['h'])
        ha_tok = api.must('POST', f"slots/{ha['name']}/ticket", {'ttl_ms': TICKET_TTL}, 201)[0]
        tokens.append(ha_tok['ticket'])
        api.must('POST', f"slots/{ha['name']}/retire", {'id': ha['id']})[0]
        dslot = api.must('POST', 'slots', {'name': f'md-{uid}', 'size': spec['d']}, 201)[0]
        api.must('PUT', f"drafts/{dslot['id']}?offset=0", payload(spec['dw']))
        decision = set_policy(api, limit_bytes=L, **{k: v for k, v in DECISION_VALUES.items() if k != 'limit_bytes'})
        rec['decision_edition'] = decision['edition']
        st0 = status(api)
        _p, proc, _ = api.json('GET', 'process')
        pst, pobj, pdt = api.json('POST', 'slots', {'name': f'mprobe-{uid}', 'size': TARGET})
        rec['surface'] = {'charged_bytes': st0['charged_bytes'], 'retired_count': st0['retired_count'],
                           'active_reads': st0['active_reads'], 'disk_free': proc.get('disk_free'),
                           'refusal': {'status': pst, 'error': pobj.get('error'), 'latency_ms': pdt},
                           'sizes': spec}
        mark = poller.mark()
        t0 = perf_counter_ns()
        steps = []

        def off():
            return ms(perf_counter_ns() - t0)

        def grant(label):
            gst, gobj, gdt = api.json('POST', 'slots',
                                       {'name': f'mgrant-{label}-{uid}', 'size': TARGET})
            return {'label': label, 'status': gst, 'error': gobj.get('error'), 'latency_ms': gdt,
                    'at_ms': off(), 'grant_id': gobj.get('id') if gst == 201 else None}

        if strategy == 'reap_only':
            sweep = api.must('POST', 'reap')[0]
            steps.append({'step': 'reap', 'at_ms': off(), 'result': {'removed': sweep['removed']}})
            g = grant('g1')
        elif strategy == 'ticket_only':
            api.must('POST', f"read/{ha_tok['ticket']}/close")[0]
            steps.append({'step': 'close_ticket', 'at_ms': off(), 'result': {'closed': True}})
            g = grant('g1')
        elif strategy == 'abort_reap':
            api.must('POST', f"drafts/{dslot['id']}/abort")[0]
            api.must('POST', f"read/{ha_tok['ticket']}/close")[0]
            sweep = api.must('POST', 'reap')[0]
            steps.append({'step': 'abort+close+reap', 'at_ms': off(), 'result': {'removed': sweep['removed']}})
            g = grant('g1')
        elif strategy in ('borrow_8k', 'borrow_min', 'borrow_minus1'):
            c0 = st0['charged_bytes']
            if strategy == 'borrow_8k':
                cap = L + TARGET
            elif strategy == 'borrow_min':
                cap = c0 + TARGET
            else:
                cap = c0 + TARGET - 1
            pol = set_policy(api, limit_bytes=cap)
            steps.append({'step': 'policy_raise', 'at_ms': off(),
                          'result': {'cap': cap, 'edition': pol['edition']}})
            g = grant('g1')
            rec['borrow_cap'] = cap
            rec['borrow_over_limit'] = cap - L
        else:
            raise ValueError(strategy)
        rec['steps'] = steps
        rec['grant'] = g
        rec['admitted'] = g['status'] == 201
        rec['t_ms'] = g['at_ms'] if rec['admitted'] else None
        rec['released_bytes'] = st0['charged_bytes'] - status(api)['charged_bytes']
        rec['event_slice'] = poller.decision_slice(mark, poller.mark())
    except Exception as exc:
        rec['error'] = repr(exc)
        rec['traceback'] = __import__('traceback').format_exc(limit=3)
        print(f"  !! mini error {g} {strategy}: {exc!r}")
    finally:
        rec['cleanup_after'] = cleanup(api, server.spool_dir, tokens, [])
        record_trial(rec, jsonl)
    return rec


def aggregate(trials):
    out = {}
    for t in trials:
        if t.get('kind') != 'main' or t.get('error'):
            continue
        key = f"g{t['group']}|{t['profile']}|{t['strategy']}"
        out.setdefault(key, []).append(t)
    table = {}
    for key, ts in out.items():
        admitted = [t['t_ms'] for t in ts if t.get('admitted') and t.get('t_ms') is not None]
        table[key] = {
            'runs': len(ts), 'admitted_runs': len(admitted),
            't_ms_all': [t.get('t_ms') for t in ts],
            't_ms_admitted': admitted,
            't_min': min(admitted) if admitted else None,
            't_median': round(statistics.median(admitted), 3) if admitted else None,
            't_max': max(admitted) if admitted else None,
            'within_250': all(x <= 250 for x in admitted) if admitted else False,
            'surface_charged0': sorted({t['surface']['charged_bytes'] for t in ts}),
            'refusal_codes': sorted({t['surface']['refusal']['error'] for t in ts}),
        }
    return table


def run_group(L: int, quick: bool, jsonl: Path):
    tag = f'g{L // 1024}'
    root = WORK / tag
    t_wall0 = time.monotonic()
    print(f'=== group limit={L} ({L // 1024} KiB) root={root} ===', flush=True)
    server = Server(tag, root)
    print(f'  server port={server.port} instance={server.instance}', flush=True)
    poller = EventPoller(server.api)
    poller.start()
    sampler = Sampler(server.api)
    sampler.start()
    traffic = Traffic(server.api)
    traffic.setup()
    traffic.start()
    time.sleep(0.5)  # 让观察线程积累基线
    trials = []
    reps = 1 if quick else 3
    try:
        for profile in ('A', 'B'):
            strategies = ['reap_only', 'release', 'borrow', 'borrow_small']
            for rep in range(1, reps + 1):
                for strat in strategies:
                    trials.append(run_main_trial(server, poller, L, profile, strat, rep, jsonl))
        mini_strats = ['reap_only', 'ticket_only', 'abort_reap', 'borrow_8k', 'borrow_min', 'borrow_minus1']
        for strat in mini_strats:
            trials.append(run_mini_trial(server, poller, L, strat, jsonl))
        time.sleep(0.3)
    finally:
        sampler.stop()
        traffic.stop()
        poller.stop()
        samp_stats = sampler.stats()
        traf_stats = traffic.stats()
        with open(OUT / f'sampler-{tag}.jsonl', 'w', encoding='utf-8') as f:
            for r in sampler.rows:
                f.write(json.dumps(r, ensure_ascii=False) + '\n')
        with open(OUT / f'traffic-{tag}.json', 'w', encoding='utf-8') as f:
            json.dump(traf_stats, f, ensure_ascii=False, indent=1)
        server.stop()
    return {'tag': tag, 'limit_bytes': L, 'instance': server.instance, 'pid': samp_stats['pid'],
            'wall_s': round(time.monotonic() - t_wall0, 2),
            'sampler': samp_stats, 'traffic': traf_stats, 'trials': trials,
            'timing_table': aggregate(trials)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--quick', action='store_true')
    args = ap.parse_args()
    OUT.mkdir(exist_ok=True)
    WORK.mkdir(parents=True, exist_ok=True)
    jsonl = OUT / 'trials.jsonl'
    if jsonl.exists():
        jsonl.unlink()
    print(f'RUN_ID={RUN_ID} WORK={WORK} OUT={OUT}', flush=True)
    all_groups = []
    for L in (12288, 16384):
        all_groups.append(run_group(L, args.quick, jsonl))
    results = {'run_id': RUN_ID, 'work': str(WORK), 'target_bytes': TARGET,
               'profiles': PROFILES, 'mini': {str(k): v for k, v in MINI.items()},
               'groups': [{k: v for k, v in g.items() if k != 'trials'} for g in all_groups]}
    # trials 已逐行落盘；results.json 带每试验精简记录
    results['trial_count'] = sum(len(g['trials']) for g in all_groups)
    with open(OUT / 'results.json', 'w', encoding='utf-8') as f:
        json.dump(results, f, ensure_ascii=False, indent=1)
    with open(OUT / 'trials-full.json', 'w', encoding='utf-8') as f:
        json.dump([t for g in all_groups for t in g['trials']], f, ensure_ascii=False, indent=1)
    print('\n=== SAMPLER p95 ===', flush=True)
    for g in all_groups:
        s = g['sampler']
        print(f"  {g['tag']}: n={s['samples']} p50={s['p50_ms']} p95={s['p95_ms']} "
              f"p99={s['p99_ms']} max={s['max_ms']} err={s['errors']} pid_changed={s['pid_changed']}")
        print(f"  traffic: {g['traffic']['reads']} reads ok={g['traffic']['verified_ok']} "
              f"fail={g['traffic']['failure_count']} p95={g['traffic']['p95_ms']}")
    print('DONE', flush=True)


if __name__ == '__main__':
    main()
