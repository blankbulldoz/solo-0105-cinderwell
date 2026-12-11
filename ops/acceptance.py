#!/usr/bin/env python3
"""炭槽在线策略切换 · 同进程自动验收器。

只依赖 Python 3.11 标准库，建议以隔离模式运行：

    python3 -I ops/acceptance.py                      # 自建临时实例，全流程后自动关闭
    python3 -I ops/acceptance.py --base-url http://127.0.0.1:8769   # 附加到已运行实例

验收窗口覆盖同一个服务进程：
  A. 257024 字节慢流（4 KiB 分块 / 8 ms 等待）在途时发布快读策略，
     旧流持原代次完整接收，新读看到新代次并读到封存字节；
  B. 候选对照读流占满名额，新短读先收 429，再在同进程内安全恢复
     （自首次观察到拒绝起 250 ms 内重新允许一次短读）；
  C. 另一操作者抢先发布后，过期恢复收到 409 冲突，回执带当前代次与处置状态，
     刷新后按当前代次完成恢复。
全程采集：每条关联请求的时序与字节核验记录、PID、发布前到恢复后的探活、
进程采样请求 p95（阈值 60 ms）。产物写入 --out 目录（JSONL 轨迹 / JSON 摘要 / Markdown 报告）。
"""
import argparse
import hashlib
import http.client
import json
import os
import select
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
import uuid
from datetime import datetime
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]

SLOW_SIZE = 257024                      # 任务指定的慢流字节数
SLOW_PAYLOAD = bytes(range(251)) * 1024  # 确定性载荷，恰好 257024 字节
assert len(SLOW_PAYLOAD) == SLOW_SIZE
SLOW_DIGEST = hashlib.sha256(SLOW_PAYLOAD).hexdigest()
SMALL_PAYLOAD = bytes((i * 7) & 0xFF for i in range(4096))
SMALL_DIGEST = hashlib.sha256(SMALL_PAYLOAD).hexdigest()

RECOVERY_BUDGET_S = 0.250               # 首次拒绝到重新允许短读的预算
P95_BUDGET_MS = 60.0                    # 进程采样请求 p95 阈值


class AcceptanceFailure(Exception):
    pass


class Http:
    def __init__(self, base_url):
        parsed = urllib.parse.urlsplit(base_url)
        if parsed.scheme != 'http':
            raise AcceptanceFailure('仅支持 http 实例地址。')
        self.host = parsed.hostname
        self.port = parsed.port or 80
        self.prefix = parsed.path.rstrip('/')

    def _conn(self):
        return http.client.HTTPConnection(self.host, self.port, timeout=5)

    def request(self, method, path, body=None, raw=False):
        """发起一次 HTTP 调用并返回带时序的回执。"""
        if not path.startswith('/cw/'):
            path = '/cw/' + path
        url = self.prefix + path
        started = time.monotonic_ns()
        conn = self._conn()
        try:
            headers = {}
            payload = None
            if body is not None:
                if isinstance(body, (dict, list)):
                    payload = json.dumps(body, ensure_ascii=False).encode()
                    headers['Content-Type'] = 'application/json'
                else:
                    payload = body
            conn.request(method, url, body=payload, headers=headers)
            resp = conn.getresponse()
            data = resp.read()
            elapsed_ms = (time.monotonic_ns() - started) / 1_000_000
            receipt = {
                'method': method, 'path': path, 'status': resp.status,
                'elapsed_ms': round(elapsed_ms, 3),
                'edition_header': resp.getheader('X-Cinder-Edition'),
                'digest_header': resp.getheader('X-Cinder-Digest'),
                'window_header': resp.getheader('X-Cinder-Window'),
                'content_length': resp.getheader('Content-Length'),
                'raw_bytes': data if raw else None,
            }
            try:
                receipt['json'] = json.loads(data.decode())
            except (UnicodeDecodeError, json.JSONDecodeError):
                receipt['json'] = None
            return conn, resp, receipt
        except BaseException:
            conn.close()
            raise

    def open_stream(self, path, pin=False):
        """用裸 socket 打开读流，返回 (sock, 响应头后残余字节, 回执)。调用方负责 close。

        读流需要跨线程、按节奏读取，http.client 在 read() 后会释放底层
        socket，因此这里直接构造最小 HTTP/1.1 请求。
        pin=True 时压缩接收窗口并在响应头后转入无限阻塞，用于让服务端
        写阻塞、真实占住读流名额；普通慢读保持默认窗口与读取超时。
        """
        if not path.startswith('/cw/'):
            path = '/cw/' + path
        target = self.prefix + path
        started = time.monotonic_ns()
        sock = socket.create_connection((self.host, self.port), timeout=5)
        if pin:
            # 极小接收窗口：让大响应很快反压，服务端写阻塞，从而真实占住读流名额。
            try:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 256)
            except OSError:
                pass
        request = (f'GET {target} HTTP/1.1\r\nHost: {self.host}:{self.port}\r\n'
                   'Connection: close\r\n\r\n').encode()
        sock.sendall(request)
        header_blob = b''
        while b'\r\n\r\n' not in header_blob:
            piece = sock.recv(4096)
            if not piece:
                sock.close()
                raise AcceptanceFailure(f'读流 {path} 未返回响应头。')
            header_blob += piece
        if pin:
            # 响应头已到达；进入体传输阶段后改为阻塞模式，让服务端在反压下
            # 持续阻塞（默认 5 秒超时会提前触发 TimeoutError 释放名额）。
            sock.settimeout(None)
        head, rest = header_blob.split(b'\r\n\r\n', 1)
        status_line, *header_lines = head.split(b'\r\n')
        status = int(status_line.split()[1])
        headers = {}
        for line in header_lines:
            name, value = line.decode().split(':', 1)
            headers[name.strip().lower()] = value.strip()
        receipt = {
            'method': 'GET', 'path': path, 'status': status,
            'elapsed_ms': round((time.monotonic_ns() - started) / 1_000_000, 3),
            'edition_header': headers.get('x-cinder-edition'),
            'digest_header': headers.get('x-cinder-digest'),
            'window_header': headers.get('x-cinder-window'),
            'content_length': headers.get('content-length'),
            'raw_bytes': None, 'json': None,
        }
        return sock, rest, receipt

    def call(self, method, path, body=None, status=None):
        conn, _resp, receipt = self.request(method, path, body)
        try:
            if status is not None and receipt['status'] != status:
                raise AcceptanceFailure(
                    f'{method} {path} 期望 {status}，实得 {receipt["status"]}：{receipt["json"]}')
            return receipt
        finally:
            conn.close()

    def get(self, path, status=200):
        return self.call('GET', path, status=status)

    def post(self, path, body=None, status=200):
        return self.call('POST', path, body, status=status)

    def put(self, path, content, status=200):
        return self.call('PUT', path, content, status=status)


class Harness:
    def __init__(self, http, out_dir, attached):
        self.http = http
        self.out = Path(out_dir)
        self.attached = attached
        self.trace_f = None
        self.checks = []
        self.timeline = []
        self.receipts = []
        self.samples_ms = []
        self.sampler_stop = threading.Event()
        self.holders = []          # (thread, release_event, connection_holder)
        self._lock = threading.Lock()
        self.run_id = datetime.now().strftime('%Y%m%dT%H%M%S') + '-' + uuid.uuid4().hex[:8]

    # ---- 轨迹与核验 ------------------------------------------------------
    def log(self, phase, op, receipt, note='', extra=None):
        entry = {'ts_ns': time.monotonic_ns(), 'phase': phase, 'op': op, 'note': note,
                 'method': receipt['method'], 'path': receipt['path'],
                 'status': receipt['status'], 'elapsed_ms': receipt['elapsed_ms'],
                 'edition_header': receipt['edition_header'],
                 'digest_header': receipt['digest_header'],
                 'window_header': receipt['window_header'],
                 'content_length': receipt['content_length']}
        if receipt.get('json') is not None:
            entry['json'] = receipt['json']
        if extra:
            entry.update(extra)
        with self._lock:
            self.timeline.append(entry)
            self.trace_f.write(json.dumps(entry, ensure_ascii=False) + '\n')
            self.trace_f.flush()

    def check(self, name, condition, detail=''):
        self.checks.append({'name': name, 'ok': bool(condition), 'detail': detail})
        mark = 'PASS' if condition else 'FAIL'
        print(f'  [{mark}] {name}' + (f' — {detail}' if detail else ''))
        if not condition:
            self.failures += 1

    def keep_receipt(self, label, receipt, extra=None):
        item = {'label': label, 'status': receipt['status'],
                'edition_header': receipt['edition_header'],
                'digest_header': receipt['digest_header'],
                'window_header': receipt['window_header'],
                'content_length': receipt['content_length'],
                'elapsed_ms': receipt['elapsed_ms'], 'json': receipt.get('json')}
        if extra:
            item.update(extra)
        self.receipts.append(item)

    # ---- 业务封装 --------------------------------------------------------
    def get(self, path, status=200):
        return self.http.call('GET', path, status=status)

    def post(self, path, body=None, status=200):
        return self.http.call('POST', path, body, status=status)

    def put(self, path, content, status=200):
        return self.http.call('PUT', path, content, status=status)

    def sealed_slot(self, name, content):
        slot = self.post('slots', {'name': name, 'size': len(content)}, 201)['json']
        for offset in range(0, len(content), 262144):
            piece = content[offset:offset + 262144]
            self.put(f'drafts/{slot["id"]}?offset={offset}', piece, 200)
        sealed = self.post(f'drafts/{slot["id"]}/seal', status=200)['json']
        return sealed

    def ticket(self, name, ttl=60000):
        return self.post(f'slots/{name}/ticket', {'ttl_ms': ttl}, 201)['json']

    def publish(self, phase, expected, values, note=''):
        receipt = self.post('policy', {'expected': expected, 'values': values}, 200)
        self.log(phase, 'publish', receipt, note)
        return receipt['json']

    def process_sample(self, phase, note=''):
        receipt = self.get('process')
        self.samples_ms.append(receipt['elapsed_ms'])
        self.log(phase, 'process_sample', receipt, note)
        return receipt['json']

    # ---- 采样线程：贯穿整个验收窗口的探活 --------------------------------
    def sampler(self, phase):
        # 5 ms 节拍：为进程采样 p95 积累足够样本，同时持续探活。
        while not self.sampler_stop.wait(0.005):
            try:
                receipt = self.get('process')
                with self._lock:
                    self.samples_ms.append(receipt['elapsed_ms'])
                self.log(phase, 'liveness_probe', receipt, '后台探活')
            except Exception as exc:  # 探活失败也要留痕
                with self._lock:
                    self.timeline.append(
                        {'ts_ns': time.monotonic_ns(), 'phase': phase, 'op': 'liveness_probe',
                         'status': 'ERROR', 'note': f'探活失败：{exc!r}'})

    # ---- 候选对照读流：占住名额直到 release ------------------------------
    def hold_stream(self, phase, token):
        release = threading.Event()
        box = {}

        def worker():
            sock, head_rest, receipt = self.http.open_stream(
                f'read/{token}?start=0&end={SLOW_SIZE}', pin=True)
            box['receipt'] = receipt
            try:
                if receipt['status'] != 200:
                    return
                # 读走响应头残余与前几个分块后停止收体：极小接收窗口叠加
                # 分块间等待，使服务端很快写阻塞，读流名额持续占用，直到
                # 本线程放行或关闭 socket。
                drained = bytearray(head_rest)
                while len(drained) < 12288:
                    piece = sock.recv(12288 - len(drained))
                    if not piece:
                        break
                    drained.extend(piece)
                release.wait(30)
            finally:
                sock.close()

        thread = threading.Thread(target=worker, name='cw-holder', daemon=True)
        thread.start()
        deadline = time.monotonic() + 4
        while 'receipt' not in box and time.monotonic() < deadline:
            time.sleep(0.005)
        if 'receipt' not in box:
            thread.join()
            raise AcceptanceFailure('候选对照读流未能建立。')
        if box['receipt']['status'] != 200:
            thread.join()
            raise AcceptanceFailure(
                f"候选对照读流建立失败：HTTP {box['receipt']['status']} {box['receipt']}")
        self.holders.append((thread, release))
        self.log(phase, 'candidate_hold', box['receipt'], '占住一个读流名额')
        # 等待服务端确实计入在途读流。
        deadline = time.monotonic() + 4
        while time.monotonic() < deadline:
            active = self.get('status')['json']['active_reads']
            if active >= len(self.holders):
                return
            time.sleep(0.005)
        raise AcceptanceFailure('候选对照读流未在状态中体现为在途读流。')

    def release_one(self, phase):
        _thread, release = self.holders.pop(0)
        release.set()

    def release_all(self, phase):
        for _thread, release in self.holders:
            release.set()
        self.holders.clear()
        time.sleep(0.05)

    # ---- 三个验收阶段 ----------------------------------------------------
    def run(self):
        self.failures = 0
        self.out.mkdir(parents=True, exist_ok=True)
        self.trace_f = (self.out / f'trace-{self.run_id}.jsonl').open('w', encoding='utf-8')
        try:
            baseline_policy = self.get('policy')['json']
            first_proc = self.process_sample('setup', '窗口起点进程采样')
            pid = first_proc['pid']
            print(f'验收实例 PID={pid}，附着模式={self.attached}，起始代次={baseline_policy["edition"]}')

            sampler_thread = threading.Thread(
                target=self.sampler, args=('window',), name='cw-sampler', daemon=True)
            sampler_thread.start()
            window_start = time.monotonic_ns()

            tag = uuid.uuid4().hex[:8]
            slow_name, ctrl_name = f'slow-{tag}', f'ctrl-{tag}'

            # ---- 阶段 A：慢流在途时切快读策略 --------------------------
            print('阶段 A · 慢流在途发布快读策略')
            self.sealed_slot(slow_name, SLOW_PAYLOAD)
            slow_ticket = self.ticket(slow_name)
            self.check('封存摘要与本地 SHA-256 一致',
                       slow_ticket['sha256'] == SLOW_DIGEST, slow_ticket['sha256'])

            base_values = dict(baseline_policy['values'])
            slow_values = base_values | {
                'chunk_bytes': 4096, 'pause_ms': 8, 'max_reads': 4,
                'reap_every_ms': 10000, 'reap_items': 8}
            slow_edition = self.publish('A', baseline_policy['edition'], slow_values,
                                        '慢速分块策略（4 KiB / 8 ms）')['edition']

            # 慢流入场（独立线程保持在途，主线程继续发布）。
            stream_box = {}

            def slow_reader():
                sock, head_rest, receipt = self.http.open_stream(
                    f'read/{slow_ticket["ticket"]}?start=0&end={SLOW_SIZE}')
                stream_box['receipt'] = receipt
                chunks = [head_rest]
                chunk_log = [{'bytes': len(head_rest), 'ts_ns': time.monotonic_ns()}]
                try:
                    while True:
                        piece = sock.recv(4096)
                        if not piece:
                            break
                        chunks.append(piece)
                        chunk_log.append({'bytes': len(piece), 'ts_ns': time.monotonic_ns()})
                finally:
                    sock.close()
                stream_box['data'] = b''.join(chunks)
                stream_box['chunk_log'] = chunk_log

            reader_thread = threading.Thread(target=slow_reader, name='cw-slow-read', daemon=True)
            reader_thread.start()
            deadline = time.monotonic() + 4
            while 'receipt' not in stream_box and time.monotonic() < deadline:
                time.sleep(0.005)
            slow_entry = stream_box['receipt']
            self.log('A', 'slow_read_enter', slow_entry, '慢流入场，固定入场策略')
            self.check('慢流携带发布前的原代次',
                       int(slow_entry['edition_header']) == slow_edition,
                       f'header={slow_entry["edition_header"]} 期望={slow_edition}')
            self.check('慢流封存摘要头正确', slow_entry['digest_header'] == SLOW_DIGEST)

            # 发布前新读回执（短读，应看到慢速代次）。
            _c, _r, before_receipt = self.http.request(
                'GET', f'read/{slow_ticket["ticket"]}?start=0&end=64', raw=True)
            _c.close()
            self.log('A', 'short_read_before_publish', before_receipt, '发布前新读回执')
            self.keep_receipt('发布前新读（短读 64B）', before_receipt,
                              {'bytes_verified': before_receipt['raw_bytes'] == SLOW_PAYLOAD[:64]})
            self.check('发布前新读看到原代次并读对字节',
                       int(before_receipt['edition_header']) == slow_edition
                       and before_receipt['raw_bytes'] == SLOW_PAYLOAD[:64])

            # 在慢流仍在接收时发布快读策略。
            fast_values = dict(slow_values) | {
                'chunk_bytes': 262144, 'pause_ms': 0, 'max_reads': 2}
            fast_edition = self.publish('A', slow_edition, fast_values,
                                        '快读策略（256 KiB 分块 / 无等待 / 名额 2）')['edition']
            self.check('发布返回新代次', fast_edition == slow_edition + 1,
                       f'{slow_edition} -> {fast_edition}')

            reader_thread.join(timeout=15)
            if reader_thread.is_alive():
                raise AcceptanceFailure('慢流接收超时。')
            slow_data = stream_box['data']
            chunk_log = stream_box['chunk_log']
            self.log('A', 'slow_read_complete', stream_box['receipt'], '慢流完整接收',
                     extra={'received_bytes': len(slow_data), 'chunk_count': len(chunk_log),
                            'chunk_sizes': sorted({c['bytes'] for c in chunk_log}),
                            'sha256': hashlib.sha256(slow_data).hexdigest()})
            self.check('慢流完整收齐 257024 字节', len(slow_data) == SLOW_SIZE,
                       f'实得 {len(slow_data)} 字节，{len(chunk_log)} 个分块')
            self.check('慢流字节与封存载荷逐字节一致', slow_data == SLOW_PAYLOAD)
            final_digest = hashlib.sha256(slow_data).hexdigest()
            self.check('慢流最终摘要等于封存摘要', final_digest == SLOW_DIGEST, final_digest)
            self.check('慢流全程保持原代次（新代次不影响在途流）',
                       int(stream_box['receipt']['edition_header']) == slow_edition
                       and slow_edition != fast_edition)

            # 发布后新读回执：应看到新代次并读到封存时的字节。
            _c, _r, after_receipt = self.http.request(
                'GET', f'read/{slow_ticket["ticket"]}?start=0&end={SLOW_SIZE}', raw=True)
            _c.close()
            self.log('A', 'new_read_after_publish', after_receipt, '发布后新读回执',
                     extra={'sha256': hashlib.sha256(after_receipt['raw_bytes']).hexdigest()})
            self.keep_receipt('发布后新读（整窗 257024B）', after_receipt,
                              {'bytes_verified': after_receipt['raw_bytes'] == SLOW_PAYLOAD})
            self.check('新读看到新代次',
                       int(after_receipt['edition_header']) == fast_edition,
                       f'header={after_receipt["edition_header"]} 期望={fast_edition}')
            self.check('新读读到封存时的字节且摘要一致',
                       after_receipt['raw_bytes'] == SLOW_PAYLOAD
                       and after_receipt['digest_header'] == SLOW_DIGEST)

            # ---- 阶段 B：名额挤占与同进程安全恢复 ----------------------
            print('阶段 B · 候选对照挤占读流名额与同进程恢复')
            self.sealed_slot(ctrl_name, SMALL_PAYLOAD)
            ctrl_ticket = self.ticket(ctrl_name)
            self.check('对照槽封存摘要正确', ctrl_ticket['sha256'] == SMALL_DIGEST)

            # 候选对照策略：4 KiB 分块 + 40 ms 等待，名额 2。慢节奏让候选
            # 读流在客户端反压下持续在途，足以把后续短读挤到名额以外。
            candidate_values = dict(fast_values) | {
                'chunk_bytes': 4096, 'pause_ms': 40, 'max_reads': 2}
            candidate_edition = self.publish(
                'B', fast_edition, candidate_values,
                '候选对照策略（4 KiB / 40 ms / 名额 2）')['edition']
            quota = candidate_values['max_reads']
            self.check('候选对照策略名额为 2', quota == 2, f'max_reads={quota}')
            for i in range(quota):
                self.hold_stream('B', slow_ticket['ticket'])
            self.check('名额已被候选对照读流占满',
                       self.get('status')['json']['active_reads'] == quota)

            refused = self.http.call(
                'GET', f'read/{ctrl_ticket["ticket"]}?start=0&end=64', status=429)
            self.log('B', 'short_read_refused', refused, '新短读被挤到名额以外')
            self.keep_receipt('短读拒绝（429）', refused)
            refusal_json = refused['json']
            self.check('429 回执标识 read_limit', refusal_json['error'] == 'read_limit')
            self.check('429 回执带当前代次',
                       refusal_json.get('current_edition') == candidate_edition,
                       str(refusal_json.get('current_edition')))
            self.check('429 回执带在途读数与名额',
                       refusal_json.get('active_reads') == quota
                       and refusal_json.get('max_reads') == quota)
            self.check('429 回执带同进程处置指引',
                       bool(refusal_json.get('next_action'))
                       and refusal_json.get('process_state') == 'same_process')
            t_refusal = time.monotonic_ns()

            # 同进程恢复：放走一个候选读流，持原票重试短读。
            self.release_one('B')
            allowed = None
            attempts = 0
            interim_refusals = 0
            while time.monotonic() - t_refusal <= RECOVERY_BUDGET_S * 1_000_000_000:
                attempts += 1
                conn, _resp, trial = self.http.request(
                    'GET', f'read/{ctrl_ticket["ticket"]}?start=0&end=64', raw=True)
                conn.close()
                if trial['status'] == 200:
                    allowed = trial
                    break
                if not (trial['status'] == 429
                        and trial['json']['error'] == 'read_limit'):
                    self.check('恢复期间的临时拒绝均为 read_limit', False,
                               f"意外响应 {trial['status']} {trial['json']}")
                interim_refusals += 1
                time.sleep(0.005)
            self.check('恢复期间的临时拒绝均为 read_limit', attempts == 1
                       or interim_refusals == attempts - 1,
                       f'{interim_refusals} 次临时 429 read_limit')
            t_allowed = time.monotonic_ns()
            recovery_ms = (t_allowed - t_refusal) / 1_000_000
            if allowed is None:
                self.check('短读在 250 ms 预算内恢复', False, '预算内始终 429')
            else:
                self.log('B', 'short_read_allowed', allowed,
                         f'同进程恢复后重新允许短读，重试 {attempts} 次',
                         extra={'recovery_ms': round(recovery_ms, 3)})
                self.keep_receipt('恢复后短读（64B）', allowed,
                                  {'recovery_ms': round(recovery_ms, 3),
                                   'bytes_verified': allowed['raw_bytes'] == SMALL_PAYLOAD[:64]})
                self.check('短读在 250 ms 预算内恢复', recovery_ms <= RECOVERY_BUDGET_S * 1000,
                           f'{recovery_ms:.1f} ms（重试 {attempts} 次）')
                self.check('恢复后的短读字节正确',
                           allowed['raw_bytes'] == SMALL_PAYLOAD[:64])
            self.release_all('B')
            deadline = time.monotonic() + 4
            while time.monotonic() < deadline and \
                    self.get('status')['json']['active_reads'] != 0:
                time.sleep(0.01)
            self.check('候选读流全部离场后在途读数归零',
                       self.get('status')['json']['active_reads'] == 0)

            # 恢复到快读策略，再进入阶段 C。
            restored_fast = self.publish(
                'B', candidate_edition, dict(fast_values), '恢复快读策略')
            fast_edition = restored_fast['edition']

            # ---- 阶段 C：抢先发布与过期恢复冲突 ------------------------
            print('阶段 C · 另一操作者抢先发布，过期恢复识别冲突')
            current = self.get('policy')['json']
            # 操作者 B 抢先发布（只改回收件数，仍提交完整六项）。
            b_values = dict(current['values']) | {'reap_items': 16}
            b_edition = self.publish('C', current['edition'], b_values,
                                     '操作者 B 抢先发布')['edition']
            # 操作者 A 持过期代次发起恢复。
            stale = self.post('policy/restore', {'expected': current['edition']}, status=409)
            self.log('C', 'stale_restore_conflict', stale, '过期恢复步骤识别到冲突')
            self.keep_receipt('过期恢复冲突（409）', stale)
            conflict = stale['json']
            self.check('冲突回执标识 edition_changed', conflict['error'] == 'edition_changed')
            self.check('冲突回执携带当前代次',
                       conflict.get('current_edition') == b_edition,
                       str(conflict.get('current_edition')))
            self.check('冲突回执携带当前策略快照',
                       conflict.get('current_values') == b_values)
            self.check('冲突回执携带过期前置代次',
                       conflict.get('expected') == current['edition'])
            self.check('冲突回执留下后续处置状态',
                       bool(conflict.get('next_action'))
                       and conflict.get('process_state') == 'same_process'
                       and conflict.get('requested_action') == 'restore')

            # A 按回执指引刷新，并以当前代次完成恢复（回到快读策略）。
            refreshed = self.get('policy')['json']
            self.check('刷新得到对方发布的当前代次',
                       refreshed['edition'] == b_edition)
            restored = self.post('policy/restore',
                                 {'expected': refreshed['edition']}, 200)
            self.log('C', 'restore_after_refresh', restored, '按当前代次完成恢复')
            self.keep_receipt('刷新后恢复（200）', restored)
            self.check('恢复成功并产生新一代次',
                       restored['json']['edition'] == b_edition + 1)
            self.check('恢复值回到快读策略',
                       restored['json']['values'] == fast_values)

            window_end = time.monotonic_ns()
            self.sampler_stop.set()
            sampler_thread.join(timeout=2)

            # ---- 全局核验：PID、探活、p95 -------------------------------
            print('全局核验 · PID / 探活 / 采样延迟')
            last_proc = self.process_sample('window', '窗口终点进程采样')
            self.check('全程同一服务进程（PID 不变）', last_proc['pid'] == pid,
                       f'PID {pid} -> {last_proc["pid"]}')
            probes = [e for e in self.timeline if e['op'] == 'liveness_probe']
            probe_ok = [e for e in probes if e.get('status') == 200]
            self.check('发布前到恢复后探活全部成功',
                       len(probe_ok) == len(probes) and len(probe_ok) >= 10,
                       f'{len(probe_ok)}/{len(probes)} 次成功')
            liveness_ms = (window_end - window_start) / 1_000_000
            p95_ms = statistics.quantiles(self.samples_ms, n=100,
                                          method='inclusive')[94] if len(self.samples_ms) >= 100 \
                else sorted(self.samples_ms)[max(0, math_ceil95(len(self.samples_ms)) - 1)]
            self.check(f'进程采样请求 p95 ≤ {P95_BUDGET_MS:.0f} ms',
                       p95_ms <= P95_BUDGET_MS,
                       f'p95={p95_ms:.2f} ms，样本 n={len(self.samples_ms)}，'
                       f'最大={max(self.samples_ms):.2f} ms')

            # 附着模式：清理本窗口产生的测试槽，并把策略还原到窗口前的值。
            if self.attached:
                for name, token in ((slow_name, slow_ticket), (ctrl_name, ctrl_ticket)):
                    try:
                        self.post(f'read/{token["ticket"]}/close')
                        self.post(f'slots/{name}/retire', {'id': token['id']})
                    except AcceptanceFailure:
                        pass
                try:
                    self.post('reap')
                except AcceptanceFailure:
                    pass
                now_policy = self.get('policy')['json']
                rolled = self.publish('teardown', now_policy['edition'],
                                      dict(baseline_policy['values']), '还原窗口前策略')
                self.check('附着实例策略已还原', rolled['values'] == baseline_policy['values'])

            summary = {
                'run_id': self.run_id, 'pid': pid, 'attached': self.attached,
                'baseline_edition': baseline_policy['edition'],
                'slow_edition': slow_edition, 'fast_edition': fast_edition,
                'b_edition': b_edition,
                'slow_stream': {'size': SLOW_SIZE, 'sha256': final_digest,
                                'chunks': len(chunk_log),
                                'entry_edition': int(stream_box['receipt']['edition_header'])},
                'recovery_ms': round(recovery_ms, 3),
                'recovery_budget_ms': RECOVERY_BUDGET_S * 1000,
                'liveness': {'span_ms': round(liveness_ms, 3),
                             'probes_ok': len(probe_ok), 'probes_total': len(probes)},
                'process_sample_p95_ms': round(p95_ms, 3),
                'process_sample_n': len(self.samples_ms),
                'checks': self.checks, 'all_passed': self.failures == 0,
            }
            (self.out / f'summary-{self.run_id}.json').write_text(
                json.dumps(summary, ensure_ascii=False, indent=2), encoding='utf-8')
            (self.out / f'receipts-{self.run_id}.json').write_text(
                json.dumps(self.receipts, ensure_ascii=False, indent=2), encoding='utf-8')
            self.write_report(summary)
            print(f"\n产物：{self.out}/{{trace,summary,receipts,report}}-{self.run_id}.*")
            print(f"结论：{'全部通过' if self.failures == 0 else f'{self.failures} 项未通过'}")
            return 0 if self.failures == 0 else 1
        finally:
            self.release_all('teardown')
            if self.trace_f:
                self.trace_f.close()

    def write_report(self, summary):
        lines = [
            f'# 炭槽策略切换验收报告 {self.run_id}', '',
            f'- 服务进程 PID：`{summary["pid"]}`（附着模式：{self.attached}）',
            f'- 代次链：基线 {summary["baseline_edition"]} → 慢速 {summary["slow_edition"]} '
            f'→ 快读 {summary["fast_edition"]} → 抢先发布 {summary["b_edition"]} → 恢复 '
            f'{summary["b_edition"] + 1}',
            f'- 探活窗口：{summary["liveness"]["span_ms"]} ms，'
            f'{summary["liveness"]["probes_ok"]}/{summary["liveness"]["probes_total"]} 次成功',
            f'- 进程采样 p95：{summary["process_sample_p95_ms"]} ms '
            f'（阈值 {P95_BUDGET_MS:.0f} ms，n={summary["process_sample_n"]}）',
            f'- 恢复耗时：{summary["recovery_ms"]} ms（预算 {summary["recovery_budget_ms"]} ms）',
            '', '## 慢流最终摘要', '',
            f'- 字节数：{summary["slow_stream"]["size"]}，分块数：{summary["slow_stream"]["chunks"]}',
            f'- 入场代次（全程固定）：{summary["slow_stream"]["entry_edition"]}',
            f'- SHA-256：`{summary["slow_stream"]["sha256"]}`', '',
            '## 关键回执（前后新读 / 拒绝 / 冲突 / 恢复）', '',
            '| 回执 | 状态 | 代次头 | 窗口 | 字节 | 耗时 ms |',
            '|---|---|---|---|---|---|']
        for item in self.receipts:
            length = item['content_length']
            lines.append(
                f'| {item["label"]} | {item["status"]} | {item["edition_header"]} | '
                f'{item["window_header"] or "-"} | {length or "-"} | {item["elapsed_ms"]} |')
        lines += ['', '## 核验清单', '']
        for item in self.checks:
            lines.append(f'- [{"x" if item["ok"] else " "}] {item["name"]}'
                         + (f' — {item["detail"]}' if item['detail'] else ''))
        lines += ['', '逐请求时序与字节核验见同目录 JSONL 轨迹（`trace-*.jsonl`）。', '']
        (self.out / f'report-{self.run_id}.md').write_text('\n'.join(lines), encoding='utf-8')


def math_ceil95(n):
    # 样本不足 100 时的 p95 序号（百分位最近秩）。
    return int(-(-95 * n // 100)) or 1


def spawn_instance(root):
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE='1')
    proc = subprocess.Popen(
        [sys.executable, '-m', 'cinderwell', '--root', root, '--port', '0'],
        cwd=REPO_ROOT, stdout=subprocess.PIPE, env=env)
    if not select.select([proc.stdout], [], [], 6)[0]:
        proc.kill()
        raise AcceptanceFailure('服务启动超时。')
    info = json.loads(proc.stdout.readline())
    return proc, f'http://127.0.0.1:{info["port"]}'


def main():
    parser = argparse.ArgumentParser(description='炭槽策略切换同进程自动验收')
    parser.add_argument('--base-url', help='已运行实例地址；省略则自建临时实例')
    parser.add_argument('--out', default=str(REPO_ROOT / 'ops' / 'acceptance-runs'),
                        help='验收产物目录')
    options = parser.parse_args()

    temp_dir = None
    proc = None
    if options.base_url:
        base_url = options.base_url.rstrip('/')
        attached = True
    else:
        temp_dir = tempfile.mkdtemp(prefix='cw-accept-')
        proc, base_url = spawn_instance(temp_dir)
        attached = False
    try:
        harness = Harness(Http(base_url), options.out, attached)
        return harness.run()
    finally:
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


if __name__ == '__main__':
    sys.exit(main())
