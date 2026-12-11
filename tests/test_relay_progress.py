"""接力消费进度的自动化测试（标准库 unittest，无需第三方依赖）。

运行：
    python3 -m unittest discover -s tests -v
或：
    python3 tests/test_relay_progress.py

端到端的 257024 字节两工人场景与 200ms / p95 60ms 指标由
examples/relay_handoff.py 复演；本文件覆盖进度合并/前缀不变量与 HTTP 契约。
"""

import json
import sys
import tempfile
import threading
import unittest
from http.client import HTTPConnection
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'examples'))

from cinderwell.service import Spool  # noqa: E402
from cinderwell.transport.server import SpoolServer  # noqa: E402
from client import Client  # noqa: E402
from relay_flow import PAYLOAD, SIZE  # noqa: E402


def _http_json(port, method, path, payload=None):
    conn = HTTPConnection('127.0.0.1', port, timeout=5)
    body = json.dumps(payload).encode() if payload is not None else None
    conn.request(method, path, body=body,
                  headers={'Content-Type': 'application/json'} if body else {})
    reply = conn.getresponse()
    raw = reply.read()
    conn.close()
    return reply.status, json.loads(raw)


class RelayProgressTest(unittest.TestCase):
    spool = None
    server = None
    thread = None
    client = None
    root = None

    @classmethod
    def setUpClass(cls):
        cls.root = tempfile.mkdtemp(prefix='cw-test-relay-')
        cls.spool = Spool(cls.root)
        cls.server = SpoolServer(('127.0.0.1', 0), cls.spool)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.client = Client(cls.server.server_port)

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.spool.close()
        cls.thread.join(timeout=5)

    def setUp(self):
        # 每个用例使用独立且符合 1..36 字符约束的槽名与票据，进度板按票据隔离。
        self.name = f'r{uuid4().hex[:12]}'

    def _sealed_ticket(self, size=SIZE, content=None):
        payload = PAYLOAD if content is None else content
        assert len(payload) == size
        slot = self.client.sealed(self.name, payload)
        ticket = self.client.ticket(self.name, ttl=60000)
        return slot, ticket['ticket'], payload

    def test_out_of_order_segments_and_contiguous_frontier(self):
        _slot, tok, _payload = self._sealed_ticket()
        p = self.client.get(f'read/{tok}/progress')
        self.assertEqual(p['resume'], 0)
        self.assertFalse(p['complete'])

        r1 = self.client.post(f'read/{tok}/progress/ack',
                              {'start': 32768, 'end': 49152, 'worker': 'w1'})
        self.assertEqual(r1['progress']['resume'], 0)  # 缺口在前，前缀不动
        self.assertEqual([(i['start'], i['end']) for i in r1['progress']['confirmed']],
                         [(32768, 49152)])

        r2 = self.client.post(f'read/{tok}/progress/ack',
                              {'start': 0, 'end': 16384, 'worker': 'w1'})
        self.assertEqual(r2['progress']['resume'], 16384)
        gaps = [(g['start'], g['end']) for g in r2['progress']['gaps']]
        self.assertIn((16384, 32768), gaps)
        self.assertIn((49152, 257024), gaps)

        r3 = self.client.post(f'read/{tok}/progress/ack',
                              {'start': 16384, 'end': 32768, 'worker': 'w2'})
        self.assertEqual(r3['progress']['resume'], 49152)  # 越过 48 KiB 门槛
        self.assertEqual([(i['start'], i['end']) for i in r3['progress']['confirmed']],
                         [(0, 49152)])

        r4 = self.client.post(f'read/{tok}/progress/ack',
                              {'start': 49152, 'end': 257024, 'worker': 'w2'})
        self.assertTrue(r4['progress']['complete'])
        self.assertEqual(r4['progress']['resume'], 257024)
        self.assertEqual(r4['progress']['confirmed'], [{'start': 0, 'end': 257024}])

    def test_late_duplicate_ack_is_idempotent_and_never_regresses(self):
        _slot, tok, _ = self._sealed_ticket()
        first = self.client.post(f'read/{tok}/progress/ack',
                                 {'start': 0, 'end': 16384, 'worker': 'w1', 'key': 'k'})
        self.assertFalse(first['replayed'])
        late = self.client.post(f'read/{tok}/progress/ack',
                                {'start': 0, 'end': 16384, 'worker': 'w1-late', 'key': 'k'})
        self.assertTrue(late['replayed'])
        self.assertEqual(late['ack']['worker'], 'w1')  # 原确认归属不变
        self.assertEqual(len(late['progress']['acks']), 1)

        # 迟到的内部子段确认只并集，不改变前缀与覆盖量。
        sub = self.client.post(f'read/{tok}/progress/ack',
                               {'start': 0, 'end': 12288, 'worker': 'w1-late'})
        self.assertFalse(sub['replayed'])
        self.assertEqual(sub['progress']['resume'], 16384)
        self.assertEqual(sub['progress']['acked_bytes'], 16384)

        # 再来一次不带键的完全重复区间，合并后仍只有一段。
        dup = self.client.post(f'read/{tok}/progress/ack',
                               {'start': 0, 'end': 16384, 'worker': 'w1'})
        self.assertEqual(dup['progress']['confirmed'], [{'start': 0, 'end': 16384}])

    def test_invalid_ranges_and_unknown_ticket(self):
        _slot, tok, _ = self._sealed_ticket()
        status, body = _http_json(self.server.server_port, 'POST',
                                  f'/cw/read/{tok}/progress/ack',
                                  {'start': 100, 'end': 50})
        self.assertEqual(status, 400)
        self.assertEqual(body['error'], 'ack_range')
        status, body = _http_json(self.server.server_port, 'POST',
                                  f'/cw/read/{tok}/progress/ack',
                                  {'start': -1, 'end': 10})
        self.assertEqual(status, 400)
        status, body = _http_json(self.server.server_port, 'GET',
                                  '/cw/read/does-not-exist/progress')
        self.assertEqual(status, 404)
        self.assertEqual(body['error'], 'ticket_missing')

    def test_progress_follows_original_identity_after_rename_replacement(self):
        import hashlib
        name = self.name
        original = bytes(range(251)) * 1024
        slot = self.client.sealed(name, original)
        tok = self.client.ticket(name, ttl=60000)['ticket']
        self.client.post(f'read/{tok}/progress/ack',
                         {'start': 0, 'end': 16384, 'worker': 'w1'})
        self.client.retire(slot)
        replacement = bytes(range(255, -1, -1)) * 1024
        new_slot = self.client.sealed(name, replacement)
        self.assertNotEqual(new_slot['id'], slot['id'])
        # 原票进度仍指向原身份且不被同名新槽污染。
        progress = self.client.get(f'read/{tok}/progress')
        self.assertEqual(progress['id'], slot['id'])
        self.assertEqual(progress['sha256'], hashlib.sha256(original).hexdigest())
        self.assertEqual(progress['resume'], 16384)
        # 原票读到的仍是原字节。
        body = self.client.pull({'ticket': tok}, '?start=16384&end=32768')
        self.assertEqual(body, original[16384:32768])
        # 按同名新票读到的是替换内容。
        new_tok = self.client.ticket(name, ttl=60000)
        body_new = self.client.pull(new_tok, '?start=0&end=4096')
        self.assertEqual(body_new, replacement[:4096])
        boards = self.client.get('progress')['boards']
        self.assertTrue(any(b['ticket'] == tok and b['id'] == slot['id'] for b in boards))

    def test_batch_ack_is_atomic_union(self):
        _slot, tok, _ = self._sealed_ticket()
        result = self.client.post(f'read/{tok}/progress/ack', {
            'segments': [
                {'start': 0, 'end': 16384, 'worker': 'w1'},
                {'start': 16384, 'end': 32768, 'worker': 'w2'},
            ]})
        self.assertEqual(len(result['acks']), 2)
        self.assertEqual(result['progress']['resume'], 32768)
        self.assertEqual(result['progress']['confirmed'], [{'start': 0, 'end': 32768}])


if __name__ == '__main__':
    unittest.main(verbosity=2)
