"""r008 读流生命周期统一归还契约的回归测试（标准库 unittest）。

覆盖：
* 三种结局（complete / peer_closed / setup_failed）走同一 settle 契约；
* settle 幂等：读名额、槽引用与终止记录各恰好一次；
* 入场拒绝（票据关闭 / 读名额满）不产生租约与终止记录；
* 真实 HTTP 连接上的 X-Cinder-Stream 关联、提前中止与头前故障。
"""
import errno
import json
import shutil
import tempfile
import threading
import time
import unittest
from http.client import HTTPConnection
from pathlib import Path
from unittest import mock

from cinderwell.control.policy import Policy
from cinderwell.faults import Refusal
from cinderwell.service import Spool
from cinderwell.transport.server import SpoolServer

PAYLOAD = bytes(range(251)) * 1024  # 257024


def wait_until(predicate, timeout=5.0, interval=0.005):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = predicate()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f'条件等待超时: {last!r}')


def build_sealed(spool, name='lifecycle', payload=PAYLOAD):
    slot = spool.writers.start(name, len(payload))
    spool.writers.append(slot['id'], 0, payload)
    sealed = spool.writers.seal(slot['id'])
    ticket = spool.tickets.issue(name, 60000)
    return sealed, ticket


def terminal_events(spool, stream_id):
    page = spool.events.since(0)
    return [e for e in page['events']
            if e.get('kind') == 'read_left' and e.get('stream') == stream_id]


class ContractTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix='cw-test-r008-')
        self.spool = Spool(self.root)

    def tearDown(self):
        self.spool.close()
        shutil.rmtree(self.root, ignore_errors=True)

    def test_complete_settles_exactly_once(self):
        sealed, ticket = build_sealed(self.spool)
        lease = self.spool.readers.start(ticket['ticket'], 0, len(PAYLOAD))
        received = lease.stream.read()
        self.assertEqual(received, PAYLOAD)
        self.assertTrue(self.spool.readers.settle(lease, 'complete', len(PAYLOAD)))
        # 幂等：第二次结算不再归还、不再落事件。
        self.assertFalse(self.spool.readers.settle(lease, 'complete', len(PAYLOAD)))
        self.assertEqual(self.spool.credits.reads, 0)
        self.assertEqual(sealed and self.spool.names.by_id[sealed['id']].readers, 0)
        records = terminal_events(self.spool, lease.lease_id)
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]['result'], 'complete')
        self.assertEqual(records[0]['sent'], len(PAYLOAD))
        self.assertEqual(records[0]['ticket'], ticket['ticket'])

    def test_peer_closed_uses_same_contract(self):
        sealed, ticket = build_sealed(self.spool, name='abort-me')
        lease = self.spool.readers.start(ticket['ticket'], 0, len(PAYLOAD))
        prefix = lease.stream.read(32768)
        self.assertEqual(len(prefix), 32768)
        self.spool.readers.settle(lease, 'peer_closed', 32768)
        self.assertEqual(self.spool.credits.reads, 0)
        self.assertEqual(self.spool.names.by_id[sealed['id']].readers, 0)
        records = terminal_events(self.spool, lease.lease_id)
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]['result'], 'peer_closed')
        self.assertEqual(records[0]['sent'], 32768)

    def test_open_failure_settles_as_setup_failed(self):
        sealed, ticket = build_sealed(self.spool, name='fault-me')
        with mock.patch.object(self.spool.disk, 'open',
                               side_effect=OSError(errno.EIO, 'injected')):
            with self.assertRaises(OSError):
                self.spool.readers.start(ticket['ticket'], 0, len(PAYLOAD))
        self.assertEqual(self.spool.credits.reads, 0)
        self.assertEqual(self.spool.names.by_id[sealed['id']].readers, 0)
        page = self.spool.events.since(0)
        setup = [e for e in page['events'] if e.get('result') == 'setup_failed']
        self.assertEqual(len(setup), 1)
        self.assertEqual(setup[0]['phase'], 'open')
        self.assertEqual(setup[0]['sent'], 0)
        self.assertEqual(setup[0]['ticket'], ticket['ticket'])

    def test_fault_seam_arm_file_is_one_shot(self):
        self.spool.close()
        shutil.rmtree(self.root, ignore_errors=True)
        self.root = tempfile.mkdtemp(prefix='cw-test-seam-')
        self.spool = Spool(self.root, fault_seam=True)
        sealed, ticket = build_sealed(self.spool, name='seam-me')
        arm = Path(self.root) / '.cw-fault-arm.json'
        arm.write_text(json.dumps({'phase': 'read_open', 'slot': sealed['id'],
                                   'once': True}), encoding='utf-8')
        with self.assertRaises(OSError):
            self.spool.readers.start(ticket['ticket'], 0, len(PAYLOAD))
        self.assertFalse(arm.exists(), '一次性武装触发后撤防')
        # 撤防后同一票可以正常入场。
        lease = self.spool.readers.start(ticket['ticket'], 0, len(PAYLOAD))
        self.assertEqual(lease.stream.read(), PAYLOAD)
        self.spool.readers.settle(lease, 'complete', len(PAYLOAD))

    def test_closed_ticket_refuses_without_lease_record(self):
        _, ticket = build_sealed(self.spool, name='close-me')
        self.spool.tickets.close(ticket['ticket'])
        with self.assertRaises(Refusal) as cm:
            self.spool.readers.start(ticket['ticket'], 0, 10)
        self.assertEqual(cm.exception.status, 404)
        self.assertEqual(self.spool.credits.reads, 0)
        self.assertFalse(any(e.get('kind') == 'read_left'
                              for e in self.spool.events.since(0)['events']))

    def test_read_quota_refusal_does_not_leak_slot(self):
        self.spool.editions.update(1, Policy(max_reads=1, chunk_bytes=4096,
                                            pause_ms=0))
        _, ticket = build_sealed(self.spool, name='quota-me')
        first = self.spool.readers.start(ticket['ticket'], 0, 1024)
        self.assertEqual(self.spool.credits.reads, 1)
        with self.assertRaises(Refusal) as cm:
            self.spool.readers.start(ticket['ticket'], 0, 1024)
        self.assertEqual(cm.exception.status, 429)
        self.assertEqual(self.spool.credits.reads, 1)
        self.spool.readers.settle(first, 'complete', 1024)
        self.assertEqual(self.spool.credits.reads, 0)


class HttpLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix='cw-test-http-')
        self.spool = Spool(self.root)
        self.spool.editions.update(1, Policy(chunk_bytes=4096, pause_ms=15))
        self.server = SpoolServer(('127.0.0.1', 0), self.spool)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.sealed, self.ticket = build_sealed(self.spool, name='http-slow')

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(5)
        self.spool.close()
        shutil.rmtree(self.root, ignore_errors=True)

    def _get(self, path):
        conn = HTTPConnection('127.0.0.1', self.port, timeout=8)
        conn.request('GET', path)
        reply = conn.getresponse()
        return conn, reply

    def test_http_complete_header_correlation_and_abort_isolation(self):
        # 正常读完：响应头带 lease 关联，事件唯一。
        conn, reply = self._get(f"/cw/read/{self.ticket['ticket']}")
        self.assertEqual(reply.status, 200)
        lease_id = reply.getheader('X-Cinder-Stream')
        self.assertTrue(lease_id)
        body = reply.read()
        self.assertEqual(body, PAYLOAD)
        reply.close()
        conn.close()
        wait_until(lambda: self.spool.credits.reads == 0)
        records = terminal_events(self.spool, lease_id)
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]['result'], 'complete')

        # 提前中止另一条同票连接：读前缀后关闭响应与套接字（真实断线
        # 等价于响应文件对象与连接都关闭，内核随即发出 FIN/RST）。
        conn2, reply2 = self._get(f"/cw/read/{self.ticket['ticket']}")
        self.assertEqual(reply2.status, 200)
        abort_lease = reply2.getheader('X-Cinder-Stream')
        prefix = reply2.read(4096)
        self.assertEqual(prefix, PAYLOAD[:4096])
        reply2.close()
        conn2.close()
        record = wait_until(lambda: terminal_events(self.spool, abort_lease) or None)
        self.assertEqual(len(record), 1)
        self.assertEqual(record[0]['result'], 'peer_closed')
        self.assertGreaterEqual(record[0]['sent'], 4096)
        wait_until(lambda: self.spool.credits.reads == 0)
        slot = self.spool.names.by_id[self.sealed['id']]
        self.assertEqual(slot.readers, 0)
        # 同票仍可第三次完整读取。
        conn3, reply3 = self._get(f"/cw/read/{self.ticket['ticket']}")
        self.assertEqual(reply3.status, 200)
        self.assertEqual(reply3.read(), PAYLOAD)
        reply3.close()
        conn3.close()
        wait_until(lambda: self.spool.credits.reads == 0)

    def test_http_preheader_fault_returns_503_and_settles(self):
        # 另起一个开启故障缝的实例语义：直接给当前 Disk 武装 arm 文件。
        self.spool.disk.fault_seam = True
        arm = Path(self.root) / '.cw-fault-arm.json'
        arm.write_text(json.dumps({'phase': 'read_open',
                                   'slot': self.sealed['id'], 'once': True}),
                       encoding='utf-8')
        conn, reply = self._get(f"/cw/read/{self.ticket['ticket']}")
        self.assertEqual(reply.status, 503)
        payload = json.loads(reply.read().decode())
        self.assertEqual(payload['error'], 'volume_error')
        self.assertIsNone(reply.getheader('X-Cinder-Stream'))
        reply.close()
        conn.close()
        wait_until(lambda: any(e.get('result') == 'setup_failed'
                               for e in self.spool.events.since(0)['events']))
        self.assertEqual(self.spool.credits.reads, 0)
        self.assertEqual(self.spool.names.by_id[self.sealed['id']].readers, 0)


if __name__ == '__main__':
    unittest.main(verbosity=2)
