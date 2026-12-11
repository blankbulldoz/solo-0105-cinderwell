"""同进程复演「两工人接力消费进度」的完整验收命令。

在**同一个 Linux 进程**内启动真实的炭槽 HTTP 服务（后台线程，端口由内核分配），
用 examples/client.py 的 HTTP 客户端依次跑 ``normal``（正常交班）与 ``chaos``
（交班撞上迟到旧工人确认 + socket 中断）两种工况，并实测任务给出的硬指标：

* 接班请求 -> 查到可靠续读起点 ``resume``：单次 <= 200 ms；
* ``GET /cw/process`` 顺序采样 p95 <= 60 ms；
* 257024 字节槽、4 KiB 分块 / 8 ms 块等待、交班前断连、同名换内容仍读原身份、
  连续前缀不回退、未证实缺口不被越过、最终字节与分段确认对账一致。

用法：

    python3 examples/relay_handoff.py                # 两种工况 + 121 次进程采样
    python3 examples/relay_handoff.py --samples 201
    python3 examples/relay_handoff.py --modes normal

退出码 0 表示全部断言与阈值通过；否则打印失败原因并以非零码退出。
"""

import argparse
import json
import os
import sys
import threading
import traceback
from tempfile import TemporaryDirectory
from pathlib import Path

EXAMPLES_DIR = Path(__file__).resolve().parent
ROOT = EXAMPLES_DIR.parents[0]
sys.path.insert(0, str(EXAMPLES_DIR))
sys.path.insert(0, str(ROOT))

from client import Client  # noqa: E402
from relay_flow import (  # noqa: E402
    PROCESS_P95_LIMIT_MS,
    RESUME_LIMIT_MS,
    measure_process_p95,
    run_relay,
)
from cinderwell.service import Spool  # noqa: E402
from cinderwell.transport.server import SpoolServer  # noqa: E402


class InProcessCinderwell:
    """在当前进程的后台线程里运行 SpoolServer，/cw/process 因而采样本进程。"""

    def __init__(self, root):
        self.spool = Spool(root)
        try:
            self.server = SpoolServer(('127.0.0.1', 0), self.spool)
        except BaseException:
            self.spool.close()  # 否则回收线程是非守护线程，会拖住进程退出
            raise
        self.thread = threading.Thread(
            target=self.server.serve_forever, name='cw-inproc-http', daemon=True)

    def start(self):
        self.thread.start()
        return Client(self.server.server_port)

    def stop(self):
        try:
            self.server.shutdown()
            self.server.server_close()
        finally:
            self.spool.close()
            self.thread.join(timeout=5)


def main():
    parser = argparse.ArgumentParser(description='炭槽两工人接力消费进度同进程验收')
    parser.add_argument('--samples', type=int, default=121,
                        help='GET /cw/process 采样次数（默认 121，取最近秩 p95）')
    parser.add_argument('--modes', default='normal,chaos',
                        help='逗号分隔的工况：normal 与 chaos')
    args = parser.parse_args()
    modes = [item.strip() for item in args.modes.split(',') if item.strip()]
    for mode in modes:
        if mode not in ('normal', 'chaos'):
            parser.error(f'未知工况 {mode!r}，只支持 normal、chaos')
    if args.samples < 20:
        parser.error('--samples 至少 20')

    report = {'ok': False, 'pid': os.getpid(), 'modes': modes, 'reports': {}}
    with TemporaryDirectory(prefix='cw-relay-root-') as root_dir:
        harness = InProcessCinderwell(root_dir)
        client = harness.start()
        try:
            process_probe = client.get('process')
            assert process_probe['pid'] == os.getpid(), (
                '同进程验收要求服务与驱动共享 PID', process_probe['pid'], os.getpid())
            report['server_pid'] = process_probe['pid']

            for mode in modes:
                print(f'[relay] === 工况 {mode} 开始 ===', flush=True)
                result = run_relay(client, mode)
                report['reports'][mode] = result
                h = result['handoff']
                print(f"[relay] {mode}: 接班续读起点={h['resume']} "
                      f"查询耗时={h['resume_lookup_ms']}ms (<= {RESUME_LIMIT_MS}ms)；"
                      f"交班前中断 sent="
                      f"{result['pre_handoff_interrupt']['server_sent_bytes']}；"
                      f"最终 resume={result['successor']['final_resume']}；"
                      f"对账={result['reconciliation']['all_bytes_match']}", flush=True)
                if mode == 'chaos':
                    c = result['collision']
                    print(f"[relay] chaos: 迟到确认重放={c['late_replays']}，"
                          f"缺口断连服务端 sent={c['gap_interrupt_server_sent']}，"
                          f"断后 resume 仍为 16384（断言在流程内）", flush=True)

            p95 = measure_process_p95(client, args.samples)
            report['process_sampling'] = p95
            print(f"[relay] /cw/process {p95['samples']} 次采样 "
                  f"p95={p95['p95_ms']}ms max={p95['max_ms']}ms "
                  f"mean={p95['mean_ms']}ms (<= {PROCESS_P95_LIMIT_MS}ms)", flush=True)

            # ---- 正常交班 vs 碰撞交班对照：规范锚点必须完全一致 -------------
            normal = report['reports']['normal']
            chaos = report['reports']['chaos']
            contrast = {
                'worker1_resume': normal['handoff']['resume'],
                'gap_filled_resume': normal['successor']['resume_after_gap'],
                'final_resume': normal['successor']['final_resume'],
                'chaos_late_replays': chaos['collision']['late_replays'],
                'chaos_gap_interrupt_sent': chaos['collision']['gap_interrupt_server_sent'],
                'pre_handoff_interrupt_both': [
                    normal['pre_handoff_interrupt']['result'],
                    chaos['pre_handoff_interrupt']['result']],
            }
            assert normal['handoff']['resume'] == chaos['handoff']['resume'] == 16384
            assert normal['successor']['resume_after_gap'] == \
                chaos['successor']['resume_after_gap'] == 48 * 1024
            assert normal['successor']['final_resume'] == \
                chaos['successor']['final_resume'] == report['reports']['normal']['size']
            assert normal['reconciliation']['all_bytes_match']
            assert chaos['reconciliation']['all_bytes_match']
            assert all(r == 'peer_closed' for r in contrast['pre_handoff_interrupt_both'])
            assert chaos['collision']['late_replays'] == 2
            assert chaos['collision']['gap_interrupt_server_sent'] < 16 * 1024
            # 两种工况的前缀序列都必须单调不减，且碰撞工况在断连后多停留一次 16384。
            assert normal['reconciliation']['resume_monotonic'] == sorted(
                normal['reconciliation']['resume_monotonic'])
            assert chaos['reconciliation']['resume_monotonic'] == sorted(
                chaos['reconciliation']['resume_monotonic'])
            assert chaos['reconciliation']['resume_monotonic'].count(16384) >= 4
            report['contrast'] = contrast
            print(f"[relay] 对照一致：两工况起点 16384 -> 补缺口后 49152 -> 终态 "
                  f"{contrast['final_resume']}；碰撞额外证据 {contrast['chaos_late_replays']} 次迟到重放、"
                  f"缺口断连 sent={contrast['chaos_gap_interrupt_sent']}", flush=True)

            for mode, result in report['reports'].items():
                assert result['handoff']['within_200ms'], (
                    mode, '接班续读起点查询超过 200ms', result['handoff'])
                assert result['reconciliation']['all_bytes_match']
                seq = result['reconciliation']['resume_monotonic']
                assert seq == sorted(seq), (mode, '连续前缀回退', seq)
            assert p95['p95_ms'] <= PROCESS_P95_LIMIT_MS, (
                '进程采样 p95 超阈', p95['p95_ms'])
            assert p95['pid'] == os.getpid()

            report['ok'] = True
            print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
            print('RELAY_HANDOFF_OK', flush=True)
            return 0
        except Exception as exc:
            report['error'] = repr(exc)
            report['traceback'] = traceback.format_exc()
            print(json.dumps(report, ensure_ascii=False, indent=2), file=sys.stderr,
                  flush=True)
            print(f'RELAY_HANDOFF_FAIL: {exc}', file=sys.stderr, flush=True)
            return 1
        finally:
            harness.stop()


if __name__ == '__main__':
    sys.exit(main())
