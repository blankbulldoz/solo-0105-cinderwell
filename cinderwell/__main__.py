import argparse
import json
import os
import signal

from cinderwell.service import Spool
from cinderwell.transport.server import SpoolServer


def main():
    parser = argparse.ArgumentParser(description='运行炭槽暂存服务')
    parser.add_argument('--root', required=True, help='暂存目录')
    parser.add_argument('--port', type=int, default=8769, help='监听端口')
    parser.add_argument('--bind', default='127.0.0.1', help='监听地址')
    options = parser.parse_args()
    stopping = False

    def stop(signum, frame):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    fault_seam = os.environ.get('CINDERWELL_FAULT_SEAM') == '1'
    spool = Spool(options.root, fault_seam=fault_seam)
    try:
        with SpoolServer((options.bind, options.port), spool) as server:
            print(json.dumps({'port': server.server_port, 'instance': spool.instance}), flush=True)
            server.timeout = 0.15
            while not stopping:
                server.handle_request()
    finally:
        spool.close()


if __name__ == '__main__':
    main()
