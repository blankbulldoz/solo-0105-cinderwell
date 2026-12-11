from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import BoundedSemaphore
from urllib.parse import urlsplit

from cinderwell.faults import Refusal
from cinderwell.transport.assets import maybe_asset
from cinderwell.transport.commands import command
from cinderwell.transport.inputs import query_int
from cinderwell.transport.observe import observe
from cinderwell.transport.responses import json_response
from cinderwell.transport.streams import send_composite_window, send_window


class SpoolServer(ThreadingHTTPServer):
    daemon_threads = False
    request_queue_size = 128

    def __init__(self, address, spool):
        self.spool = spool
        self.workers = BoundedSemaphore(128)
        super().__init__(address, Endpoint)

    def process_request(self, sock, address):
        if not self.workers.acquire(blocking=False):
            try:
                sock.settimeout(0.2)
                sock.sendall(b'HTTP/1.0 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n')
            except OSError:
                pass
            finally:
                self.shutdown_request(sock)
            return
        try:
            super().process_request(sock, address)
        except BaseException:
            self.workers.release()
            raise

    def process_request_thread(self, sock, address):
        try:
            super().process_request_thread(sock, address)
        finally:
            self.workers.release()


class Endpoint(BaseHTTPRequestHandler):
    def setup(self):
        self.headers_started = False
        self.request.settimeout(4)
        super().setup()

    def end_headers(self):
        self.headers_started = True
        super().end_headers()

    def log_message(self, format_string, *args):
        # The bounded service journal is the operational trace.
        pass

    def handle_request(self):
        spool = self.server.spool
        try:
            try:
                target = urlsplit(self.path)
            except ValueError as exc:
                raise Refusal(400, 'bad_path', '请求路径格式无效。') from exc
            parts = target.path.removeprefix('/').split('/')
            if self.command == 'GET':
                match parts:
                    case ['cw', 'read', voucher]:
                        if spool.composites.knows(voucher):
                            send_composite_window(self, spool, voucher,
                                                  query_int(target.query, 'start'),
                                                  query_int(target.query, 'end'))
                        else:
                            send_window(self, spool, voucher,
                                        query_int(target.query, 'start'),
                                        query_int(target.query, 'end'))
                        return
                    case ['cw', 'composites', token, 'read']:
                        send_composite_window(self, spool, token,
                                              query_int(target.query, 'start'),
                                              query_int(target.query, 'end'))
                        return
                    case ['cw', 'composites', token]:
                        json_response(self, 200, spool.composites.describe(token))
                        return
                observation = observe(spool, target.path, target.query)
                if observation is not None:
                    json_response(self, 200, observation)
                    return
                if maybe_asset(self, target.path):
                    return
            reply = command(self, spool, parts, target.query)
            if reply is None:
                raise Refusal(404, 'route_missing', '该操作入口不存在。')
            json_response(self, *reply)
        except Refusal as exc:
            if self.command != 'GET' or exc.status in (416, 429):
                spool.events.add('refusal', code=exc.code, status=exc.status)
            self.error_reply(exc.status, exc.code, str(exc))
        except TimeoutError:
            self.error_reply(408, 'timeout', '连接读写超时。')
        except ConnectionError:
            pass
        except OSError:
            spool.events.add('disk_error', operation=self.command)
            self.error_reply(503, 'volume_error', '暂存介质当前无法完成操作。')

    def error_reply(self, status, code, message):
        if self.headers_started:
            return
        try:
            json_response(self, status, {'error': code, 'message': message})
        except OSError:
            pass

    do_GET = handle_request
    do_POST = handle_request
    do_PUT = handle_request
