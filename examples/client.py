import http.client
import json
import os
from pathlib import Path
import select
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import monotonic, sleep


ROOT = Path(__file__).resolve().parents[1]


class Client:
    def __init__(self, port):
        self.port = port

    def begin(self, method, path, data=None):
        connection = http.client.HTTPConnection('127.0.0.1', self.port, timeout=4)
        if isinstance(data, dict):
            data = json.dumps(data).encode()
        try:
            connection.request(method, '/cw/' + path, body=data)
            reply = connection.getresponse()
        except BaseException:
            connection.close()
            raise
        return connection, reply

    def call(self, method, path, data=None, status=200):
        connection, reply = self.begin(method, path, data)
        try:
            payload = reply.read()
            if reply.getheader('Content-Type', '').startswith('application/json'):
                payload = json.loads(payload)
            assert reply.status == status, (method, path, reply.status, payload)
            return payload
        finally:
            connection.close()

    def get(self, path, status=200):
        return self.call('GET', path, status=status)

    def post(self, path, data=None, status=200):
        return self.call('POST', path, data, status)

    def patch(self, **settings):
        policy = self.get('policy')
        return self.post('policy', {'expected': policy['edition'], 'values': policy['values'] | settings})

    def trial(self, values, deadline_ms, expected=None, status=201):
        policy = self.get('policy')
        return self.post('policy/trial', {
            'expected': policy['edition'] if expected is None else expected,
            'values': policy['values'] | values, 'deadline_ms': deadline_ms}, status)

    def trial_state(self, identity, status=200):
        return self.get(f'policy/trials/{identity}', status)

    def withdraw(self, identity, status=200):
        return self.post(f'policy/trial/{identity}/withdraw', status=status)

    def draft(self, name, size, status=201):
        return self.post('slots', {'name': name, 'size': size}, status)

    def put(self, slot, content, offset=0, status=200):
        return self.call('PUT', f'drafts/{slot["id"]}?offset={offset}', content, status)

    def sealed(self, name, content):
        slot = self.draft(name, len(content))
        for offset in range(0, len(content), 262144):
            self.put(slot, content[offset:offset + 262144], offset)
        return self.post(f'drafts/{slot["id"]}/seal')

    def ticket(self, name, ttl=6000, status=201):
        return self.post(f'slots/{name}/ticket', {'ttl_ms': ttl}, status)

    def retire(self, slot, status=200):
        return self.post(f'slots/{slot["name"]}/retire', {'id': slot['id']}, status)

    def close(self, token):
        return self.post(f'read/{token["ticket"]}/close')

    def pull(self, token, window='', status=200):
        return self.get(f'read/{token["ticket"]}{window}', status)


def wait_for(predicate, timeout=2.5):
    until = monotonic() + timeout
    while monotonic() < until:
        value = predicate()
        if value:
            return value
        sleep(0.005)
    raise TimeoutError('复演等待条件超时')


class Running:
    def __enter__(self):
        self.temp = TemporaryDirectory(prefix='cw-walk-')
        env = dict(os.environ, PYTHONDONTWRITEBYTECODE='1')
        self.process = subprocess.Popen([sys.executable, '-m', 'cinderwell', '--root', self.temp.name,
                                         '--port', '0'], cwd=ROOT, stdout=subprocess.PIPE, env=env)
        try:
            if not select.select([self.process.stdout], [], [], 4)[0]:
                raise TimeoutError('服务启动超时')
            info = json.loads(self.process.stdout.readline())
            self.client = Client(info['port'])
            return self.client
        except BaseException:
            self.__exit__(None, None, None)
            raise

    def __exit__(self, kind, value, trace):
        self.process.terminate()
        try:
            self.process.wait(timeout=8)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()
        finally:
            self.process.stdout.close()
            self.temp.cleanup()
