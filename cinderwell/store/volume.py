import hashlib
import os
from pathlib import Path
from tempfile import TemporaryDirectory


class Disk:
    def __init__(self, root):
        root = Path(root)
        root.mkdir(parents=True, exist_ok=True)
        self.instance = TemporaryDirectory(prefix='cw-', dir=root)
        self.path = Path(self.instance.name)

    def close(self):
        self.instance.cleanup()

    def create(self, identity):
        with (self.path / identity).open('xb'):
            pass

    def append(self, identity, offset, content):
        with (self.path / identity).open('r+b', buffering=0) as stream:
            stream.seek(offset)
            if stream.write(content) != len(content):
                raise OSError('short spool write')

    def truncate(self, identity, size):
        os.truncate(self.path / identity, size)

    def seal(self, identity):
        with (self.path / identity).open('rb') as stream:
            os.fsync(stream.fileno())
            return hashlib.file_digest(stream, 'sha256').hexdigest()

    def hash_ranges(self, ranges):
        """按给定 (身份, 起点, 终点) 列表的提交顺序计算连续 SHA-256。"""
        digest = hashlib.sha256()
        for identity, start, end in ranges:
            with (self.path / identity).open('rb', buffering=0) as stream:
                stream.seek(start)
                remaining = end - start
                while remaining > 0:
                    piece = stream.read(min(1 << 20, remaining))
                    if not piece:
                        raise OSError('range read past end of spool file')
                    digest.update(piece)
                    remaining -= len(piece)
        return digest.hexdigest()

    def open(self, identity, position):
        stream = (self.path / identity).open('rb', buffering=0)
        try:
            stream.seek(position)
        except OSError:
            stream.close()
            raise
        return stream

    def remove(self, identity):
        (self.path / identity).unlink(missing_ok=True)
