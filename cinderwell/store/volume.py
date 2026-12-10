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
