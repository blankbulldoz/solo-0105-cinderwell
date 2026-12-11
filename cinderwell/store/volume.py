import errno
import hashlib
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory


class Disk:
    """暂存卷：每个进程在自己的工作根下持有一个专属实例目录。

    ``fault_seam`` 仅在复演 / 自动化工况下由环境变量显式开启。开启后，
    驱动可在工作根放置 ``.cw-fault-arm.json`` 武装一次“响应头建立前
    开读失败”的可控 I/O 故障；默认（生产与公开示例）完全不读取该文件，
    行为与基线一致。
    """

    ARM_FILE = '.cw-fault-arm.json'

    def __init__(self, root, fault_seam=False):
        root = Path(root)
        root.mkdir(parents=True, exist_ok=True)
        self.root = root
        self.fault_seam = fault_seam
        self.arm_path = root / self.ARM_FILE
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

    def armed_open_fault(self, identity):
        """返回应注入的 OSError，或 None。武装一次后默认立即撤防。"""
        if not self.fault_seam:
            return None
        try:
            arm = json.loads(self.arm_path.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            return None
        if not isinstance(arm, dict) or arm.get('phase') != 'read_open':
            return None
        if arm.get('slot', '*') not in (identity, '*'):
            return None
        if arm.get('once', True):
            try:
                self.arm_path.unlink()
            except OSError:
                pass
        return OSError(errno.EIO,
                       f'controlled pre-header read fault for slot {identity[:8]}')

    def open(self, identity, position):
        fault = self.armed_open_fault(identity)
        if fault is not None:
            raise fault
        stream = (self.path / identity).open('rb', buffering=0)
        try:
            stream.seek(position)
        except OSError:
            stream.close()
            raise
        return stream

    def remove(self, identity):
        (self.path / identity).unlink(missing_ok=True)
