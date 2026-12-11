"""读流生命周期：入场租约、统一归还契约与唯一终止记录。

一次读交付在同一处完成责任交接，三个结局共用同一条归还路径：

``complete``      窗口声明的全部字节都已写入套接字（普通结束）。
``peer_closed``   对端提前关闭或重置连接（响应头建立前或正文发送中）。
``setup_failed``  响应头尚未建立时的介质 / 可控 I/O 失败（如开文件失败）。
``disk_error``    响应已建立后，读源文件或写套接字遇到的非连接类 OSError。

契约保证：

* 每次成功入场（票据、身份、窗口、读名额全部通过）得到一个 ``Transfer``
  租约，携带固定的策略代次快照与可关联的 ``lease_id``；
* ``settle`` 幂等：读名额（``Credits.reads``）只归还一次、槽引用
  （``Slot.readers``）只递减一次、卷文件只关闭一次；
* 每个入场租约恰好产生一条 ``read_left`` 终止记录，记录结局、已发送
  字节、阶段与耗时；入场前被拒绝（4xx）不产生租约，也不产生终止记录；
* 入场阶段打开卷文件失败时，同样经过该契约以 ``setup_failed`` 归还
  已预留的读名额并落一条终止记录，随后把 OSError 上交 HTTP 层维持
  原有 503 行为。

``lease_id`` 同时通过 ``X-Cinder-Stream`` 响应头回给客户端，使另一种
客户端可以把自己的连接与事件窗口里的唯一终止记录一一对应。
"""
from dataclasses import dataclass, field
from time import monotonic_ns
from typing import BinaryIO
from uuid import uuid4

from cinderwell.control.generations import Edition
from cinderwell.store.names import Slot
from cinderwell.store.windows import Window

RESULT_COMPLETE = 'complete'
RESULT_PEER_CLOSED = 'peer_closed'
RESULT_SETUP_FAILED = 'setup_failed'
RESULT_DISK_ERROR = 'disk_error'

TERMINAL_RESULTS = (
    RESULT_COMPLETE,
    RESULT_PEER_CLOSED,
    RESULT_SETUP_FAILED,
    RESULT_DISK_ERROR,
)

PHASE_OPEN = 'open'
PHASE_HEADERS = 'headers'
PHASE_BODY = 'body'


@dataclass(slots=True)
class Transfer:
    """一次已入场读流的全部责任凭证。

    位置字段顺序与基线保持一致，旧调用方仍可按
    ``Transfer(slot, window, edition, stream, started_ns)`` 构造。
    """

    slot: Slot
    window: Window
    edition: Edition
    stream: BinaryIO | None
    started_ns: int
    lease_id: str = field(default_factory=lambda: uuid4().hex[:12])
    ticket: str | None = None
    # 入场时已预留读名额；成功打开文件后才登记槽引用。
    credit_held: bool = True
    slot_ref: bool = False
    settled: bool = False


class Readers:
    def __init__(self, state):
        self.state = state

    def start(self, token, start, end):
        """校验并入场，返回未结算的租约。

        票据 / 身份 / 窗口 / 读名额与卷文件打开在同一把状态锁内完成，
        因此回收线程不可能在“文件已打开、槽引用未登记”的间隙删掉对象。
        打开失败走统一契约结算为 ``setup_failed`` 后重新抛出 OSError。
        """
        state = self.state
        with state.lock:
            ticket = state.tickets.require(token)
            slot = state.names.by_id[ticket.slot_id]
            window = Window.within(start, end, slot.size)
            edition = state.editions.current
            state.credits.enter_read(edition.values)
            lease = Transfer(
                slot, window, edition, None, monotonic_ns(), ticket=token,
                credit_held=True, slot_ref=False,
            )
            try:
                lease.stream = state.disk.open(slot.id, window.start)
            except OSError as exc:
                lease.settled = True
                self._record_settlement_locked(
                    lease, RESULT_SETUP_FAILED, 0, phase=PHASE_OPEN,
                    error=type(exc).__name__, close_error=None,
                )
                raise
            lease.slot_ref = True
            slot.readers += 1
            state.events.add(
                'read_entered', id=slot.id, stream=lease.lease_id, ticket=token,
                edition=edition.number, size=window.size,
                start=window.start, end=window.end,
            )
            return lease

    def settle(self, transfer, result, sent, *, phase=PHASE_BODY, error=None):
        """唯一的归还入口，幂等。返回本次是否真正完成了结算。"""
        if transfer.settled:
            return False
        transfer.settled = True
        close_error = self._close_stream(transfer)
        with self.state.lock:
            self._record_settlement_locked(
                transfer, result, sent, phase=phase, error=error,
                close_error=close_error,
            )
        return True

    def finish(self, transfer, sent, result):
        """基线调用名的兼容入口，等价于 :meth:`settle`。"""
        return self.settle(transfer, result, sent)

    @staticmethod
    def _close_stream(transfer):
        stream = transfer.stream
        if stream is None:
            return None
        try:
            stream.close()
        except OSError as exc:
            # 关闭失败不改变交付结局，只在终止记录里留痕。
            return type(exc).__name__
        return None

    def _record_settlement_locked(self, transfer, result, sent, *,
                                  phase, error, close_error):
        """调用方持有 ``state.lock``（入场失败路径）或本方法自行加锁。"""
        state = self.state
        if transfer.slot_ref:
            transfer.slot.readers -= 1
        if transfer.credit_held:
            state.credits.release_read()
        facts = {
            'id': transfer.slot.id,
            'stream': transfer.lease_id,
            'ticket': transfer.ticket,
            'edition': transfer.edition.number,
            'accepted': transfer.window.size,
            'sent': sent,
            'result': result,
            'phase': phase,
            'elapsed_ns': monotonic_ns() - transfer.started_ns,
        }
        if error:
            facts['error'] = error
        if close_error:
            facts['close_error'] = close_error
        state.events.add('read_left', **facts)
