"""组合凭证的读流：把组合坐标窗口映射到各源槽区间并跨接缝装配。"""
from dataclasses import dataclass
from time import monotonic_ns
from typing import BinaryIO

from cinderwell.control.generations import Edition
from cinderwell.faults import Refusal
from cinderwell.store.composites import Composite
from cinderwell.store.names import Slot
from cinderwell.store.windows import Window


@dataclass(slots=True)
class Segment:
    stream: BinaryIO
    remaining: int

    def close(self):
        try:
            self.stream.close()
        except OSError:
            pass


@dataclass(slots=True)
class CompositeTransfer:
    composite: Composite
    window: Window
    edition: Edition
    segments: list[Segment]
    pins: list[Slot]
    started_ns: int

    def read(self, size):
        """返回至多 size 字节，自动跨越片段（接缝）边界。"""
        output = bytearray()
        while len(output) < size and self.segments:
            segment = self.segments[0]
            wanted = min(size - len(output), segment.remaining)
            piece = segment.stream.read(wanted)
            if not piece:
                raise OSError('组合源文件在区间结束前到达 EOF')
            output.extend(piece)
            segment.remaining -= len(piece)
            if segment.remaining == 0:
                segment.close()
                self.segments.pop(0)
        return bytes(output)

    def close_remaining(self):
        for segment in self.segments:
            segment.close()
        self.segments.clear()


class CompositeReaders:
    def __init__(self, state):
        self.state = state

    def start(self, token, start, end):
        state = self.state
        with state.lock:
            composite = state.composites.require(token)
            window = Window.within(start, end, composite.size)
            edition = state.editions.current
            state.credits.enter_read(edition.values)

            # 把组合坐标窗口切成与清单片段相交的源内区间。
            planned = []
            for part in composite.parts:
                part_begin = part.offset
                part_end = part.offset + part.size
                lo = max(window.start, part_begin)
                hi = min(window.end, part_end)
                if lo < hi:
                    local_start = part.start + (lo - part_begin)
                    planned.append((part.slot_id, local_start, local_start + (hi - lo)))

            pins = []
            opened = []
            try:
                for slot_id, local_start, local_end in planned:
                    slot = state.names.by_id.get(slot_id)
                    if slot is None:
                        raise Refusal(404, 'source_missing', '组合中的源槽身份已不可用。')
                    if slot not in pins:
                        # 整个读流期间钉住每个涉及的槽，回收器不得删除其文件。
                        slot.readers += 1
                        pins.append(slot)
                    stream = state.disk.open(slot_id, local_start)
                    opened.append(Segment(stream, local_end - local_start))
            except BaseException:
                for segment in opened:
                    segment.close()
                for slot in pins:
                    slot.readers -= 1
                state.credits.release_read()
                raise

            state.events.add('composite_read_entered', id=composite.id,
                             edition=edition.number, size=window.size,
                             window=f'{window.start}:{window.end}', parts=len(planned))
            return CompositeTransfer(composite, window, edition, opened, pins,
                                     monotonic_ns())

    def finish(self, transfer, sent, result):
        state = self.state
        transfer.close_remaining()
        with state.lock:
            for slot in transfer.pins:
                slot.readers -= 1
            state.credits.release_read()
            state.events.add('composite_read_left', id=transfer.composite.id,
                             edition=transfer.edition.number,
                             accepted=transfer.window.size, sent=sent, result=result,
                             elapsed_ns=monotonic_ns() - transfer.started_ns)
