from time import sleep

from cinderwell.store.readers import (
    PHASE_BODY,
    PHASE_HEADERS,
    RESULT_COMPLETE,
    RESULT_DISK_ERROR,
    RESULT_PEER_CLOSED,
)


def send_window(request, spool, token, start, end):
    """交付一个读窗口，并在唯一出口完成归还契约。

    ``readers.start`` 失败时（票据 / 窗口 / 名额拒绝，或响应头建立前的
    介质 I/O 失败）异常直接交给 HTTP 层：入场拒绝维持原有 4xx，
    开文件 I/O 失败已在 Readers 内按 ``setup_failed`` 结算并由 HTTP 层
    维持原有 503。此处拿到的租约一定已经入场，finally 中的 ``settle``
    是它唯一的归还点。
    """
    lease = spool.readers.start(token, start, end)
    window = lease.window
    values = lease.edition.values
    sent = 0
    # 与基线一致的兜底结局：只有走完完整窗口才改记 complete，
    # 已识别的连接 / 介质异常分别改记 peer_closed / disk_error。
    result = 'failed'
    phase = PHASE_HEADERS
    try:
        request.send_response(200)
        for name, value in {
            'Content-Type': 'application/octet-stream', 'Cache-Control': 'no-store',
            'Content-Length': window.size, 'X-Cinder-Edition': lease.edition.number,
            'X-Cinder-Slot': lease.slot.id, 'X-Cinder-Digest': lease.slot.digest,
            'X-Cinder-Window': f'{window.start}:{window.end}',
            'X-Cinder-Stream': lease.lease_id,
        }.items():
            request.send_header(name, str(value))
        request.end_headers()
        phase = PHASE_BODY
        while sent < window.size:
            piece = lease.stream.read(min(values.chunk_bytes, window.size - sent))
            if not piece:
                break
            request.wfile.write(piece)
            sent += len(piece)
            if sent < window.size and values.pause_ms:
                sleep(values.pause_ms / 1000)
        if sent == window.size:
            result = RESULT_COMPLETE
        else:
            # 源文件在窗口结束前 EOF：介质内容与封存长度不一致。
            result = RESULT_DISK_ERROR
    except (ConnectionError, TimeoutError):
        # 对端在响应头刷出前或正文发送中离开，统一记为对端中断。
        result = RESULT_PEER_CLOSED
    except OSError:
        # 读源文件或写套接字的其他介质 / I/O 错误。
        result = RESULT_DISK_ERROR
    finally:
        # 幂等的共同归还契约：名额、槽引用、文件句柄与唯一终止记录。
        spool.readers.settle(lease, result, sent, phase=phase)
