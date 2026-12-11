from time import sleep


def send_window(request, spool, token, start, end):
    transfer = spool.readers.start(token, start, end)
    window = transfer.window
    values = transfer.edition.values
    sent = 0
    result = 'failed'
    try:
        request.send_response(200)
        for name, value in {
            'Content-Type': 'application/octet-stream', 'Cache-Control': 'no-store',
            'Content-Length': window.size, 'X-Cinder-Edition': transfer.edition.number,
            'X-Cinder-Slot': transfer.slot.id, 'X-Cinder-Digest': transfer.slot.digest,
            'X-Cinder-Window': f'{window.start}:{window.end}',
        }.items():
            request.send_header(name, str(value))
        request.end_headers()
        while sent < window.size:
            piece = transfer.stream.read(min(values.chunk_bytes, window.size - sent))
            if not piece:
                break
            request.wfile.write(piece)
            sent += len(piece)
            if sent < window.size and values.pause_ms:
                sleep(values.pause_ms / 1000)
        if sent == window.size:
            result = 'complete'
    except (ConnectionError, TimeoutError):
        result = 'peer_closed'
    except OSError:
        result = 'disk_error'
    finally:
        spool.readers.finish(transfer, sent, result)


def send_composite_window(request, spool, token, start, end):
    transfer = spool.composite_readers.start(token, start, end)
    window = transfer.window
    composite = transfer.composite
    values = transfer.edition.values
    sent = 0
    result = 'failed'
    try:
        request.send_response(200)
        for name, value in {
            'Content-Type': 'application/octet-stream', 'Cache-Control': 'no-store',
            'Content-Length': window.size, 'X-Cinder-Edition': transfer.edition.number,
            'X-Cinder-Composite': composite.id, 'X-Cinder-Size': composite.size,
            'X-Cinder-Digest': composite.digest,
            'X-Cinder-Window': f'{window.start}:{window.end}',
            'X-Cinder-Parts': len(composite.parts),
            'X-Cinder-Seams': ','.join(str(part.offset) for part in composite.parts[1:]),
        }.items():
            request.send_header(name, str(value))
        request.end_headers()
        while sent < window.size:
            piece = transfer.read(min(values.chunk_bytes, window.size - sent))
            if not piece:
                break
            request.wfile.write(piece)
            sent += len(piece)
            if sent < window.size and values.pause_ms:
                sleep(values.pause_ms / 1000)
        if sent == window.size:
            result = 'complete'
    except (ConnectionError, TimeoutError):
        result = 'peer_closed'
    except OSError:
        result = 'disk_error'
    finally:
        spool.composite_readers.finish(transfer, sent, result)
