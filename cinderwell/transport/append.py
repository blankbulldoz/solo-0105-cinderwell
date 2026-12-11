"""PUT /cw/drafts/{id} 的分段写入入口（含请求身份与断连留痕）。"""
from cinderwell.faults import Refusal
from cinderwell.transport.inputs import body, query_int, request_identity

APPEND_LIMIT = 262144


def handle_append(request, spool, identity, query):
    offset = query_int(query, 'offset', 0)
    key = request_identity(request, query)
    try:
        content = body(request, APPEND_LIMIT)
    except Refusal as exc:
        # 只送完部分请求体就断开：留一条 incomplete 尝试痕迹，但不生成有效凭证。
        if key is not None and exc.code == 'short_body':
            facts = exc.facts or {}
            spool.receipts.record_incomplete(
                key, identity, offset=offset,
                declared=facts.get('declared'), received=facts.get('received'),
                prefix_sha256=facts.get('prefix_sha256'))
            spool.events.add('receipt_incomplete', request_id=key, id=identity,
                             offset=offset, declared=facts.get('declared'),
                             received=facts.get('received'))
        raise
    payload = spool.writers.append(identity, offset, content, request_id=key)
    headers = {}
    if key is not None:
        headers['X-Cinder-Request-Id'] = key
        headers['X-Cinder-Receipt'] = 'replayed' if payload.get('idempotent_replay') else 'accepted'
    return 200, payload, headers
