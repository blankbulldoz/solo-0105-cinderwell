"""GET /cw/receipts... 可查询的分段写入凭证只读入口。"""
from urllib.parse import parse_qs, unquote

from cinderwell.faults import Refusal
from cinderwell.store.receipts import ATTEMPT_OUTCOMES, CONTENDED
from cinderwell.transport.inputs import query_int


def _single(query, name):
    values = parse_qs(query, keep_blank_values=True, max_num_fields=16).get(name)
    if not values:
        return None
    return values[-1].strip() or None


def receipt_collection(spool, query, scope_slot=None):
    after = query_int(query, 'after', 0)
    outcome = _single(query, 'outcome')
    request_id = _single(query, 'request_id') or _single(query, 'key')
    slot_id = scope_slot or _single(query, 'slot')
    if outcome is not None and outcome not in ATTEMPT_OUTCOMES:
        raise Refusal(400, 'bad_receipt_filter',
                      'outcome 须为 accepted、replayed、contended、reused、incomplete 或 rejected。')
    if slot_id is not None and not isinstance(slot_id, str):
        raise Refusal(400, 'bad_receipt_filter', 'slot 须为槽身份。')
    return spool.receipts.collection(after=after, slot_id=slot_id,
                                     outcome=outcome, request_id=request_id)


def receipt_credential(spool, key, scope_slot=None):
    key = unquote(key)
    view = spool.receipts.credential_view(key)
    if view is None or (scope_slot is not None and view['slot_id'] != scope_slot):
        raise Refusal(404, 'receipt_missing', '没有这个请求标识对应的写入凭证。',
                      headers={'X-Cinder-Receipt-Outcome': 'unknown'})
    _enrich_slot(spool, view)
    if view['state'] == CONTENDED:
        holder = spool.receipts.accepted_covering(view['slot_id'], view['offset'],
                                                  view['length'])
        if holder is not None:
            view['holder'] = holder
    return view


def _enrich_slot(spool, view):
    slot = spool.names.by_id.get(view['slot_id'])
    with spool.lock:
        if slot is not None:
            view['slot'] = {
                'id': slot.id,
                'name': slot.name,
                'state': slot.state,
                'size': slot.size,
                'written': slot.written,
                'sha256': slot.digest,
                'busy': slot.busy,
            }
        else:
            view['slot'] = {'id': view['slot_id'], 'state': 'gone'}
