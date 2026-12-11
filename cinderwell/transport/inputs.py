import json
import re
from urllib.parse import parse_qs

from cinderwell.faults import Refusal


def body(request, max_size):
    length = request.headers.get('Content-Length', '')
    if not re.fullmatch(r'[0-9]{1,9}', length):
        raise Refusal(411, 'length', '请求须带有效的内容长度。')
    length = int(length)
    if not 0 < length <= max_size:
        raise Refusal(413, 'body_limit', f'单次请求体须为 1 至 {max_size} 字节。')
    content = request.rfile.read(length)
    if len(content) != length:
        raise Refusal(400, 'short_body', '请求提前结束。')
    return content


def fields(request, required):
    try:
        value = json.loads(body(request, 8192))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise Refusal(400, 'bad_json', '请求体须为 JSON 对象。') from exc
    if not isinstance(value, dict) or set(value) != set(required):
        raise Refusal(400, 'bad_fields', '请求字段与入口约定不符。')
    return value


def integer(value, low, high):
    if type(value) is not int or not low <= value <= high:
        raise Refusal(400, 'bad_integer', f'需要 {low} 至 {high} 的整数。')
    return value


def composite_manifest(request):
    """解析 POST /cw/composites 的 {ttl_ms, parts:[{ticket,start,end}]}。"""
    from cinderwell.store.composites import COMPOSITE_TTL_MAX, COMPOSITE_TTL_MIN, MAX_PARTS

    try:
        value = json.loads(body(request, 65536).decode('utf-8'))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise Refusal(400, 'bad_json', '请求体须为 JSON 对象。') from exc
    if not isinstance(value, dict) or not ({'ttl_ms', 'parts'} <= set(value)
                                          or {'ttl_ms', 'sources'} <= set(value)):
        raise Refusal(400, 'bad_fields', '组合凭证请求须包含 ttl_ms 与有序 parts（或 sources）。')
    ttl_ms = integer(value['ttl_ms'], COMPOSITE_TTL_MIN, COMPOSITE_TTL_MAX)
    raw_parts = value.get('parts', value.get('sources'))
    if not isinstance(raw_parts, list) or not 1 <= len(raw_parts) <= MAX_PARTS:
        raise Refusal(400, 'composite_parts',
                      f'组合交付须包含 1 至 {MAX_PARTS} 个有序片段。')
    parts = []
    for item in raw_parts:
        if not isinstance(item, dict):
            raise Refusal(400, 'composite_part', '每个片段须为对象。')
        token = item.get('ticket', item.get('token'))
        if type(token) is not str or not 1 <= len(token) <= 64:
            raise Refusal(400, 'bad_ticket', '片段须携带有效的源读票 token。')
        start = item.get('start', 0)
        end = item.get('end')
        if type(start) is not int or start < 0:
            raise Refusal(400, 'bad_integer', '片段起点须为非负整数。')
        if end is not None and (type(end) is not int or end <= start):
            raise Refusal(400, 'bad_integer', '片段终点须为大于起点的整数。')
        parts.append({'ticket': token, 'start': start, 'end': end})
    return ttl_ms, parts


def query_int(query, key, default=None):
    try:
        values = parse_qs(query, keep_blank_values=True, max_num_fields=8).get(key)
    except ValueError as exc:
        raise Refusal(400, 'bad_query', '查询项过多。') from exc
    if values is None:
        return default
    if len(values) != 1 or not re.fullmatch(r'[0-9]{1,16}', values[0]):
        raise Refusal(400, 'bad_query', f'{key} 须为单个非负整数。')
    return int(values[0])
