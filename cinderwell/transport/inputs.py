import hashlib
import json
import re
from urllib.parse import parse_qs

from cinderwell.faults import Refusal

REQUEST_ID_HEADERS = (
    'X-Cinder-Request-Id',
    'Idempotency-Key',
    'X-Idempotency-Key',
    'X-Request-Id',
    'X-Cinder-Idempotency-Key',
    'X-Cinder-Receipt-Id',
)
REQUEST_ID_QUERY = ('request_id', 'idempotency_key', 'idempotency', 'receipt', 'key')
REQUEST_ID_RE = re.compile(r'[A-Za-z0-9._:-]{1,128}\Z')


def body(request, max_size):
    length = request.headers.get('Content-Length', '')
    if not re.fullmatch(r'[0-9]{1,9}', length):
        raise Refusal(411, 'length', '请求须带有效的内容长度。')
    length = int(length)
    if not 0 < length <= max_size:
        raise Refusal(413, 'body_limit', f'单次请求体须为 1 至 {max_size} 字节。')
    content = request.rfile.read(length)
    if len(content) != length:
        raise Refusal(
            400, 'short_body', '请求提前结束。',
            facts={'declared': length, 'received': len(content),
                   'prefix_sha256': hashlib.sha256(content).hexdigest() if content else None})
    return content


def request_identity(request, query):
    """Extract the caller-supplied request identity from headers or query.

    The canonical carrier is ``X-Cinder-Request-Id``; the other names are
    accepted aliases so standard idempotency clients and alternate probes work.
    """
    for name in REQUEST_ID_HEADERS:
        value = request.headers.get(name)
        if value:
            value = value.strip()
            if value:
                return normalize_request_id(value)
    try:
        params = parse_qs(query, keep_blank_values=True, max_num_fields=16)
    except ValueError as exc:
        raise Refusal(400, 'bad_query', '查询项过多。') from exc
    for name in REQUEST_ID_QUERY:
        values = params.get(name)
        if values:
            return normalize_request_id(values[-1].strip())
    return None


def normalize_request_id(value):
    if not isinstance(value, str) or not REQUEST_ID_RE.fullmatch(value):
        raise Refusal(400, 'bad_request_id',
                      '请求标识须为 1 至 128 个字母、数字、点、下划线、连字符或冒号。')
    return value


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
