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
    value = json_object(request)
    if not isinstance(value, dict) or set(value) != set(required):
        raise Refusal(400, 'bad_fields', '请求字段与入口约定不符。')
    return value


def json_object(request, max_size=8192):
    try:
        value = json.loads(body(request, max_size))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise Refusal(400, 'bad_json', '请求体须为 JSON 对象。') from exc
    if not isinstance(value, dict):
        raise Refusal(400, 'bad_json', '请求体须为 JSON 对象。')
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
