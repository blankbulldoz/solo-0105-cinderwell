import json


def respond(request, status, payload, mime, headers=None):
    request.send_response(status)
    request.send_header('Content-Type', mime)
    request.send_header('Content-Length', str(len(payload)))
    request.send_header('Cache-Control', 'no-store')
    for name, value in (headers or {}).items():
        request.send_header(name, str(value))
    request.end_headers()
    request.wfile.write(payload)


def json_response(request, status, value, headers=None):
    respond(request, status, json.dumps(value, ensure_ascii=False).encode(),
            'application/json; charset=utf-8', headers)
