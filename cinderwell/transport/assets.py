from pathlib import Path

from cinderwell.transport.responses import respond


WEB = Path(__file__).resolve().parents[2] / 'web'
ASSETS = {
    '/': ('index.html', 'text/html; charset=utf-8'),
    '/cw/base.css': ('base.css', 'text/css; charset=utf-8'),
    '/cw/workbench.css': ('workbench.css', 'text/css; charset=utf-8'),
    '/cw/client.js': ('client.js', 'text/javascript; charset=utf-8'),
    '/cw/paint.js': ('paint.js', 'text/javascript; charset=utf-8'),
    '/cw/actions.js': ('actions.js', 'text/javascript; charset=utf-8'),
    '/cw/receipts.js': ('receipts.js', 'text/javascript; charset=utf-8'),
    '/cw/main.js': ('main.js', 'text/javascript; charset=utf-8'),
}


def maybe_asset(request, path):
    if path not in ASSETS:
        return False
    filename, mime = ASSETS[path]
    respond(request, 200, (WEB / filename).read_bytes(), mime,
            {'Content-Security-Policy': "default-src 'self'; base-uri 'none'; frame-ancestors 'none'"})
    return True
