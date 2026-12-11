from cinderwell.transport.inputs import body, composite_manifest, fields, integer, query_int


def command(request, spool, parts, query):
    method = request.command
    match method, parts:
        case 'POST', ['cw', 'slots']:
            data = fields(request, ('name', 'size'))
            return 201, spool.writers.start(data['name'], data['size'])
        case 'PUT', ['cw', 'drafts', identity]:
            offset = query_int(query, 'offset', 0)
            return 200, spool.writers.append(identity, offset, body(request, 262144))
        case 'POST', ['cw', 'drafts', identity, 'seal']:
            return 200, spool.writers.seal(identity)
        case 'POST', ['cw', 'drafts', identity, 'abort']:
            return 200, spool.writers.abort(identity)
        case 'POST', ['cw', 'slots', name, 'ticket']:
            ttl = integer(fields(request, ('ttl_ms',))['ttl_ms'], 100, 60000)
            return 201, spool.tickets.issue(name, ttl)
        case 'POST', ['cw', 'slots', name, 'retire']:
            return 200, spool.retire(name, fields(request, ('id',))['id'])
        case 'POST', ['cw', 'composites']:
            ttl_ms, manifest = composite_manifest(request)
            return 201, spool.composites.issue(ttl_ms, manifest)
        case 'POST', ['cw', 'composites', token, 'close']:
            return 200, spool.composites.close(token)
        case 'POST', ['cw', 'read', ticket, 'close']:
            return 200, spool.close_voucher(ticket)
        case 'POST', ['cw', 'reap']:
            return 200, spool.reaper.sweep()
        case 'POST', ['cw', 'policy']:
            data = fields(request, ('expected', 'values'))
            expected = integer(data['expected'], 1, 2**63 - 1)
            return 200, spool.change(expected, data['values'])
        case 'POST', ['cw', 'policy', 'restore']:
            expected = integer(fields(request, ('expected',))['expected'], 1, 2**63 - 1)
            return 200, spool.change(expected, restore=True)
    return None
