from cinderwell.transport.inputs import body, fields, integer, query_int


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
        case 'POST', ['cw', 'read', ticket, 'close']:
            return 200, spool.tickets.close(ticket)
        case 'POST', ['cw', 'reap']:
            return 200, spool.reaper.sweep()
        case 'POST', ['cw', 'policy']:
            data = fields(request, ('expected', 'values'))
            expected = integer(data['expected'], 1, 2**63 - 1)
            return 200, spool.change(expected, data['values'])
        case 'POST', ['cw', 'policy', 'restore']:
            expected = integer(fields(request, ('expected',))['expected'], 1, 2**63 - 1)
            return 200, spool.change(expected, restore=True)
        case 'POST', ['cw', 'policy', 'trial']:
            data = fields(request, ('expected', 'values', 'deadline_ms'))
            expected = integer(data['expected'], 1, 2**63 - 1)
            deadline = integer(data['deadline_ms'], 40, 60000)
            return 201, spool.trials.start(expected, data['values'], deadline)
        case 'POST', ['cw', 'policy', 'trial', identity, 'withdraw']:
            return 200, spool.trials.withdraw(identity)
    return None
