from cinderwell.control.proc_sample import process_sample
from cinderwell.control.status import snapshot
from cinderwell.transport.inputs import query_int


def observe(spool, path, query):
    if path == '/cw/status':
        return snapshot(spool)
    if path == '/cw/process':
        return process_sample(spool.disk.path)
    if path == '/cw/events':
        return spool.events.since(query_int(query, 'after', 0))
    if path == '/cw/policy':
        return spool.policy()
    if path == '/cw/policy/trials':
        return spool.trials.listing()
    if path.startswith('/cw/policy/trials/'):
        return spool.trials.show(path.removeprefix('/cw/policy/trials/'))
    return None
