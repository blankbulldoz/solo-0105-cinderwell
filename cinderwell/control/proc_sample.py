import os
import resource
from pathlib import Path
from time import monotonic_ns


def process_sample(root):
    usage = resource.getrusage(resource.RUSAGE_SELF)
    disk = os.statvfs(root)
    sample = {'pid': os.getpid(), 'ns': monotonic_ns(),
              'cpu_user_s': usage.ru_utime, 'cpu_system_s': usage.ru_stime,
              'disk_free': disk.f_bavail * disk.f_frsize, 'proc': None}
    proc = Path('/proc/self')
    try:
        io = {key: int(value) for key, value in
              (line.split(':', 1) for line in (proc / 'io').read_text().splitlines())}
        status = dict(line.split(':', 1) for line in (proc / 'status').read_text().splitlines())
        sample['proc'] = {'io': io, 'threads': int(status['Threads']),
                          'rss_kib': int(status['VmRSS'].split()[0])}
    except (OSError, KeyError, ValueError):
        pass
    return sample
