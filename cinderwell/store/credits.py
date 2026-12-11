from cinderwell.faults import Refusal


class Credits:
    def __init__(self):
        self.bytes = 0
        self.slots = 0
        self.reads = 0

    def require_slot(self, size, policy):
        if self.slots >= 512 or self.bytes + size > policy.limit_bytes:
            raise Refusal(429, 'space_limit', '暂存占额不足，请等待回收后再接纳。')

    def reserve(self, size):
        self.bytes += size
        self.slots += 1

    def release(self, size):
        self.bytes -= size
        self.slots -= 1

    def enter_read(self, policy, edition=None):
        if self.reads >= policy.max_reads:
            raise Refusal(
                429, 'read_limit', '读流名额已满，请稍后再读。',
                {'current_edition': edition, 'active_reads': self.reads,
                 'max_reads': policy.max_reads,
                 'next_action': '等待在途读流结束（GET /cw/status 观察 active_reads 下降）后，'
                                '在同一进程内用原读票重试短读；无需重新开槽或重启进程。',
                 'process_state': 'same_process'},
            )
        self.reads += 1

    def release_read(self):
        self.reads -= 1
