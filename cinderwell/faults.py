class Refusal(Exception):
    def __init__(self, status, code, message, facts=None):
        super().__init__(message)
        self.status = status
        self.code = code
        # 冲突/拒绝时随回执附带的客观状态（如当前代次、在途读数），
        # 供对端在同一进程内决定下一步处置。
        self.facts = facts or {}
