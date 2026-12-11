class Refusal(Exception):
    def __init__(self, status, code, message, **facts):
        super().__init__(message)
        self.status = status
        self.code = code
        self.facts = facts
