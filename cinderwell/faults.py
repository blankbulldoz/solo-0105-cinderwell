class Refusal(Exception):
    def __init__(self, status, code, message, headers=None, details=None, facts=None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.headers = headers or {}
        self.details = details or {}
        self.facts = facts or {}
