"""Shared failures for research inputs, strategy evaluation and jobs."""


class ResearchError(ValueError):
    def __init__(self, code: str, message: str):
        self.code = code
        super().__init__(message)
