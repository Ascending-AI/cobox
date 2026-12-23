"""cobox-authored commands carried with in-process refusals."""


class Refusal(Exception):
    def __init__(
        self,
        reason: str,
        next_command: str | None = None,
        *,
        fallback: bool = False,
        message: str | None = None,
    ):
        self.reason = reason
        self.next_command = next_command
        self.fallback = fallback
        if message is None:
            message = f"{reason}; next: {next_command}" if next_command else reason
        super().__init__(message)
