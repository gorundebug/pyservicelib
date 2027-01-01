from dataclasses import dataclass, field


class CallNotFinished(Exception):
    """The call has not yet produced an outcome."""


class CallGroupStopped(Exception):
    """Done ended the group before this call produced a result."""


class CallNotStarted(Exception):
    """The group ended before the SubStream was invoked."""

    def __init__(self, cause: BaseException, request_error: BaseException | None = None):
        super().__init__("call was not started")
        self.__cause__ = cause
        self.request_error = request_error


@dataclass
class CallResult[R]:
    """Outcome of one call; a business failure travels inside value."""

    value: R | None = None
    err: BaseException | None = field(default_factory=CallNotFinished)

    def ok(self) -> bool:
        return self.err is None
