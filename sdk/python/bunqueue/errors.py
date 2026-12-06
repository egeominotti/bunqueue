"""Exception hierarchy for the bunqueue Python SDK."""


from typing import Optional


class BunqueueError(Exception):
    """Base class for all bunqueue SDK errors."""


class ConnectionClosedError(BunqueueError):
    """The TCP connection is closed or was lost mid-command."""


class CommandTimeoutError(BunqueueError):
    """No response received for a command within the timeout."""


class CommandError(BunqueueError):
    """The server answered with ok=false; message carries the server error."""


class SerializationError(BunqueueError):
    """A command payload cannot be encoded within the wire constraints.

    Raised before anything is written when msgpack serialization fails or the
    encoded payload exceeds the protocol frame cap. Serialization failures
    retain the original error as ``__cause__``.
    """


class AuthError(BunqueueError):
    """Authentication with the server failed."""


class UnrecoverableError(BunqueueError):
    """Raise inside a Worker processor to fail the job terminally.

    Skips all remaining retry attempts and sends the job straight to the
    DLQ (mirrors ``UnrecoverableError`` in the TypeScript client).
    """


class DelayedError(BunqueueError):
    """Raise inside a Worker processor to move the job back to delayed state.

    Does not count as a failed attempt; the job is moved to delayed using an
    explicit ``delay_ms`` (if given) or the job's configured backoff delay
    (default 1000 ms), mirroring ``DelayedError`` in the TypeScript client.
    """

    def __init__(self, message: str = "Job delayed", delay_ms: Optional[int] = None) -> None:
        super().__init__(message)
        self.delay_ms = delay_ms
