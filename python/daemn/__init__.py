"""Connect to local services by name and start them on demand."""

from collections.abc import Buffer, Callable, Iterator, Sequence
from contextlib import AbstractContextManager
from dataclasses import KW_ONLY, dataclass
from io import IOBase, RawIOBase
from os import PathLike
from types import TracebackType
from typing import override

from . import _native
from ._native import Process as Process
from ._native import current_user as current_user

type Path = str | PathLike[str]
type Stdio = int | IOBase | None


@dataclass(frozen=True, slots=True)
class Daemon:
    """Standard streams default to the null device. Pass an open file or its descriptor to redirect one."""

    program: Path
    args: Sequence[Path] = ()
    _: KW_ONLY
    cwd: Path | None = None
    env: dict[str, str] | None = None
    stdin: Stdio = None
    stdout: Stdio = None
    stderr: Stdio = None

    def spawn(self) -> Process:
        return _native.spawn(self)


def _command(command: Daemon | Sequence[Path]) -> Daemon:
    if isinstance(command, Daemon):
        return command
    if isinstance(command, str):
        return Daemon(command)
    if not command:
        raise ValueError("Expected a program name")
    return Daemon(command[0], command[1:])


class Stream(RawIOBase):
    """A blocking byte stream. Closing it interrupts reads and writes in both directions."""

    def __init__(self, connection: _native.Stream) -> None:
        self._connection: _native.Stream | None = connection

    @property
    def _stream(self) -> _native.Stream:
        if self._connection is None:
            raise ValueError("I/O operation on closed stream")
        return self._connection

    def peer_pid(self) -> int:
        return self._stream.peer_pid()

    def peer_user(self) -> str:
        """Return the peer's UID or SID as a string. On Windows, only the server can query it."""
        return self._stream.peer_user()

    @override
    def readable(self) -> bool:
        return True

    @override
    def writable(self) -> bool:
        return True

    @override
    def read(self, size: int | None = -1, /) -> bytes:
        if size is None or size < 0:
            return self.readall()
        return self._stream.read(size)

    @override
    def readinto(self, buffer: Buffer, /) -> int:
        with memoryview(buffer).cast("B") as view:
            if view.readonly:
                raise TypeError("Expected a writable buffer")
            data = self.read(len(view))
            view[: len(data)] = data
            return len(data)

    @override
    def write(self, data: Buffer, /) -> int:
        return self._stream.write(bytes(data))

    @override
    def close(self) -> None:
        if self._connection is not None:
            connection, self._connection = self._connection, None
            super().close()
            connection.close()


class Listener(AbstractContextManager["Listener"]):
    def __init__(self, name: str) -> None:
        self._listener: _native.Listener = _native.Listener(name)

    def accept(self) -> Stream | None:
        connection = self._listener.accept()
        return Stream(connection) if connection is not None else None

    def __iter__(self) -> Iterator[Stream]:
        while (stream := self.accept()) is not None:
            yield stream

    def close(self) -> None:
        """End iteration. Pending accept() calls return None and existing streams stay open."""
        self._listener.close()

    @override
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()


def listen(name: str) -> Listener:
    return Listener(name)


def connect(name: str) -> Stream:
    return Stream(_native.connect(name))


def activate(name: str, daemon: Daemon | Sequence[Path]) -> Stream:
    return Stream(_native.activate(name, _command(daemon)))


def activate_with(name: str, on_missing: Callable[[], Stream]) -> Stream:
    """Only the client starting the service calls on_missing. Other clients open their own connections."""
    result = _native.coordinate(name)
    if isinstance(result, _native.Stream):
        return Stream(result)
    try:
        return on_missing()
    finally:
        result.close()


def wait_for_service(name: str, process: Process) -> Stream:
    """Wait for a service started by the caller, checking for early process exit between attempts."""
    return Stream(_native.wait_for_service(name, process))
