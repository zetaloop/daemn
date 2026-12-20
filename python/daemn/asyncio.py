"""Local services with asyncio streams."""

from asyncio import (
    Future,
    StreamReader,
    StreamReaderProtocol,
    StreamWriter,
    Transport,
    get_running_loop,
)
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import AbstractAsyncContextManager
from types import TracebackType
from typing import override

from ._native import (
    AsyncListener,
    AsyncStream,
    Process,
    activate_async,
    connect_async,
    coordinate_async,
    wait_for_service_async,
)
from ._process import Daemon, Path, command

type Connection = tuple[StreamReader, StreamWriter]


class _Transport(Transport):
    def __init__(self, stream: AsyncStream, protocol: StreamReaderProtocol) -> None:
        super().__init__()
        self._stream: AsyncStream = stream
        self._protocol: StreamReaderProtocol = protocol
        self._closing: bool = False
        self._closed: bool = False
        self._paused: bool = False
        self._reading: bool = False
        self._eof: bool = False
        self._writing: int = 0
        self._pending: bytearray = bytearray()
        self._backpressure: bool = False
        self._low: int
        self._high: int
        self.set_write_buffer_limits()
        protocol.connection_made(self)
        self._read()

    @override
    def get_extra_info(self, name: str, default: object = None) -> object:
        if name == "peer_pid":
            return self._stream.peer_pid()
        if name == "peer_user":
            return self._stream.peer_user()
        return default

    @override
    def get_protocol(self) -> StreamReaderProtocol:
        return self._protocol

    @override
    def is_reading(self) -> bool:
        return not (self._closing or self._paused or self._eof)

    @override
    def pause_reading(self) -> None:
        self._paused = True

    @override
    def resume_reading(self) -> None:
        self._paused = False
        self._read()

    def _read(self) -> None:
        if self.is_reading() and not self._reading:
            self._reading = True
            self._stream.read(65536).add_done_callback(self._received)

    def _received(self, result: Future[bytes]) -> None:
        self._reading = False
        if error := result.exception():
            self._finish(error)
            return
        if self._closing:
            return
        data = result.result()
        if data:
            self._protocol.data_received(data)
            self._read()
        else:
            self._eof = True
            if not self._protocol.eof_received():
                self.close()

    @override
    def can_write_eof(self) -> bool:
        return False

    @override
    def get_write_buffer_size(self) -> int:
        return self._writing + len(self._pending)

    @override
    def get_write_buffer_limits(self) -> tuple[int, int]:
        return self._low, self._high

    @override
    def set_write_buffer_limits(
        self, high: int | None = None, low: int | None = None
    ) -> None:
        if high is None:
            high = 65536 if low is None else low * 4
        if low is None:
            low = high // 4
        if not 0 <= low <= high:
            raise ValueError("Expected 0 <= low <= high")
        self._low, self._high = low, high
        self._flow_control()

    def _flow_control(self) -> None:
        size = self.get_write_buffer_size()
        if not self._backpressure and size > self._high:
            self._backpressure = True
            self._protocol.pause_writing()
        elif self._backpressure and size <= self._low:
            self._backpressure = False
            self._protocol.resume_writing()

    @override
    def write(self, data: bytes | bytearray | memoryview) -> None:
        if self._closing:
            raise ConnectionError("Connection closed")
        if not data:
            return
        if self._writing:
            self._pending.extend(data)
        else:
            self._send(bytes(data))
        self._flow_control()

    def _send(self, data: bytes) -> None:
        self._writing = len(data)
        self._stream.write(data).add_done_callback(self._sent)

    def _sent(self, result: Future[None]) -> None:
        self._writing = 0
        if error := result.exception():
            self._finish(error)
            return
        if self._closed:
            return
        if self._pending:
            self._send(bytes(self._pending))
            self._pending.clear()
        elif self._closing:
            self._stream.shutdown().add_done_callback(self._shutdown)
        self._flow_control()

    @override
    def is_closing(self) -> bool:
        return self._closing

    @override
    def close(self) -> None:
        if not self._closing:
            self._closing = True
            if not self._writing:
                self._stream.shutdown().add_done_callback(self._shutdown)

    def _shutdown(self, result: Future[None]) -> None:
        self._finish(result.exception())

    @override
    def abort(self) -> None:
        self._finish(ConnectionAbortedError("Connection aborted"))

    def _finish(self, error: BaseException | None) -> None:
        if self._closed:
            return
        self._closing = self._closed = True
        self._pending.clear()
        if error is None:
            self._protocol.connection_lost(None)
        elif isinstance(error, Exception):
            try:
                self._stream.abort()
            finally:
                self._protocol.connection_lost(error)
        else:
            raise error


def _streams(stream: AsyncStream) -> Connection:
    loop = get_running_loop()
    reader = StreamReader()
    protocol = StreamReaderProtocol(reader)
    transport = _Transport(stream, protocol)
    return reader, StreamWriter(transport, protocol, reader, loop)


class Listener(AbstractAsyncContextManager["Listener"]):
    def __init__(self, name: str) -> None:
        self._listener: AsyncListener = AsyncListener(name)

    async def accept(self) -> Connection | None:
        connection = await self._listener.accept()
        return _streams(connection) if connection is not None else None

    async def __aiter__(self) -> AsyncIterator[Connection]:
        while (connection := await self.accept()) is not None:
            yield connection

    def close(self) -> None:
        """End iteration. Pending accept() calls return None and existing streams stay open."""
        self._listener.close()

    @override
    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()


def listen(name: str) -> Listener:
    return Listener(name)


async def connect(name: str) -> Connection:
    return _streams(await connect_async(name))


async def activate(name: str, daemon: Daemon | Sequence[Path]) -> Connection:
    """Concurrent callers share one startup attempt. A daemon that has already started keeps running if the task is cancelled."""
    return _streams(await activate_async(name, command(daemon)))


async def activate_with(
    name: str, on_missing: Callable[[], Awaitable[Connection]]
) -> Connection:
    """Only the client starting the service awaits on_missing(). Other clients open their own connections."""
    result = await coordinate_async(name)
    if isinstance(result, AsyncStream):
        return _streams(result)
    try:
        return await on_missing()
    finally:
        result.close()


async def wait_for_service(name: str, process: Process) -> Connection:
    """Wait for a service started by the caller, checking for early process exit between attempts."""
    return _streams(await wait_for_service_async(name, process))
