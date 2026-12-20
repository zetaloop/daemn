from asyncio import to_thread
from collections.abc import Sequence
from dataclasses import KW_ONLY, dataclass
from io import IOBase
from os import PathLike

from ._native import Process, spawn

type Path = str | PathLike[str]
type Stdio = int | IOBase | None


@dataclass(frozen=True, slots=True)
class Daemon:
    """Standard streams default to the null device. Each accepts an open file or a file descriptor.

    Supplying env replaces the inherited environment.
    """

    program: Path
    args: Sequence[Path] = ()
    _: KW_ONLY
    cwd: Path | None = None
    env: dict[str, str] | None = None
    stdin: Stdio = None
    stdout: Stdio = None
    stderr: Stdio = None

    def spawn(self) -> Process:
        return spawn(self)

    async def spawn_async(self) -> Process:
        return await to_thread(self.spawn)


def command(value: Daemon | Sequence[Path]) -> Daemon:
    if isinstance(value, Daemon):
        return value
    if isinstance(value, str):
        return Daemon(value)
    if not value:
        raise ValueError("Expected a program name")
    return Daemon(value[0], value[1:])
