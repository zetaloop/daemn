# daemn

Connect to local services by name on macOS, Linux and Windows. This Python service also works with the [Rust](https://github.com/zetaloop/daemn) and [Node.js](https://github.com/zetaloop/daemn/tree/main/node) clients.

`echo.py`:

```python
import daemn

with daemn.listen("echo") as listener:
    for stream in listener:
        with stream:
            for line in stream:
                stream.write(line)
```

If several clients call `activate` while `echo` is offline, only one starts `echo.py`. Each gets its own binary stream.

```python
import sys
import daemn

with daemn.activate("echo", [sys.executable, "echo.py"]) as stream:
    stream.write(b"hello\n")
    sys.stdout.buffer.write(stream.readline())
```

`daemn.connect("echo")` connects only to a running service.

Both calls return an `io.RawIOBase` stream. `read(n)` can return as soon as data arrives, even if the reply is shorter than `n` bytes.

## asyncio

```python
import asyncio
import sys
from daemn.asyncio import activate


async def main():
    reader, writer = await activate("echo", [sys.executable, "echo.py"])
    try:
        writer.write(b"hello\n")
        await writer.drain()
        sys.stdout.buffer.write(await reader.readline())
    finally:
        writer.close()
        await writer.wait_closed()


asyncio.run(main())
```

The asyncio equivalents of `stream.peer_pid()` and `stream.peer_user()` are `writer.get_extra_info("peer_pid")` and `writer.get_extra_info("peer_user")`. On Windows, account lookup is available on the server side only.

## Building from source

In [`python/`](https://github.com/zetaloop/daemn/tree/main/python), `uvx maturin build --release` writes the wheel to `target/wheels/` at the repository root.
