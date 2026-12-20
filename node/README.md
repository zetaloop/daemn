# daemn

Connect to local services by name on macOS, Linux and Windows. This Node.js service also works with the [Rust](https://github.com/zetaloop/daemn) and [Python](https://github.com/zetaloop/daemn/tree/main/python) clients.

`echo.mjs`:

```js
import { listen } from "daemn";

using listener = listen("echo");
for await (const stream of listener) {
  stream.pipe(stream);
}
```

If several clients call `activate` while `echo` is offline, only one starts `echo.mjs`. Each gets its own `Duplex` stream.

```js
import { once } from "node:events";
import { createInterface } from "node:readline";
import { activate } from "daemn";

const stream = await activate("echo", [process.execPath, "echo.mjs"]);
const lines = createInterface({ input: stream });
stream.write("hello\n");
const [reply] = await once(lines, "line");
console.log(reply);
stream.end();
```

`connect("echo")` connects only to a running service.

`stream.end()` closes both directions after pending writes finish. `stream.destroy()` interrupts pending I/O.

## Custom startup

With `activateWith`, only the client starting the service opens `echo.log`:

```js
import { open } from "node:fs/promises";
import { activateWith, Daemon, waitForService } from "daemn";

const stream = await activateWith("echo", async () => {
  await using log = await open("echo.log", "a");
  const child = await new Daemon(process.execPath, ["echo.mjs"], { stderr: log.fd }).spawn();
  return waitForService("echo", child);
});
stream.end();
```

## Building from source

Run `pnpm install && pnpm build && pnpm pack` in [`node/`](https://github.com/zetaloop/daemn/tree/main/node). The tarball includes the native binaries in `dist/`.
