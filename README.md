# daemn

Native local IPC and background processes for Rust on macOS, Linux, and Windows.

```rust,no_run
use std::io::{self, Read, Write};

let mut stream = daemn::connect("my-service")?;
stream.write_all(b"hello")?;
let mut response = [0; 5];
stream.read_exact(&mut response)?;
# Ok::<(), io::Error>(())
```

A server binds its name and accepts independent connections:

```rust,no_run
use std::{io, thread};

let mut listener = daemn::listen("my-service")?;
for stream in listener.incoming() {
    let (mut reader, mut writer) = stream?.split();
    thread::spawn(move || io::copy(&mut reader, &mut writer));
}
# Ok::<(), io::Error>(())
```

## Names and access

Applications choose the service name. Ordinary local users within the same native namespace can connect to it. Creating another listener with the same name fails.

| Platform | Named endpoint | Data transport |
|---|---|---|
| macOS | Current Mach bootstrap domain | Anonymous Unix socket pair, transferred through fileport |
| Linux | Current network namespace | Abstract Unix stream |
| Windows | Local named-pipe namespace | Overlapped byte-mode pipe |

macOS user and GUI domains share Mach names for the same account; different accounts ordinarily have different bootstrap domains. Linux containers can have separate network namespaces. Platform sandbox and access policies also apply.

Names follow the platform's naming limits. Applications can choose separate names for workspaces, configurations, or accounts.

## Connections

`Stream` implements `Read` and `Write`. `split()` produces a `ReadHalf` and `WriteHalf` sharing the underlying handle. Each half can move to its own thread. Borrowed streams and halves also implement their respective I/O traits.

The last owner releases the connection. Dropping one half leaves the other usable. `shutdown()` explicitly ends both directions and wakes blocked I/O. Request completion and delivery acknowledgments belong to the application's protocol; dropping the writing half does not send a write-side EOF.

macOS configures both socket buffers to 64 KiB. Windows uses a separate completion event for each direction, with a shared pipe handle. Listener names and transport resources are managed by the operating system.

## Background processes

`spawn` consumes a standard `Command` and returns a standard `Child`:

```rust,no_run
use std::{
    io,
    process::{Command, Stdio},
};

let mut command = Command::new("worker");
command
    .arg("--serve")
    .stdin(Stdio::null())
    .stdout(Stdio::null())
    .stderr(Stdio::null());
let child = daemn::spawn(command)?;
println!("Started process {}", child.id());
# Ok::<(), io::Error>(())
```

Unix creates a new session. Windows applies background creation flags and requires the child to leave the caller's job hierarchy. When the caller belongs to a job, creation is suspended until the child's actual job membership is known; a prohibited creation ends before the program runs.

Arguments, environment, working directory, and standard streams come from `Command`. The caller owns the returned `Child`, including its standard exit-status collection responsibilities. `spawn` works independently of named IPC.

## On-demand services

`connect_or_spawn` connects to an existing service or starts its command:

```rust,no_run
use std::{
    io,
    process::{Command, Stdio},
};

let mut command = Command::new("worker");
command
    .arg("--serve")
    .stdin(Stdio::null())
    .stdout(Stdio::null())
    .stderr(Stdio::null());
let stream = daemn::connect_or_spawn("my-service", command)?;
# Ok::<(), io::Error>(())
```

The service opens its ordinary listener when ready to communicate. Connection success completes startup; an event-driven service can then remain silent until it has something to send. The application controls initialization and its event loop.

A temporary listener named `daemn.<name>` gives one caller ownership of a startup attempt. After acquiring it, that caller checks the service again before spawning. While starting, only this caller checks for the service every 10 ms and observes its child's exit. A child that continues running may take arbitrarily long to become available. Its exit status is collected by a background thread.

Other callers connect to the temporary listener and wait for it to close, then attempt one connection to the service. The temporary listener is released on success, failure, or coordinator exit. If the service is still unavailable, those callers receive a connection error. A later call can initiate another startup attempt.

Coordination sends no application data and uses the same public `listen`, `connect`, and `spawn` operations. Applications can compose their own flow with their own names and protocols. Names are concatenated directly and must fit the native endpoint limits. The service communicates through its own endpoint; its process lifetime is independent of the coordinating caller.

## Examples

Run the echo server in one terminal:

```sh
cargo run --example echo -- listen my-service
```

Connect from another:

```sh
cargo run --example echo -- connect my-service hello
```

Connect to a service and print its output, starting the supplied command when needed:

```sh
cargo run --example service -- my-service worker --serve
```

## License

MIT
