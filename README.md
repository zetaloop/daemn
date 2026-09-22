# daemn

IPC and daemon processes for Rust.

Connect by name on macOS, Linux, and Windows, without socket files or fixed ports.

## Usage

An echo service, built as `worker`:

```rust,no_run
use std::{io, thread};

fn main() -> io::Result<()> {
    let mut listener = daemn::listen("my-service")?;
    for stream in listener.incoming() {
        let (mut reader, mut writer) = stream?.split();
        thread::spawn(move || io::copy(&mut reader, &mut writer));
    }
    Ok(())
}
```

Connect to it, starting `worker` when needed:

```rust,no_run
use std::{
    io::{self, Read, Write},
    process::Command,
};

fn main() -> io::Result<()> {
    let mut stream = daemn::connect_or_spawn("my-service", Command::new("worker"))?;
    stream.write_all(b"hello")?;
    let mut reply = [0; 5];
    stream.read_exact(&mut reply)?;
    Ok(())
}
```

`connect(name)` connects to an existing service. `spawn(command)` starts a detached process and returns a standard `Child`.

Streams implement `Read` and `Write`. `split()` provides owned read and write halves; `shutdown()` shuts down both directions.

[Examples](examples) · [Platform and lifecycle details](docs/behavior.md)

## License

[MIT](LICENSE)
