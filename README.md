# daemn

Rust, [Node.js](node) and [Python](python) programs can share a background service on macOS, Linux and Windows. Clients find it by name, without a socket file or a fixed port.

## Sharing a service

An echo service, compiled as `worker`:

```rust,no_run
use std::{io, thread};

fn main() -> io::Result<()> {
    let listener = daemn::listen("echo")?;
    for stream in listener.incoming() {
        let (mut reader, mut writer) = stream?.split();
        thread::spawn(move || io::copy(&mut reader, &mut writer));
    }
    Ok(())
}
```

`activate` connects to `echo`, starting `worker` if needed. If several clients call it at once, only one starts the service. Each gets its own connection, and the service keeps running after the first client exits.

```rust,no_run
use std::io::{self, BufRead, BufReader, Write};

fn main() -> io::Result<()> {
    let mut stream = daemn::activate("echo", daemn::Daemon::new("./worker"))?;
    stream.write_all(b"hello\n")?;
    let mut reply = String::new();
    BufReader::new(stream).read_line(&mut reply)?;
    print!("{reply}");
    Ok(())
}
```

A `status` or `stop` command can use `daemn::connect("echo")` to reach an existing service without starting one.

[Rust API](https://docs.rs/daemn) | [Tokio API](https://docs.rs/daemn/latest/daemn/tokio/) (`tokio` feature) | [Examples](examples)

## License

[MIT](LICENSE)
