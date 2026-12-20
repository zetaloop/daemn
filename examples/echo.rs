use std::{
    env,
    io::{self, Read, Write},
    thread,
};

fn main() -> io::Result<()> {
    let args = env::args().skip(1).collect::<Vec<_>>();
    match args.as_slice() {
        [mode, name] if mode == "listen" => {
            let listener = daemn::listen(name)?;
            eprintln!("Listening on {name}");
            for stream in listener.incoming() {
                let (mut reader, mut writer) = match stream {
                    Ok(stream) => stream.split(),
                    Err(error) => {
                        eprintln!("Accept: {error}");
                        continue;
                    }
                };
                thread::spawn(move || {
                    if let Err(error) = io::copy(&mut reader, &mut writer) {
                        eprintln!("Connection: {error}");
                    }
                });
            }
        }
        [mode, name, message] if mode == "connect" => {
            let mut stream = daemn::connect(name)?;
            let request = format!("{message}\n");
            stream.write_all(request.as_bytes())?;
            let mut response = vec![0; request.len()];
            stream.read_exact(&mut response)?;
            if response != request.as_bytes() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "echo response differs from the request",
                ));
            }
            io::stdout().write_all(&response)?;
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "usage: echo listen NAME | echo connect NAME MESSAGE",
            ));
        }
    }
    Ok(())
}
