use std::{
    env, io,
    process::{Command, Stdio},
};

fn main() -> io::Result<()> {
    let mut args = env::args();
    args.next();
    let name = args.next().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: service NAME PROGRAM [ARGS...]",
        )
    })?;
    let program = args
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "missing service program"))?;
    let mut command = Command::new(program);
    command
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut stream = daemn::connect_or_spawn(&name, command)?;
    eprintln!("Connected to {name}");
    io::copy(&mut stream, &mut io::stdout())?;
    Ok(())
}
