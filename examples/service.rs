use std::{env, io};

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
    let mut stream = daemn::connect_or_spawn(&name, daemn::Daemon::new(program).args(args))?;
    eprintln!("Connected to {name}");
    io::copy(&mut stream, &mut io::stdout())?;
    Ok(())
}
