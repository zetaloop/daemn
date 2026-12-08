use std::{env, io};

fn main() -> io::Result<()> {
    let mut args = env::args_os().skip(1);
    let program = args.next().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: spawn PROGRAM [ARGS...]",
        )
    })?;
    let child = daemn::Daemon::new(program).args(args).spawn()?;
    println!("{}", child.id());
    Ok(())
}
