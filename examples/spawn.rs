use std::{
    env, io,
    process::{Command, Stdio},
};

fn main() -> io::Result<()> {
    let mut args = env::args_os().skip(1);
    let program = args.next().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: spawn PROGRAM [ARGS...]",
        )
    })?;
    let mut command = Command::new(program);
    command
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let child = daemn::spawn(command)?;
    println!("{}", child.id());
    Ok(())
}
