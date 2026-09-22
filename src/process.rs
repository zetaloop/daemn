use std::{
    io,
    process::{Child, Command},
};

#[cfg(windows)]
windows_link::link!("ntdll.dll" "system" fn NtResumeProcess(process: windows_sys::Win32::Foundation::HANDLE) -> windows_sys::Win32::Foundation::NTSTATUS);

/// Creates a process detached from the caller's terminal session or Windows job.
///
/// Program arguments, environment, working directory, and standard streams use the supplied Command configuration. Windows process creation flags are configured for background operation.
///
/// The returned Child follows standard-library ownership and exit-status collection semantics.
pub fn spawn(mut command: Command) -> io::Result<Child> {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;

        // The callback executes after fork, where setsid and errno access are async-signal-safe.
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() == -1 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
    }
    #[cfg(windows)]
    let suspended = {
        use std::{os::windows::process::CommandExt, ptr};

        use windows_sys::Win32::System::{
            JobObjects::{
                IsProcessInJob, JOB_OBJECT_LIMIT_BREAKAWAY_OK,
                JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
                JobObjectExtendedLimitInformation, QueryInformationJobObject,
            },
            Threading::{
                CREATE_BREAKAWAY_FROM_JOB, CREATE_NEW_PROCESS_GROUP, CREATE_NO_WINDOW,
                CREATE_SUSPENDED, GetCurrentProcess,
            },
        };

        let mut flags = CREATE_NO_WINDOW | CREATE_NEW_PROCESS_GROUP;
        let mut in_job = 0;
        if unsafe { IsProcessInJob(GetCurrentProcess(), ptr::null_mut(), &raw mut in_job) } == 0 {
            return Err(io::Error::last_os_error());
        }
        if in_job != 0 {
            flags |= CREATE_SUSPENDED;
            let mut info = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
            if unsafe {
                QueryInformationJobObject(
                    ptr::null_mut(),
                    JobObjectExtendedLimitInformation,
                    (&raw mut info).cast(),
                    size_of_val(&info) as u32,
                    ptr::null_mut(),
                )
            } == 0
            {
                return Err(io::Error::last_os_error());
            }
            let limits = info.BasicLimitInformation.LimitFlags;
            if limits & JOB_OBJECT_LIMIT_SILENT_BREAKAWAY_OK == 0 {
                if limits & JOB_OBJECT_LIMIT_BREAKAWAY_OK == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "the current Windows job forbids detached child processes",
                    ));
                }
                flags |= CREATE_BREAKAWAY_FROM_JOB;
            }
        }
        command.creation_flags(flags);
        in_job != 0
    };

    let child = command.spawn()?;
    #[cfg(windows)]
    if suspended {
        use std::{os::windows::io::AsRawHandle, ptr};

        use windows_sys::Win32::{
            Foundation::RtlNtStatusToDosError, System::JobObjects::IsProcessInJob,
        };

        // Breakaway can stop at an outer job; the suspended child has not run application code.
        let mut in_job = 0;
        let failure =
            if unsafe { IsProcessInJob(child.as_raw_handle(), ptr::null_mut(), &raw mut in_job) }
                == 0
            {
                Some(io::Error::last_os_error())
            } else if in_job != 0 {
                Some(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "an outer Windows job prevents detached child processes",
                ))
            } else {
                let result = unsafe { NtResumeProcess(child.as_raw_handle()) };
                (result < 0).then(|| {
                    io::Error::from_raw_os_error(unsafe { RtlNtStatusToDosError(result) } as i32)
                })
            };
        if let Some(error) = failure {
            let mut child = child;
            child.kill()?;
            child.wait()?;
            return Err(error);
        }
    }
    Ok(child)
}
