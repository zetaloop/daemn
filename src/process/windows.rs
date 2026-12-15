use std::{
    collections::BTreeMap,
    ffi::{OsStr, OsString, c_void},
    fs::{File, OpenOptions},
    io,
    marker::PhantomData,
    os::windows::{
        ffi::{OsStrExt, OsStringExt},
        fs::OpenOptionsExt,
        io::{AsHandle, AsRawHandle, BorrowedHandle, FromRawHandle, OwnedHandle},
        process::ExitStatusExt,
    },
    path::{Path, PathBuf},
    process::ExitStatus,
    ptr,
};

use windows_sys::Win32::{
    Foundation::{
        DUPLICATE_SAME_ACCESS, DuplicateHandle, GENERIC_EXECUTE, GENERIC_READ, HANDLE,
        INVALID_HANDLE_VALUE, NTSTATUS, RtlNtStatusToDosError, STATUS_ACCESS_DENIED,
        STATUS_NO_MORE_ENTRIES, STATUS_PROCESS_IS_TERMINATING, WAIT_OBJECT_0, WAIT_TIMEOUT,
    },
    Security::{TOKEN_ASSIGN_PRIMARY, TOKEN_DUPLICATE, TOKEN_QUERY},
    System::{
        JobObjects::IsProcessInJob,
        Memory::{CreateFileMappingW, PAGE_EXECUTE_READ, SEC_IMAGE},
        SystemInformation::GROUP_AFFINITY,
        Threading::{
            BELOW_NORMAL_PRIORITY_CLASS, CREATE_NEW_PROCESS_GROUP, CREATE_NO_WINDOW,
            CREATE_UNICODE_ENVIRONMENT, CreateProcessW, DeleteProcThreadAttributeList,
            EXTENDED_STARTUPINFO_PRESENT, GetCurrentProcess, GetExitCodeProcess, GetPriorityClass,
            IDLE_PRIORITY_CLASS, INFINITE, InitializeProcThreadAttributeList,
            LPPROC_THREAD_ATTRIBUTE_LIST, NORMAL_PRIORITY_CLASS, OpenProcessToken,
            PROC_THREAD_ATTRIBUTE_HANDLE_LIST, PROC_THREAD_ATTRIBUTE_PARENT_PROCESS,
            PROCESS_ALL_ACCESS, PROCESS_CREATE_PROCESS, PROCESS_INFORMATION,
            PROCESS_QUERY_LIMITED_INFORMATION, STARTF_USESTDHANDLES, STARTUPINFOEXW,
            SetPriorityClass, TerminateProcess, UpdateProcThreadAttribute, WaitForSingleObject,
        },
    },
};

use super::{Daemon, Input};
windows_link::link!("kernel32.dll" "system" fn GetStdHandle(which: u32) -> HANDLE);
windows_link::link!("kernel32.dll" "system" fn CompareStringOrdinal(a: *const u16, alen: i32, b: *const u16, blen: i32, ignore_case: i32) -> i32);

windows_link::link!("ntdll.dll" "system" fn NtGetNextProcess(process: HANDLE, access: u32, attributes: u32, flags: u32, next: *mut HANDLE) -> NTSTATUS);
windows_link::link!("ntdll.dll" "system" fn NtCompareTokens(first: HANDLE, second: HANDLE, equal: *mut u8) -> NTSTATUS);
windows_link::link!("ntdll.dll" "system" fn NtCreateDebugObject(debug: *mut HANDLE, access: u32, attributes: *const c_void, flags: u32) -> NTSTATUS);
windows_link::link!("ntdll.dll" "system" fn NtCreateProcessEx(process: *mut HANDLE, access: u32, attributes: *const c_void, parent: HANDLE, flags: u32, section: HANDLE, debug: HANDLE, token: HANDLE, reserved: u32) -> NTSTATUS);
windows_link::link!("ntdll.dll" "system" fn NtQueryInformationProcess(process: HANDLE, class: u32, information: *mut c_void, size: u32, returned: *mut u32) -> NTSTATUS);
windows_link::link!("ntdll.dll" "system" fn NtSetInformationProcess(process: HANDLE, class: u32, information: *const c_void, size: u32) -> NTSTATUS);

#[derive(Debug)]
pub(super) struct Source {
    debug: OwnedHandle,
    process: OwnedHandle,
}

struct Attributes<'a> {
    buffer: Vec<usize>,
    values: PhantomData<&'a ()>,
}

impl<'a> Attributes<'a> {
    fn new() -> io::Result<Self> {
        let mut size = 0;
        unsafe { InitializeProcThreadAttributeList(ptr::null_mut(), 2, 0, &raw mut size) };
        let mut buffer = vec![0; size.div_ceil(size_of::<usize>())];
        if unsafe {
            InitializeProcThreadAttributeList(buffer.as_mut_ptr().cast(), 2, 0, &raw mut size)
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            buffer,
            values: PhantomData,
        })
    }

    fn as_ptr(&mut self) -> LPPROC_THREAD_ATTRIBUTE_LIST {
        self.buffer.as_mut_ptr().cast()
    }

    fn insert<T: ?Sized>(&mut self, attribute: usize, value: &'a T) -> io::Result<()> {
        if unsafe {
            UpdateProcThreadAttribute(
                self.as_ptr(),
                0,
                attribute,
                ptr::from_ref(value).cast(),
                size_of_val(value),
                ptr::null_mut(),
                ptr::null(),
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
}

impl Drop for Attributes<'_> {
    fn drop(&mut self) {
        unsafe { DeleteProcThreadAttributeList(self.as_ptr()) };
    }
}

impl Source {
    pub(super) fn new() -> io::Result<Self> {
        let mut handle = ptr::null_mut();
        if unsafe {
            OpenProcessToken(
                GetCurrentProcess(),
                TOKEN_QUERY | TOKEN_DUPLICATE | TOKEN_ASSIGN_PRIMARY,
                &raw mut handle,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        let token = unsafe { OwnedHandle::from_raw_handle(handle) };
        let file = OpenOptions::new()
            .access_mode(GENERIC_READ | GENERIC_EXECUTE)
            .open(std::env::current_exe()?)?;
        let handle = unsafe {
            CreateFileMappingW(
                file.as_raw_handle(),
                ptr::null(),
                SEC_IMAGE | PAGE_EXECUTE_READ,
                0,
                0,
                ptr::null(),
            )
        };
        if handle.is_null() {
            return Err(io::Error::last_os_error());
        }
        let section = unsafe { OwnedHandle::from_raw_handle(handle) };
        let mut previous: Option<OwnedHandle> = None;
        let mut failure = io::Error::new(
            io::ErrorKind::PermissionDenied,
            "no available process with a matching token",
        );
        let mut current = Some(unsafe { GetCurrentProcess() });
        loop {
            let mut handle = ptr::null_mut();
            let parent = if let Some(current) = current.take() {
                current
            } else {
                let result = unsafe {
                    NtGetNextProcess(
                        previous
                            .as_ref()
                            .map_or(ptr::null_mut(), AsRawHandle::as_raw_handle),
                        PROCESS_CREATE_PROCESS | PROCESS_QUERY_LIMITED_INFORMATION,
                        0,
                        0,
                        &raw mut handle,
                    )
                };
                if result == STATUS_NO_MORE_ENTRIES {
                    return Err(failure);
                }
                if result < 0 {
                    return Err(nt_error(result));
                }
                previous = Some(unsafe { OwnedHandle::from_raw_handle(handle) });
                handle
            };
            if unsafe { OpenProcessToken(parent, TOKEN_QUERY, &raw mut handle) } == 0 {
                continue;
            }
            let candidate = unsafe { OwnedHandle::from_raw_handle(handle) };
            let mut equal = 0;
            if unsafe {
                NtCompareTokens(
                    token.as_raw_handle(),
                    candidate.as_raw_handle(),
                    &raw mut equal,
                )
            } < 0
                || equal == 0
            {
                continue;
            }
            // The debug object owns the threadless process through DEBUG_KILL_ON_CLOSE.
            let result = unsafe { NtCreateDebugObject(&raw mut handle, 0x1f000f, ptr::null(), 1) };
            if result < 0 {
                return Err(nt_error(result));
            }
            let debug = unsafe { OwnedHandle::from_raw_handle(handle) };
            let result = unsafe {
                NtCreateProcessEx(
                    &raw mut handle,
                    PROCESS_ALL_ACCESS,
                    ptr::null(),
                    parent,
                    1, // PROCESS_CREATE_FLAGS_BREAKAWAY
                    section.as_raw_handle(),
                    debug.as_raw_handle(),
                    token.as_raw_handle(),
                    0,
                )
            };
            if result < 0 {
                failure = nt_error(result);
                if matches!(result, STATUS_ACCESS_DENIED | STATUS_PROCESS_IS_TERMINATING) {
                    continue;
                }
                return Err(failure);
            }
            let process = unsafe { OwnedHandle::from_raw_handle(handle) };
            let mut member = 0;
            if unsafe { IsProcessInJob(process.as_raw_handle(), ptr::null_mut(), &raw mut member) }
                == 0
            {
                return Err(io::Error::last_os_error());
            }
            // The threadless process exposes Jobs retained by a partial breakaway.
            if member != 0 {
                failure = io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "the process creation source retains a Windows job",
                );
                continue;
            }
            return Ok(Self { debug, process });
        }
    }

    pub(super) fn insert(&mut self, source: BorrowedHandle<'_>) -> io::Result<usize> {
        let mut handle = ptr::null_mut();
        if unsafe {
            DuplicateHandle(
                GetCurrentProcess(),
                source.as_raw_handle(),
                self.process.as_raw_handle(),
                &raw mut handle,
                0,
                1,
                DUPLICATE_SAME_ACCESS,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(handle as usize)
    }
}

fn nt_error(result: NTSTATUS) -> io::Error {
    io::Error::from_raw_os_error(unsafe { RtlNtStatusToDosError(result) } as i32)
}

#[derive(Debug)]
pub(super) struct Process {
    handle: OwnedHandle,
    pid: u32,
    status: Option<ExitStatus>,
}

impl Process {
    pub(super) fn id(&self) -> u32 {
        self.pid
    }
    pub(super) fn poll(&mut self, timeout: u32) -> io::Result<Option<ExitStatus>> {
        if self.status.is_some() {
            return Ok(self.status);
        }
        match unsafe { WaitForSingleObject(self.handle.as_raw_handle(), timeout) } {
            WAIT_TIMEOUT => Ok(None),
            WAIT_OBJECT_0 => {
                let mut code = 0;
                if unsafe { GetExitCodeProcess(self.handle.as_raw_handle(), &raw mut code) } == 0 {
                    return Err(io::Error::last_os_error());
                }
                self.status = Some(ExitStatus::from_raw(code));
                Ok(self.status)
            }
            _ => Err(io::Error::last_os_error()),
        }
    }
    pub(super) fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        self.poll(0)
    }
    pub(super) fn wait(&mut self) -> io::Result<ExitStatus> {
        Ok(self.poll(INFINITE)?.unwrap())
    }

    #[cfg(feature = "tokio")]
    pub(super) async fn wait_async(&mut self) -> io::Result<ExitStatus> {
        use ::tokio::sync::oneshot;
        use std::cell::UnsafeCell;
        use windows_sys::Win32::System::Threading::{
            CloseThreadpoolWait, CreateThreadpoolWait, DisassociateCurrentThreadFromCallback,
            PTP_CALLBACK_INSTANCE, PTP_WAIT, SetThreadpoolWait, WaitForThreadpoolWaitCallbacks,
        };

        struct Wait(PTP_WAIT);

        impl Drop for Wait {
            fn drop(&mut self) {
                unsafe {
                    SetThreadpoolWait(self.0, ptr::null_mut(), ptr::null());
                    WaitForThreadpoolWaitCallbacks(self.0, 1);
                    CloseThreadpoolWait(self.0);
                }
            }
        }

        unsafe extern "system" fn exited(
            instance: PTP_CALLBACK_INSTANCE,
            context: *mut c_void,
            _: PTP_WAIT,
            _: u32,
        ) {
            // The wait fires once. Release the context before waking the task that owns it.
            let sender = unsafe {
                (*context.cast::<Option<oneshot::Sender<()>>>())
                    .take()
                    .unwrap()
            };
            unsafe { DisassociateCurrentThreadFromCallback(instance) };
            let _ = sender.send(());
        }

        let handle = self.handle.try_clone()?;
        let (sender, receiver) = oneshot::channel::<()>();
        let context = Box::new(UnsafeCell::new(Some(sender)));
        let wait = unsafe { CreateThreadpoolWait(Some(exited), context.get().cast(), ptr::null()) };
        if wait == 0 {
            return Err(io::Error::last_os_error());
        }
        // Unregister before dropping either the context or the process handle on cancellation.
        let wait = Wait(wait);
        unsafe { SetThreadpoolWait(wait.0, handle.as_raw_handle(), ptr::null()) };
        receiver.await.map_err(io::Error::other)?;
        self.wait()
    }

    pub(super) fn kill(&mut self) -> io::Result<()> {
        if self.try_wait()?.is_some() {
            return Ok(());
        }
        if unsafe { TerminateProcess(self.handle.as_raw_handle(), 1) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
}

fn wide(value: &OsStr) -> io::Result<Vec<u16>> {
    let value: Vec<_> = value.encode_wide().collect();
    if value.contains(&0) {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    Ok(value)
}

#[derive(Eq, Debug)]
struct Key(Vec<u16>);

impl Ord for Key {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        let order = unsafe {
            CompareStringOrdinal(
                self.0.as_ptr(),
                self.0.len() as i32,
                other.0.as_ptr(),
                other.0.len() as i32,
                1,
            )
        };
        order.cmp(&2)
    }
}
impl PartialOrd for Key {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for Key {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

fn quote(value: &[u16], output: &mut Vec<u16>) {
    output.push(34);
    let mut slashes = 0;
    for &unit in value {
        if unit == 92 {
            slashes += 1;
            continue;
        }
        output.extend(std::iter::repeat_n(
            92,
            if unit == 34 { slashes * 2 + 1 } else { slashes },
        ));
        output.push(unit);
        slashes = 0;
    }
    output.extend(std::iter::repeat_n(92, slashes * 2));
    output.push(34);
}

fn executable(program: &OsStr, env: &BTreeMap<Key, Vec<u16>>) -> io::Result<PathBuf> {
    let path = Path::new(program);
    if path.components().count() > 1 || path.is_absolute() {
        if !path.is_file() && path.extension().is_none() {
            let candidate = path.with_extension("exe");
            if candidate.is_file() {
                return std::path::absolute(candidate);
            }
        }
        return std::path::absolute(path);
    }
    let mut file = path.to_owned();
    if file.extension().is_none() {
        file.set_extension("exe");
    }
    let mut dirs = vec![
        std::env::current_exe()?.parent().unwrap().to_owned(),
        std::env::current_dir()?,
    ];
    if let Some(root) = std::env::var_os("SystemRoot") {
        dirs.push(Path::new(&root).join("System32"));
        dirs.push(root.into());
    }
    if let Some(path) = env.get(&Key("PATH".encode_utf16().collect())) {
        dirs.extend(std::env::split_paths(&OsString::from_wide(path)));
    }
    for dir in dirs {
        let candidate = dir.join(&file);
        if candidate.is_file() {
            return std::path::absolute(candidate);
        }
    }
    Err(io::Error::new(
        io::ErrorKind::NotFound,
        "executable was not found",
    ))
}

pub(super) fn spawn(daemon: Daemon) -> io::Result<Process> {
    let mut env = BTreeMap::new();
    if !daemon.clear_env {
        for (key, value) in std::env::vars_os() {
            env.insert(Key(wide(&key)?), wide(&value)?);
        }
    }
    for (key, value) in daemon.command.get_envs() {
        let key = wide(key)?;
        if key.is_empty() || key.contains(&61) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        if let Some(value) = value {
            env.insert(Key(key), wide(value)?);
        } else {
            env.remove(&Key(key));
        }
    }
    let program = executable(daemon.command.get_program(), &env)?;
    let mut application = wide(program.as_os_str())?;
    let mut command = Vec::new();
    // argv[0] follows the executable-name rule; executable paths cannot contain quotes.
    command.push(34);
    command.extend_from_slice(&application);
    command.push(34);
    application.push(0);
    for arg in daemon.command.get_args() {
        command.push(32);
        quote(&wide(arg)?, &mut command);
    }
    command.push(0);
    let mut environment = Vec::new();
    for (key, value) in env {
        environment.extend(key.0);
        environment.push(61);
        environment.extend(value);
        environment.push(0);
    }
    environment.push(0);
    if environment.len() == 1 {
        environment.push(0);
    }
    let directory = daemon
        .command
        .get_current_dir()
        .map(|dir| {
            wide(dir.as_os_str()).map(|mut dir| {
                dir.push(0);
                dir
            })
        })
        .transpose()?;

    let mut source = Source::new()?;
    let parent = source.process.as_raw_handle();
    let current = unsafe { GetCurrentProcess() };
    let priority = unsafe { GetPriorityClass(current) };
    if priority == 0 {
        return Err(io::Error::last_os_error());
    }
    let priority = match priority {
        IDLE_PRIORITY_CLASS | BELOW_NORMAL_PRIORITY_CLASS => priority,
        _ => NORMAL_PRIORITY_CLASS,
    };
    if unsafe { SetPriorityClass(parent, priority) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let mut affinity = GROUP_AFFINITY::default();
    let result = unsafe {
        NtQueryInformationProcess(
            current,
            21,
            (&raw mut affinity).cast(),
            size_of_val(&affinity) as u32,
            ptr::null_mut(),
        )
    };
    if result < 0 {
        return Err(nt_error(result));
    }
    let result = unsafe {
        NtSetInformationProcess(
            parent,
            21,
            (&raw const affinity).cast(),
            size_of_val(&affinity) as u32,
        )
    };
    if result < 0 {
        return Err(nt_error(result));
    }

    let mut handles = [ptr::null_mut(); 3];
    for (index, stdio) in daemon.stdio.into_iter().enumerate() {
        let owned;
        let input = match stdio.0 {
            Input::Null => {
                owned = OpenOptions::new()
                    .read(index == 0)
                    .write(index != 0)
                    .open("NUL")?;
                owned.as_handle()
            }
            Input::Handle(handle) => {
                owned = File::from(handle);
                owned.as_handle()
            }
            Input::Inherit => {
                let handle = unsafe { GetStdHandle((-10i32 - index as i32) as u32) };
                if handle.is_null() {
                    continue;
                }
                if handle == INVALID_HANDLE_VALUE {
                    return Err(io::Error::last_os_error());
                }
                unsafe { BorrowedHandle::borrow_raw(handle) }
            }
        };
        handles[index] = source.insert(input)? as HANDLE;
    }
    let inherited: Vec<_> = handles.iter().copied().filter(|h| !h.is_null()).collect();
    let mut attributes = Attributes::new()?;
    attributes.insert(PROC_THREAD_ATTRIBUTE_PARENT_PROCESS as usize, &parent)?;
    if !inherited.is_empty() {
        attributes.insert(
            PROC_THREAD_ATTRIBUTE_HANDLE_LIST as usize,
            inherited.as_slice(),
        )?;
    }
    let mut startup = STARTUPINFOEXW::default();
    startup.StartupInfo.cb = size_of_val(&startup) as u32;
    startup.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
    [
        startup.StartupInfo.hStdInput,
        startup.StartupInfo.hStdOutput,
        startup.StartupInfo.hStdError,
    ] = handles;
    startup.lpAttributeList = attributes.as_ptr();
    let mut info = PROCESS_INFORMATION::default();
    if unsafe {
        CreateProcessW(
            application.as_ptr(),
            command.as_mut_ptr(),
            ptr::null(),
            ptr::null(),
            i32::from(!inherited.is_empty()),
            CREATE_NO_WINDOW
                | CREATE_NEW_PROCESS_GROUP
                | CREATE_UNICODE_ENVIRONMENT
                | EXTENDED_STARTUPINFO_PRESENT,
            environment.as_ptr().cast(),
            directory.as_ref().map_or(ptr::null(), |d| d.as_ptr()),
            &startup.StartupInfo,
            &raw mut info,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    let handle = unsafe { OwnedHandle::from_raw_handle(info.hProcess) };
    drop(unsafe { OwnedHandle::from_raw_handle(info.hThread) });
    drop(source.debug);
    Ok(Process {
        handle,
        pid: info.dwProcessId,
        status: None,
    })
}
