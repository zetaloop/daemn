use std::{
    ffi::{CStr, CString},
    io,
    mem::{self, ManuallyDrop},
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        unix::net::UnixStream,
    },
    sync::Mutex,
};

use mach2::{
    bootstrap::{
        BOOTSTRAP_MAX_NAME_LEN, BOOTSTRAP_NAME_IN_USE, BOOTSTRAP_NOT_PRIVILEGED,
        BOOTSTRAP_SERVICE_ACTIVE, BOOTSTRAP_UNKNOWN_SERVICE, bootstrap_check_in, bootstrap_look_up,
        bootstrap_port, bootstrap_strerror,
    },
    kern_return::KERN_SUCCESS,
    mach_port::{
        mach_port_allocate, mach_port_deallocate, mach_port_insert_right, mach_port_mod_refs,
    },
    message::{
        MACH_MSG_MASK, MACH_MSG_PORT_DESCRIPTOR, MACH_MSG_TIMEOUT_NONE, MACH_MSG_TYPE_COPY_SEND,
        MACH_MSG_TYPE_MAKE_SEND, MACH_MSG_TYPE_MAKE_SEND_ONCE, MACH_MSG_TYPE_MOVE_SEND,
        MACH_MSG_TYPE_MOVE_SEND_ONCE, MACH_MSGH_BITS, MACH_MSGH_BITS_COMPLEX,
        MACH_MSGH_BITS_LOCAL_MASK, MACH_MSGH_BITS_REMOTE_MASK, MACH_RCV_BODY_ERROR, MACH_RCV_MSG,
        MACH_SEND_INVALID_DEST, MACH_SEND_MSG, audit_token_t, mach_msg, mach_msg_audit_trailer_t,
        mach_msg_body_t, mach_msg_destroy, mach_msg_header_t, mach_msg_port_descriptor_t,
    },
    notify::MACH_NOTIFY_SEND_ONCE,
    port::{MACH_PORT_NULL, MACH_PORT_RIGHT_RECEIVE, mach_port_t},
    traps::mach_task_self,
};

pub(crate) type Stream = UnixStream;

#[cfg(feature = "tokio")]
#[path = "tokio/macos.rs"]
pub(crate) mod asynchronous;

pub(crate) fn kqueue(event: libc::kevent) -> io::Result<OwnedFd> {
    let fd = unsafe { libc::kqueue() };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    let fd = unsafe { OwnedFd::from_raw_fd(fd) };
    if unsafe {
        libc::kevent(
            fd.as_raw_fd(),
            &event,
            1,
            std::ptr::null_mut(),
            0,
            std::ptr::null(),
        )
    } < 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(fd)
}

#[link(name = "bsm")]
unsafe extern "C" {
    fn audit_token_to_euid(token: audit_token_t) -> libc::uid_t;
    fn audit_token_to_pid(token: audit_token_t) -> libc::pid_t;
}

unsafe extern "C" {
    fn fileport_makeport(fd: libc::c_int, port: *mut mach_port_t) -> libc::c_int;
    fn fileport_makefd(port: mach_port_t) -> libc::c_int;
}

#[derive(Debug)]
struct ReceiveRight(mach_port_t);

impl Drop for ReceiveRight {
    fn drop(&mut self) {
        self.release();
    }
}

impl ReceiveRight {
    fn new() -> io::Result<Self> {
        let mut port = MACH_PORT_NULL;
        let result =
            unsafe { mach_port_allocate(mach_task_self(), MACH_PORT_RIGHT_RECEIVE, &raw mut port) };
        if result != KERN_SUCCESS {
            return Err(mach_error(result));
        }
        Ok(Self(port))
    }
    fn release(&self) -> i32 {
        unsafe { mach_port_mod_refs(mach_task_self(), self.0, MACH_PORT_RIGHT_RECEIVE, -1) }
    }
}

#[derive(Debug)]
struct SendRight(mach_port_t);

impl Drop for SendRight {
    fn drop(&mut self) {
        unsafe {
            mach_port_deallocate(mach_task_self(), self.0);
        }
    }
}

#[repr(C)]
#[derive(Default)]
struct Packet {
    header: mach_msg_header_t,
    body: mach_msg_body_t,
    file: mach_msg_port_descriptor_t,
}

#[repr(C)]
#[derive(Default)]
struct Message {
    packet: Packet,
    trailer: mach_msg_audit_trailer_t,
}

impl Message {
    fn receive(port: mach_port_t, options: i32) -> io::Result<Self> {
        let mut message = ManuallyDrop::new(Self::default());
        let result = unsafe {
            mach_msg(
                &raw mut message.packet.header,
                MACH_RCV_MSG | (3 << 24) | options, // MACH_RCV_TRAILER_ELEMENTS(MACH_RCV_TRAILER_AUDIT)
                0,
                size_of::<Self>() as u32,
                port,
                MACH_MSG_TIMEOUT_NONE,
                MACH_PORT_NULL,
            )
        };
        if result != KERN_SUCCESS {
            if result & !MACH_MSG_MASK == MACH_RCV_BODY_ERROR {
                unsafe { mach_msg_destroy(&raw mut message.packet.header) };
            }
            return Err(mach_error(result));
        }
        Ok(ManuallyDrop::into_inner(message))
    }

    fn stream(&self, socket: UnixStream) -> crate::Stream {
        // The kernel appends the trailer to the actual message (the request only has a header).
        let offset = (self.packet.header.msgh_size as usize).next_multiple_of(4);
        if offset <= size_of::<Self>() - size_of::<mach_msg_audit_trailer_t>() {
            let trailer = unsafe {
                std::ptr::from_ref(self)
                    .byte_add(offset)
                    .cast::<mach_msg_audit_trailer_t>()
                    .read_unaligned()
            };
            if trailer.msgh_trailer_type == 0
                && trailer.msgh_trailer_size as usize >= size_of_val(&trailer)
            {
                let pid = unsafe { audit_token_to_pid(trailer.msgh_audit) };
                let uid = unsafe { audit_token_to_euid(trailer.msgh_audit) };
                return crate::Stream::new(socket, Ok(pid as u32), Ok(crate::User(uid)));
            }
        }
        crate::Stream::new(
            socket,
            Err(io::ErrorKind::InvalidData.into()),
            Err(io::ErrorKind::InvalidData.into()),
        )
    }

    fn send(&mut self, options: i32) -> io::Result<()> {
        let size = self.packet.header.msgh_size;
        let result = unsafe {
            mach_msg(
                &raw mut self.packet.header,
                MACH_SEND_MSG | options,
                size,
                0,
                MACH_PORT_NULL,
                MACH_MSG_TIMEOUT_NONE,
                MACH_PORT_NULL,
            )
        };
        if result != KERN_SUCCESS {
            return Err(mach_error(result));
        }
        self.packet.header = mach_msg_header_t::default();
        Ok(())
    }
}

impl Drop for Message {
    fn drop(&mut self) {
        if self.packet.header.msgh_bits != 0 {
            unsafe { mach_msg_destroy(&raw mut self.packet.header) };
        }
    }
}

#[derive(Debug)]
pub(crate) struct Listener {
    receive: Mutex<Option<ReceiveRight>>,
    name: SendRight,
}

pub(crate) fn listen(name: &str) -> io::Result<Listener> {
    let name = name_c_string(name)?;
    let mut port = MACH_PORT_NULL;
    let result = unsafe { bootstrap_check_in(bootstrap_port, name.as_ptr(), &raw mut port) };
    if result == BOOTSTRAP_NOT_PRIVILEGED && look_up(&name).is_ok() {
        return Err(io::Error::new(
            io::ErrorKind::AddrInUse,
            "endpoint name is already registered",
        ));
    }
    if result != KERN_SUCCESS {
        return Err(bootstrap_error(result));
    }
    let receive = ReceiveRight(port);
    // A send right keeps the task-local name allocated while accepts race with shutdown.
    let result =
        unsafe { mach_port_insert_right(mach_task_self(), port, port, MACH_MSG_TYPE_MAKE_SEND) };
    if result != KERN_SUCCESS {
        return Err(mach_error(result));
    }
    Ok(Listener {
        receive: Mutex::new(Some(receive)),
        name: SendRight(port),
    })
}

pub(crate) fn connect(name: &str) -> io::Result<crate::Stream> {
    let service = look_up(&name_c_string(name)?)?;
    let reply = ReceiveRight::new()?;
    request(&service, &reply).0.send(0)?;
    response(Message::receive(reply.0, 0)?)
}

struct Request(Message);

impl Drop for Request {
    fn drop(&mut self) {
        // A timed-out send returns a send-once right in the local field, which mach_msg_destroy skips.
        let header = &self.0.packet.header;
        if header.msgh_bits & MACH_MSGH_BITS_LOCAL_MASK
            == MACH_MSGH_BITS(0, MACH_MSG_TYPE_MOVE_SEND_ONCE)
        {
            unsafe { mach_port_deallocate(mach_task_self(), header.msgh_local_port) };
        }
    }
}

fn request(service: &SendRight, reply: &ReceiveRight) -> Request {
    Request(Message {
        packet: Packet {
            header: mach_msg_header_t {
                msgh_bits: MACH_MSGH_BITS(MACH_MSG_TYPE_COPY_SEND, MACH_MSG_TYPE_MAKE_SEND_ONCE),
                msgh_size: size_of::<mach_msg_header_t>() as u32,
                msgh_remote_port: service.0,
                msgh_local_port: reply.0,
                msgh_id: 1,
                ..Default::default()
            },
            ..Default::default()
        },
        ..Default::default()
    })
}

fn response(response: Message) -> io::Result<crate::Stream> {
    let packet = &response.packet;
    if packet.header.msgh_id == MACH_NOTIFY_SEND_ONCE {
        return Err(io::Error::new(
            io::ErrorKind::ConnectionAborted,
            "listener closed before accepting the connection",
        ));
    }
    if packet.header.msgh_id != 2
        || packet.header.msgh_size as usize != size_of::<Packet>()
        || packet.header.msgh_bits & MACH_MSGH_BITS_COMPLEX == 0
        || packet.body.msgh_descriptor_count != 1
        || u32::from(packet.file.type_) != MACH_MSG_PORT_DESCRIPTOR
        || u32::from(packet.file.disposition) != MACH_MSG_TYPE_MOVE_SEND
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid connection response",
        ));
    }
    let fd = unsafe { fileport_makefd(packet.file.name) };
    if fd == -1 {
        return Err(io::Error::last_os_error());
    }
    let fd = unsafe { OwnedFd::from_raw_fd(fd) };
    let mut socket_type = 0;
    let mut length = size_of_val(&socket_type) as libc::socklen_t;
    let result = unsafe {
        libc::getsockopt(
            fd.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_TYPE,
            (&raw mut socket_type).cast(),
            &raw mut length,
        )
    };
    if result != 0 {
        return Err(io::Error::last_os_error());
    }
    let mut address: libc::sockaddr_storage = unsafe { mem::zeroed() };
    let mut length = size_of_val(&address) as libc::socklen_t;
    let result =
        unsafe { libc::getsockname(fd.as_raw_fd(), (&raw mut address).cast(), &raw mut length) };
    if result != 0 {
        return Err(io::Error::last_os_error());
    }
    if socket_type != libc::SOCK_STREAM || i32::from(address.ss_family) != libc::AF_UNIX {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "connection descriptor is not a Unix stream",
        ));
    }
    Ok(response.stream(UnixStream::from(fd)))
}

impl Listener {
    pub(crate) fn accept(&self) -> io::Result<crate::Stream> {
        loop {
            if self
                .receive
                .lock()
                .expect("listener mutex poisoned")
                .is_none()
            {
                return Err(io::ErrorKind::NotConnected.into());
            }
            let request = Message::receive(self.name.0, 0);
            let receive = self.receive.lock().expect("listener mutex poisoned");
            if receive.is_none() {
                return Err(io::ErrorKind::NotConnected.into());
            }
            match answer(request?) {
                Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => continue,
                result => return result,
            }
        }
    }

    pub(crate) fn shutdown(&self) -> io::Result<()> {
        let mut receive = self.receive.lock().expect("listener mutex poisoned");
        if let Some(right) = receive.as_ref() {
            let result = right.release();
            if result != KERN_SUCCESS {
                return Err(mach_error(result));
            }
            let _ = ManuallyDrop::new(receive.take());
        }
        Ok(())
    }
}

fn answer(mut request: Message) -> io::Result<crate::Stream> {
    let header = &request.packet.header;
    if header.msgh_id != 1
        || header.msgh_size as usize != size_of::<mach_msg_header_t>()
        || header.msgh_bits & MACH_MSGH_BITS_COMPLEX != 0
        || header.msgh_bits & MACH_MSGH_BITS_REMOTE_MASK != MACH_MSG_TYPE_MOVE_SEND_ONCE
        || header.msgh_remote_port == MACH_PORT_NULL
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid connection request",
        ));
    }
    let (server, client) = UnixStream::pair()?;
    for stream in [&server, &client] {
        let capacity: libc::c_int = 65_536;
        for option in [libc::SO_SNDBUF, libc::SO_RCVBUF] {
            let result = unsafe {
                libc::setsockopt(
                    stream.as_raw_fd(),
                    libc::SOL_SOCKET,
                    option,
                    (&raw const capacity).cast(),
                    size_of_val(&capacity) as libc::socklen_t,
                )
            };
            if result != 0 {
                return Err(io::Error::last_os_error());
            }
        }
    }
    let mut file = MACH_PORT_NULL;
    if unsafe { fileport_makeport(client.as_raw_fd(), &raw mut file) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let remote = mem::replace(&mut request.packet.header.msgh_remote_port, MACH_PORT_NULL);
    Message {
        packet: Packet {
            header: mach_msg_header_t {
                msgh_bits: MACH_MSGH_BITS(MACH_MSG_TYPE_MOVE_SEND_ONCE, 0) | MACH_MSGH_BITS_COMPLEX,
                msgh_size: size_of::<Packet>() as u32,
                msgh_remote_port: remote,
                msgh_id: 2,
                ..Default::default()
            },
            body: mach_msg_body_t {
                msgh_descriptor_count: 1,
            },
            file: mach_msg_port_descriptor_t::new(file, MACH_MSG_TYPE_MOVE_SEND),
        },
        ..Default::default()
    }
    .send(0)?;
    Ok(request.stream(server))
}

fn name_c_string(name: &str) -> io::Result<CString> {
    if name.len() >= BOOTSTRAP_MAX_NAME_LEN as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "endpoint name exceeds the Mach name limit",
        ));
    }
    CString::new(name).map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))
}

fn look_up(name: &CStr) -> io::Result<SendRight> {
    let mut port = MACH_PORT_NULL;
    let result = unsafe { bootstrap_look_up(bootstrap_port, name.as_ptr(), &raw mut port) };
    if result != KERN_SUCCESS {
        return Err(bootstrap_error(result));
    }
    Ok(SendRight(port))
}

fn bootstrap_error(code: i32) -> io::Error {
    let kind = match code {
        BOOTSTRAP_NAME_IN_USE | BOOTSTRAP_SERVICE_ACTIVE => io::ErrorKind::AddrInUse,
        BOOTSTRAP_UNKNOWN_SERVICE => io::ErrorKind::NotFound,
        BOOTSTRAP_NOT_PRIVILEGED => io::ErrorKind::PermissionDenied,
        _ => io::ErrorKind::Other,
    };
    let description = unsafe { CStr::from_ptr(bootstrap_strerror(code)) };
    io::Error::new(
        kind,
        format!("bootstrap: {} ({code})", description.to_string_lossy()),
    )
}

fn mach_error(code: i32) -> io::Error {
    let kind = match code {
        MACH_SEND_INVALID_DEST => io::ErrorKind::ConnectionRefused,
        mach2::message::MACH_SEND_TIMED_OUT | mach2::message::MACH_RCV_TIMED_OUT => {
            io::ErrorKind::WouldBlock
        }
        _ => io::ErrorKind::Other,
    };
    let description = unsafe { CStr::from_ptr(libc::mach_error_string(code)) };
    io::Error::new(
        kind,
        format!("Mach IPC: {} ({code})", description.to_string_lossy()),
    )
}
