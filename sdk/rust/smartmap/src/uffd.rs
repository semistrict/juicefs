use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};

use crate::{Result, HUGE_PAGE_SIZE};

const UFFD_API: u64 = 0xAA;
const UFFD_EVENT_PAGEFAULT: u8 = 0x12;
const UFFD_FEATURE_PAGEFAULT_FLAG_WP: u64 = 1 << 0;
const UFFD_FEATURE_MISSING_HUGETLBFS: u64 = 1 << 4;
const UFFD_FEATURE_MINOR_HUGETLBFS: u64 = 1 << 9;
const UFFD_FEATURE_WP_HUGETLBFS_SHMEM: u64 = 1 << 12;
const UFFD_PAGEFAULT_FLAG_WRITE: u64 = 1 << 0;
const UFFD_PAGEFAULT_FLAG_WP: u64 = 1 << 1;
const UFFD_PAGEFAULT_FLAG_MINOR: u64 = 1 << 2;
const UFFDIO_REGISTER_MODE_MISSING: u64 = 1 << 0;
const UFFDIO_REGISTER_MODE_WP: u64 = 1 << 1;
const UFFDIO_REGISTER_MODE_MINOR: u64 = 1 << 2;
const UFFDIO_COPY_MODE_DONTWAKE: u64 = 1 << 0;
const UFFDIO_COPY_MODE_WP: u64 = 1 << 1;
const UFFDIO_CONTINUE_MODE_DONTWAKE: u64 = 1 << 0;
const UFFDIO_CONTINUE_MODE_WP: u64 = 1 << 1;
const UFFDIO_WRITEPROTECT_MODE_WP: u64 = 1 << 0;

const IOC_NRBITS: u64 = 8;
const IOC_TYPEBITS: u64 = 8;
const IOC_SIZEBITS: u64 = 14;
const IOC_NRSHIFT: u64 = 0;
const IOC_TYPESHIFT: u64 = IOC_NRSHIFT + IOC_NRBITS;
const IOC_SIZESHIFT: u64 = IOC_TYPESHIFT + IOC_TYPEBITS;
const IOC_DIRSHIFT: u64 = IOC_SIZESHIFT + IOC_SIZEBITS;
const IOC_WRITE: u64 = 1;
const IOC_READ: u64 = 2;

#[repr(C)]
struct UffdioApi {
    api: u64,
    features: u64,
    ioctls: u64,
}

#[repr(C)]
struct UffdioRange {
    start: u64,
    len: u64,
}

#[repr(C)]
struct UffdioRegister {
    range: UffdioRange,
    mode: u64,
    ioctls: u64,
}

#[repr(C)]
struct UffdioWriteProtect {
    range: UffdioRange,
    mode: u64,
}

#[repr(C)]
struct UffdioContinue {
    range: UffdioRange,
    mode: u64,
    mapped: i64,
}

#[repr(C)]
struct UffdioCopy {
    dst: u64,
    src: u64,
    len: u64,
    mode: u64,
    copy: i64,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct UffdMsg {
    event: u8,
    reserved1: u8,
    reserved2: u16,
    reserved3: u32,
    arg: [u8; 24],
}

#[derive(Clone, Copy, Debug)]
pub struct PageFault {
    pub address: u64,
    pub write: bool,
    pub wp: bool,
    pub minor: bool,
}

pub struct UserfaultFd {
    fd: OwnedFd,
}

impl UserfaultFd {
    pub fn new_registered(base: usize, len: usize) -> Result<Self> {
        if len == 0 || len as u64 % HUGE_PAGE_SIZE != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "UFFD range must be 2 MiB aligned",
            )
            .into());
        }
        let raw =
            unsafe { libc::syscall(libc::SYS_userfaultfd, libc::O_CLOEXEC | libc::O_NONBLOCK) };
        if raw < 0 {
            return Err(io::Error::last_os_error().into());
        }
        let fd = unsafe { OwnedFd::from_raw_fd(raw as RawFd) };
        let mut api = UffdioApi {
            api: UFFD_API,
            features: UFFD_FEATURE_PAGEFAULT_FLAG_WP
                | UFFD_FEATURE_MISSING_HUGETLBFS
                | UFFD_FEATURE_MINOR_HUGETLBFS
                | UFFD_FEATURE_WP_HUGETLBFS_SHMEM,
            ioctls: 0,
        };
        ioctl(fd.as_raw_fd(), uffdio_api_ioctl(), &mut api).map_err(|err| {
            io::Error::new(
                err.kind(),
                format!("userfaultfd synchronous write-protect is unavailable: {err}"),
            )
        })?;
        register_range(fd.as_raw_fd(), base, len)?;
        Ok(Self { fd })
    }

    pub fn register_range(&self, addr: usize, len: usize) -> Result<()> {
        register_range(self.fd.as_raw_fd(), addr, len)
    }

    pub fn write_protect(&self, addr: usize, len: usize, protect: bool) -> Result<()> {
        let mut wp = UffdioWriteProtect {
            range: UffdioRange {
                start: addr as u64,
                len: len as u64,
            },
            mode: if protect {
                UFFDIO_WRITEPROTECT_MODE_WP
            } else {
                0
            },
        };
        ioctl(self.fd.as_raw_fd(), uffdio_writeprotect_ioctl(), &mut wp)?;
        Ok(())
    }

    pub fn read_faults(&self) -> Result<Vec<PageFault>> {
        let msg_size = std::mem::size_of::<UffdMsg>();
        let mut buf = vec![0_u8; msg_size * 64];
        let mut faults = Vec::new();
        loop {
            let n = unsafe {
                libc::read(
                    self.fd.as_raw_fd(),
                    buf.as_mut_ptr() as *mut libc::c_void,
                    buf.len(),
                )
            };
            if n == 0 {
                return Ok(faults);
            }
            if n < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                if err.kind() == io::ErrorKind::WouldBlock {
                    return Ok(faults);
                }
                return Err(err.into());
            }
            let n = n as usize;
            if n % msg_size != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "short userfaultfd message batch: got {n}, want multiple of {msg_size}"
                    ),
                )
                .into());
            }
            for chunk in buf[..n].chunks_exact(msg_size) {
                let msg = unsafe { std::ptr::read_unaligned(chunk.as_ptr() as *const UffdMsg) };
                if msg.event != UFFD_EVENT_PAGEFAULT {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("unsupported userfaultfd event: {}", msg.event),
                    )
                    .into());
                }
                let flags = u64::from_ne_bytes(msg.arg[0..8].try_into().unwrap());
                let address = u64::from_ne_bytes(msg.arg[8..16].try_into().unwrap());
                faults.push(PageFault {
                    address,
                    write: flags & UFFD_PAGEFAULT_FLAG_WRITE != 0,
                    wp: flags & UFFD_PAGEFAULT_FLAG_WP != 0,
                    minor: flags & UFFD_PAGEFAULT_FLAG_MINOR != 0,
                });
            }
        }
    }

    pub fn continue_clean(&self, addr: usize, len: usize) -> Result<()> {
        self.continue_mode(
            addr,
            len,
            UFFDIO_CONTINUE_MODE_DONTWAKE | UFFDIO_CONTINUE_MODE_WP,
        )?;
        self.wake(addr, len)
    }

    pub fn continue_writable(&self, addr: usize, len: usize) -> Result<()> {
        self.continue_mode(addr, len, UFFDIO_CONTINUE_MODE_DONTWAKE)?;
        self.wake(addr, len)
    }

    pub fn copy_page(&self, addr: usize, data: &mut [u8], write_protect: bool) -> Result<()> {
        if data.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cannot UFFDIO_COPY empty page",
            )
            .into());
        }
        let mode = UFFDIO_COPY_MODE_DONTWAKE
            | if write_protect {
                UFFDIO_COPY_MODE_WP
            } else {
                0
            };
        let mut cpy = UffdioCopy {
            dst: page_aligned(addr, data.len()) as u64,
            src: data.as_ptr() as u64,
            len: data.len() as u64,
            mode,
            copy: 0,
        };
        ioctl(self.fd.as_raw_fd(), uffdio_copy_ioctl(), &mut cpy)?;
        classify_result(cpy.copy, data.len())?;
        self.wake(addr, data.len())
    }

    pub fn wake(&self, addr: usize, len: usize) -> Result<()> {
        let mut range = UffdioRange {
            start: page_aligned(addr, len) as u64,
            len: len as u64,
        };
        ioctl(self.fd.as_raw_fd(), uffdio_wake_ioctl(), &mut range)?;
        Ok(())
    }

    fn continue_mode(&self, addr: usize, len: usize, mode: u64) -> Result<()> {
        let mut cont = UffdioContinue {
            range: UffdioRange {
                start: page_aligned(addr, len) as u64,
                len: len as u64,
            },
            mode,
            mapped: 0,
        };
        ioctl(self.fd.as_raw_fd(), uffdio_continue_ioctl(), &mut cont)?;
        classify_result(cont.mapped, len)
    }
}

fn register_range(fd: RawFd, addr: usize, len: usize) -> Result<()> {
    let mut reg = UffdioRegister {
        range: UffdioRange {
            start: addr as u64,
            len: len as u64,
        },
        mode: UFFDIO_REGISTER_MODE_MISSING | UFFDIO_REGISTER_MODE_MINOR | UFFDIO_REGISTER_MODE_WP,
        ioctls: 0,
    };
    ioctl(fd, uffdio_register_ioctl(), &mut reg)?;
    Ok(())
}

impl AsRawFd for UserfaultFd {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.as_raw_fd()
    }
}

fn ioctl<T>(fd: RawFd, req: u64, arg: &mut T) -> io::Result<()> {
    let rc = unsafe { libc::ioctl(fd, req as libc::c_ulong, arg as *mut T) };
    if rc < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

const fn iowr(nr: u64, size: u64) -> u64 {
    ((IOC_READ | IOC_WRITE) << IOC_DIRSHIFT)
        | (0xAA << IOC_TYPESHIFT)
        | (nr << IOC_NRSHIFT)
        | (size << IOC_SIZESHIFT)
}

const fn ior(nr: u64, size: u64) -> u64 {
    (IOC_READ << IOC_DIRSHIFT)
        | (0xAA << IOC_TYPESHIFT)
        | (nr << IOC_NRSHIFT)
        | (size << IOC_SIZESHIFT)
}

const fn uffdio_api_ioctl() -> u64 {
    iowr(0x3F, std::mem::size_of::<UffdioApi>() as u64)
}

const fn uffdio_register_ioctl() -> u64 {
    iowr(0x00, std::mem::size_of::<UffdioRegister>() as u64)
}

const fn uffdio_copy_ioctl() -> u64 {
    iowr(0x03, std::mem::size_of::<UffdioCopy>() as u64)
}

const fn uffdio_continue_ioctl() -> u64 {
    iowr(0x07, std::mem::size_of::<UffdioContinue>() as u64)
}

const fn uffdio_writeprotect_ioctl() -> u64 {
    iowr(0x06, std::mem::size_of::<UffdioWriteProtect>() as u64)
}

const fn uffdio_wake_ioctl() -> u64 {
    ior(0x02, std::mem::size_of::<UffdioRange>() as u64)
}

fn page_aligned(addr: usize, len: usize) -> usize {
    addr & !(len - 1)
}

fn classify_result(done: i64, want: usize) -> Result<()> {
    if done < 0 {
        return Err(io::Error::from_raw_os_error((-done) as i32).into());
    }
    if done != want as i64 {
        return Err(io::Error::from_raw_os_error(libc::EAGAIN).into());
    }
    Ok(())
}
