use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};

use crate::{Result, HUGE_PAGE_SIZE};
use userfaultfd_sys::{
    uffd_msg, uffdio_api, uffdio_continue, uffdio_copy, uffdio_range, uffdio_register,
    uffdio_writeprotect, UFFDIO_API, UFFDIO_CONTINUE, UFFDIO_CONTINUE_MODE_DONTWAKE, UFFDIO_COPY,
    UFFDIO_COPY_MODE_DONTWAKE, UFFDIO_COPY_MODE_WP, UFFDIO_REGISTER, UFFDIO_REGISTER_MODE_MINOR,
    UFFDIO_REGISTER_MODE_MISSING, UFFDIO_REGISTER_MODE_WP, UFFDIO_WAKE, UFFDIO_WRITEPROTECT,
    UFFDIO_WRITEPROTECT_MODE_WP, UFFD_API, UFFD_EVENT_PAGEFAULT, UFFD_FEATURE_MINOR_HUGETLBFS,
    UFFD_FEATURE_MISSING_HUGETLBFS, UFFD_FEATURE_PAGEFAULT_FLAG_WP,
    UFFD_FEATURE_WP_HUGETLBFS_SHMEM, UFFD_PAGEFAULT_FLAG_MINOR, UFFD_PAGEFAULT_FLAG_WP,
    UFFD_PAGEFAULT_FLAG_WRITE,
};

const UFFDIO_CONTINUE_MODE_WP: u64 = 1 << 1;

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
        let mut api = uffdio_api {
            api: UFFD_API,
            features: UFFD_FEATURE_PAGEFAULT_FLAG_WP
                | UFFD_FEATURE_MISSING_HUGETLBFS
                | UFFD_FEATURE_MINOR_HUGETLBFS
                | UFFD_FEATURE_WP_HUGETLBFS_SHMEM,
            ioctls: 0,
        };
        ioctl(fd.as_raw_fd(), UFFDIO_API, &mut api).map_err(|err| {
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
        let mut wp = uffdio_writeprotect {
            range: uffdio_range {
                start: addr as u64,
                len: len as u64,
            },
            mode: if protect {
                UFFDIO_WRITEPROTECT_MODE_WP
            } else {
                0
            },
        };
        ioctl(self.fd.as_raw_fd(), UFFDIO_WRITEPROTECT, &mut wp)?;
        Ok(())
    }

    pub fn read_faults(&self) -> Result<Vec<PageFault>> {
        let msg_size = std::mem::size_of::<uffd_msg>();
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
                let msg = unsafe { std::ptr::read_unaligned(chunk.as_ptr() as *const uffd_msg) };
                if msg.event != UFFD_EVENT_PAGEFAULT {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("unsupported userfaultfd event: {}", msg.event),
                    )
                    .into());
                }
                let flags = unsafe { msg.arg.pagefault.flags };
                let address = unsafe { msg.arg.pagefault.address };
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
        let mut cpy = uffdio_copy {
            dst: page_aligned(addr, data.len()) as u64,
            src: data.as_ptr() as u64,
            len: data.len() as u64,
            mode,
            copy: 0,
        };
        ioctl(self.fd.as_raw_fd(), UFFDIO_COPY, &mut cpy)?;
        classify_result(cpy.copy, data.len())?;
        self.wake(addr, data.len())
    }

    pub fn wake(&self, addr: usize, len: usize) -> Result<()> {
        let mut range = uffdio_range {
            start: page_aligned(addr, len) as u64,
            len: len as u64,
        };
        ioctl(self.fd.as_raw_fd(), UFFDIO_WAKE, &mut range)?;
        Ok(())
    }

    fn continue_mode(&self, addr: usize, len: usize, mode: u64) -> Result<()> {
        let mut cont = uffdio_continue {
            range: uffdio_range {
                start: page_aligned(addr, len) as u64,
                len: len as u64,
            },
            mode,
            mapped: 0,
        };
        ioctl(self.fd.as_raw_fd(), UFFDIO_CONTINUE, &mut cont)?;
        classify_result(cont.mapped, len)
    }
}

fn register_range(fd: RawFd, addr: usize, len: usize) -> Result<()> {
    let mut reg = uffdio_register {
        range: uffdio_range {
            start: addr as u64,
            len: len as u64,
        },
        mode: UFFDIO_REGISTER_MODE_MISSING | UFFDIO_REGISTER_MODE_MINOR | UFFDIO_REGISTER_MODE_WP,
        ioctls: 0,
    };
    ioctl(fd, UFFDIO_REGISTER, &mut reg)?;
    Ok(())
}

impl AsRawFd for UserfaultFd {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.as_raw_fd()
    }
}

fn ioctl<T>(fd: RawFd, req: u32, arg: &mut T) -> io::Result<()> {
    let rc = unsafe { libc::ioctl(fd, req as libc::c_ulong, arg as *mut T) };
    if rc < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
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
