use std::collections::BTreeSet;
use std::io;
use std::os::fd::RawFd;
use std::os::unix::fs::FileExt;
use std::ptr;
use std::sync::Mutex;
use std::{
    fs::{File, OpenOptions},
    path::Path,
};

use crate::protocol::{ControlRange, Extent};
use crate::uffd::UserfaultFd;
use crate::{Error, Result, HUGE_PAGE_SIZE};

const PAGEMAP_ENTRY_SIZE: u64 = 8;
const PAGEMAP_PRESENT: u64 = 1 << 63;
const PAGEMAP_UFFD_WP: u64 = 1 << 57;

pub struct Mapping {
    ptr: *mut u8,
    len: usize,
    pagemap: File,
    page_size: u64,
    pages: Mutex<Vec<u64>>,
    dirty_huge_pages: Mutex<BTreeSet<usize>>,
}

#[derive(Debug, Clone, Default)]
pub struct SyncReport {
    pub dirty_pages: usize,
    pub written_pages: Vec<SyncedPage>,
    pub synced_pages: Vec<SyncedPage>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncedPage {
    pub offset: usize,
    pub length: usize,
}

impl Mapping {
    pub fn map_shared_extents(fd: RawFd, size: u64, extents: &[Extent]) -> Result<Self> {
        if size == 0 || size % HUGE_PAGE_SIZE != 0 {
            return Err(Error::Protocol(format!(
                "mapping size must be a non-zero {HUGE_PAGE_SIZE}-byte multiple"
            )));
        }
        let pages = page_offsets(size, extents)?;
        let len = usize::try_from(size).map_err(|_| Error::Protocol("mapping too large".into()))?;
        let reserve = unsafe {
            libc::mmap(
                ptr::null_mut(),
                len,
                libc::PROT_NONE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if reserve == libc::MAP_FAILED {
            return Err(io::Error::last_os_error().into());
        }
        for extent in extents {
            let addr = unsafe { (reserve as *mut u8).add(extent.file_offset as usize) };
            let mapped = unsafe {
                libc::mmap(
                    addr as *mut libc::c_void,
                    extent.length as usize,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_SHARED | libc::MAP_FIXED,
                    fd,
                    extent.shm_offset as libc::off_t,
                )
            };
            if mapped == libc::MAP_FAILED {
                let err = io::Error::last_os_error();
                unsafe {
                    libc::munmap(reserve, len);
                }
                return Err(err.into());
            }
        }
        let pagemap = match OpenOptions::new().read(true).open("/proc/self/pagemap") {
            Ok(pagemap) => pagemap,
            Err(err) => {
                unsafe {
                    libc::munmap(reserve, len);
                }
                return Err(err.into());
            }
        };
        let page_size = match host_page_size() {
            Ok(page_size) => page_size,
            Err(err) => {
                unsafe {
                    libc::munmap(reserve, len);
                }
                return Err(err.into());
            }
        };
        Ok(Self {
            ptr: reserve as *mut u8,
            len,
            pagemap,
            page_size,
            pages: Mutex::new(pages),
            dirty_huge_pages: Mutex::new(BTreeSet::new()),
        })
    }

    pub fn as_ptr(&self) -> *mut u8 {
        self.ptr
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn file_offset_for_addr(&self, addr: usize) -> Result<usize> {
        let base = self.ptr as usize;
        let Some(delta) = addr.checked_sub(base) else {
            return Err(Error::Protocol(format!(
                "Smartmap fault address {addr:#x} is below mapping base {base:#x}"
            )));
        };
        let off = delta / HUGE_PAGE_SIZE as usize * HUGE_PAGE_SIZE as usize;
        if off >= self.len {
            return Err(Error::Protocol(format!(
                "Smartmap fault address {addr:#x} is outside mapping length {}",
                self.len
            )));
        }
        Ok(off)
    }

    pub unsafe fn as_slice(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }

    pub fn remap_shared_ranges(
        &self,
        fd: RawFd,
        uffd: &UserfaultFd,
        ranges: &[ControlRange],
    ) -> Result<()> {
        let mut pages = self
            .pages
            .lock()
            .map_err(|_| Error::Protocol("Smartmap page table lock poisoned".into()))?;
        for range in ranges {
            let (off, len) = self.control_range(range)?;
            let page_index = off / HUGE_PAGE_SIZE as usize;
            let addr = unsafe { self.ptr.add(off) };
            let mapped = unsafe {
                libc::mmap(
                    addr as *mut libc::c_void,
                    len,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_SHARED | libc::MAP_FIXED,
                    fd,
                    range.shm_offset as libc::off_t,
                )
            };
            if mapped == libc::MAP_FAILED {
                return Err(io::Error::last_os_error().into());
            }
            if mapped != addr as *mut libc::c_void {
                return Err(Error::Protocol(format!(
                    "Smartmap remap moved page: got {mapped:p}, want {addr:p}"
                )));
            }
            match uffd.write_protect(addr as usize, len, false) {
                Ok(()) => {}
                Err(Error::Io(err))
                    if matches!(
                        err.raw_os_error(),
                        Some(libc::EINVAL) | Some(libc::ENOENT) | Some(libc::ESRCH)
                    ) =>
                {
                    uffd.register_range(addr as usize, len)?;
                    uffd.write_protect(addr as usize, len, false)?;
                }
                Err(err) => return Err(err),
            }
            pages[page_index] = range.shm_offset;
        }
        Ok(())
    }

    pub fn mark_dirty_ranges(&self, ranges: &[ControlRange]) -> Result<()> {
        let mut dirty = self
            .dirty_huge_pages
            .lock()
            .map_err(|_| Error::Protocol("Smartmap dirty set lock poisoned".into()))?;
        for range in ranges {
            let (off, _) = self.control_range(range)?;
            dirty.insert(off);
        }
        Ok(())
    }

    pub fn control_range_for_offset(&self, offset: usize) -> Result<ControlRange> {
        if offset % HUGE_PAGE_SIZE as usize != 0 {
            return Err(Error::Protocol(format!(
                "Smartmap control offset {offset} is not 2 MiB aligned"
            )));
        }
        let pages = self
            .pages
            .lock()
            .map_err(|_| Error::Protocol("Smartmap page table lock poisoned".into()))?;
        let page_index = offset / HUGE_PAGE_SIZE as usize;
        let Some(shm_offset) = pages.get(page_index) else {
            return Err(Error::Protocol(format!(
                "Smartmap control offset {offset} is outside mapping length {}",
                self.len
            )));
        };
        Ok(ControlRange {
            file_offset: offset as u64,
            length: HUGE_PAGE_SIZE,
            shm_offset: *shm_offset,
        })
    }

    pub fn release_clean_ranges(&self, ranges: &[ControlRange]) -> Result<Vec<ControlRange>> {
        let mut released = Vec::new();
        for range in ranges {
            let (off, len) = self.control_range(range)?;
            if self.tracked_dirty(off)? {
                continue;
            }
            if !self.page_state(off)?.releasable() {
                continue;
            }
            let rc = unsafe {
                libc::madvise(
                    self.ptr.add(off) as *mut libc::c_void,
                    len,
                    libc::MADV_DONTNEED,
                )
            };
            if rc != 0 {
                return Err(io::Error::last_os_error().into());
            }
            released.push(range.clone());
        }
        Ok(released)
    }

    pub fn sync_dirty<P: AsRef<Path>, H: MutatorHooks>(
        &self,
        uffd: &UserfaultFd,
        writeback_path: P,
        hooks: &mut H,
    ) -> Result<SyncReport> {
        if self.len as u64 % HUGE_PAGE_SIZE != 0 {
            return Err(Error::Protocol(
                "mapping length is not 2 MiB aligned".into(),
            ));
        }
        hooks.pause()?;
        let protect_result: Result<Vec<usize>> = (|| {
            let dirty = self.dirty_pages()?;
            for off in &dirty {
                uffd.write_protect(self.ptr as usize + *off, HUGE_PAGE_SIZE as usize, true)?;
            }
            Ok(dirty)
        })();
        let resume = hooks.resume();
        let dirty = protect_result?;
        resume?;
        let written_pages = self.flush_pages(uffd, writeback_path, &dirty, hooks)?;
        let synced_pages = written_pages.clone();
        self.clear_tracked_dirty(&dirty)?;
        Ok(SyncReport {
            dirty_pages: dirty.len(),
            written_pages,
            synced_pages,
        })
    }

    pub fn sync_dirty_offsets<P: AsRef<Path>, H: MutatorHooks>(
        &self,
        uffd: &UserfaultFd,
        writeback_path: P,
        dirty_page_offsets: impl IntoIterator<Item = u64>,
        hooks: &mut H,
    ) -> Result<SyncReport> {
        let page_size = self.page_size as usize;
        let dirty_pages = self.normalize_dirty_offsets(dirty_page_offsets, page_size)?;
        if dirty_pages.is_empty() {
            return Ok(SyncReport::default());
        }
        let dirty_huge_pages = huge_page_offsets(&dirty_pages);
        hooks.pause()?;
        let protect_result: Result<()> = (|| {
            for off in &dirty_huge_pages {
                uffd.write_protect(self.ptr as usize + *off, HUGE_PAGE_SIZE as usize, true)?;
            }
            Ok(())
        })();
        let resume = hooks.resume();
        protect_result?;
        resume?;

        let written_pages = self.flush_dirty_offsets(writeback_path, &dirty_pages, page_size)?;
        for off in &dirty_huge_pages {
            hooks.page_synced(*off)?;
        }
        self.clear_tracked_dirty(&dirty_huge_pages)?;
        let synced_pages = dirty_huge_pages
            .into_iter()
            .map(|offset| SyncedPage {
                offset,
                length: HUGE_PAGE_SIZE as usize,
            })
            .collect();
        Ok(SyncReport {
            dirty_pages: dirty_pages.len(),
            written_pages,
            synced_pages,
        })
    }

    fn dirty_pages(&self) -> Result<Vec<usize>> {
        Ok(self
            .dirty_huge_pages
            .lock()
            .map_err(|_| Error::Protocol("Smartmap dirty set lock poisoned".into()))?
            .iter()
            .copied()
            .collect())
    }

    fn control_range(&self, range: &ControlRange) -> Result<(usize, usize)> {
        if range.file_offset % HUGE_PAGE_SIZE != 0
            || range.shm_offset % HUGE_PAGE_SIZE != 0
            || range.length != HUGE_PAGE_SIZE
        {
            return Err(Error::Protocol(format!(
                "control range [{}, {}) at shm offset {} is not one 2 MiB-aligned page",
                range.file_offset,
                range.file_offset + range.length,
                range.shm_offset
            )));
        }
        let off = usize::try_from(range.file_offset)
            .map_err(|_| Error::Protocol("control range offset too large".into()))?;
        let len = usize::try_from(range.length)
            .map_err(|_| Error::Protocol("control range length too large".into()))?;
        let Some(end) = off.checked_add(len) else {
            return Err(Error::Protocol(format!(
                "control range [{}, {}) overflows mapping length {}",
                off,
                off.saturating_add(len),
                self.len
            )));
        };
        if end > self.len {
            return Err(Error::Protocol(format!(
                "control range [{}, {}) exceeds mapping length {}",
                off, end, self.len
            )));
        }
        Ok((off, len))
    }

    fn page_state(&self, off: usize) -> Result<PageState> {
        let entry = pagemap_entry(&self.pagemap, self.ptr as usize + off, self.page_size)?;
        if entry & PAGEMAP_PRESENT == 0 {
            return Ok(PageState::Absent);
        }
        if entry & PAGEMAP_UFFD_WP != 0 {
            return Ok(PageState::WriteProtected);
        }
        Ok(PageState::Dirty)
    }

    fn tracked_dirty(&self, off: usize) -> Result<bool> {
        Ok(self
            .dirty_huge_pages
            .lock()
            .map_err(|_| Error::Protocol("Smartmap dirty set lock poisoned".into()))?
            .contains(&off))
    }

    fn clear_tracked_dirty(&self, pages: &[usize]) -> Result<()> {
        let mut dirty = self
            .dirty_huge_pages
            .lock()
            .map_err(|_| Error::Protocol("Smartmap dirty set lock poisoned".into()))?;
        for off in pages {
            dirty.remove(off);
        }
        Ok(())
    }

    fn normalize_dirty_offsets(
        &self,
        offsets: impl IntoIterator<Item = u64>,
        page_size: usize,
    ) -> Result<BTreeSet<usize>> {
        let mut dirty_pages = BTreeSet::new();
        for off in offsets {
            if off % page_size as u64 != 0 {
                return Err(Error::Protocol(format!(
                    "Smartmap dirty offset {off} is not {page_size}-byte aligned"
                )));
            }
            let off = usize::try_from(off)
                .map_err(|_| Error::Protocol("Smartmap dirty offset is too large".into()))?;
            if off >= self.len {
                return Err(Error::Protocol(format!(
                    "Smartmap dirty offset {off} is outside mapping length {}",
                    self.len
                )));
            }
            dirty_pages.insert(off);
        }
        Ok(dirty_pages)
    }

    fn flush_pages<P: AsRef<Path>, H: MutatorHooks>(
        &self,
        uffd: &UserfaultFd,
        writeback_path: P,
        pages: &[usize],
        hooks: &mut H,
    ) -> Result<Vec<SyncedPage>> {
        if pages.is_empty() {
            return Ok(Vec::new());
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(writeback_path)?;
        let data = unsafe { self.as_slice() };
        let mut page_buf = vec![0_u8; HUGE_PAGE_SIZE as usize];
        let mut written_pages = Vec::with_capacity(pages.len());
        for off in pages {
            let end = *off + HUGE_PAGE_SIZE as usize;
            page_buf.copy_from_slice(&data[*off..end]);
            file.write_all_at(&page_buf, *off as u64)?;
            uffd.write_protect(self.ptr as usize + *off, HUGE_PAGE_SIZE as usize, true)?;
            hooks.page_synced(*off)?;
            written_pages.push(SyncedPage {
                offset: *off,
                length: HUGE_PAGE_SIZE as usize,
            });
        }
        file.sync_all()?;
        Ok(written_pages)
    }

    fn flush_dirty_offsets<P: AsRef<Path>>(
        &self,
        writeback_path: P,
        dirty_pages: &BTreeSet<usize>,
        page_size: usize,
    ) -> Result<Vec<SyncedPage>> {
        if dirty_pages.is_empty() {
            return Ok(Vec::new());
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(writeback_path)?;
        let data = unsafe { self.as_slice() };
        let mut written_pages = Vec::new();
        for (off, len) in coalesce_dirty_offsets(dirty_pages, page_size, self.len) {
            let page_buf = data[off..off + len].to_vec();
            file.write_all_at(&page_buf, off as u64)?;
            written_pages.push(SyncedPage {
                offset: off,
                length: len,
            });
        }
        file.sync_data()?;
        Ok(written_pages)
    }
}

fn huge_page_offsets(dirty_pages: &BTreeSet<usize>) -> Vec<usize> {
    let huge_page_size = HUGE_PAGE_SIZE as usize;
    dirty_pages
        .iter()
        .map(|off| off / huge_page_size * huge_page_size)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

fn coalesce_dirty_offsets(
    dirty_pages: &BTreeSet<usize>,
    page_size: usize,
    mapping_len: usize,
) -> Vec<(usize, usize)> {
    let mut ranges = Vec::new();
    let mut current: Option<(usize, usize)> = None;
    for page_off in dirty_pages {
        let page_len = page_size.min(mapping_len - *page_off);
        let page_end = page_off + page_len;
        match current {
            Some((start, end)) if *page_off == end => current = Some((start, page_end)),
            Some((start, end)) => {
                ranges.push((start, end - start));
                current = Some((*page_off, page_end));
            }
            None => current = Some((*page_off, page_end)),
        }
    }
    if let Some((start, end)) = current {
        ranges.push((start, end - start));
    }
    ranges
}

enum PageState {
    Absent,
    WriteProtected,
    Dirty,
}

impl PageState {
    fn releasable(&self) -> bool {
        matches!(self, Self::Absent | Self::WriteProtected)
    }
}

pub trait MutatorHooks {
    fn pause(&mut self) -> Result<()>;
    fn resume(&mut self) -> Result<()>;
    fn page_synced(&mut self, _offset: usize) -> Result<()> {
        Ok(())
    }
}

pub struct NoopMutatorHooks;

impl MutatorHooks for NoopMutatorHooks {
    fn pause(&mut self) -> Result<()> {
        Ok(())
    }

    fn resume(&mut self) -> Result<()> {
        Ok(())
    }
}

fn host_page_size() -> io::Result<u64> {
    let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    if page_size <= 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(page_size as u64)
}

fn pagemap_entry(pagemap: &std::fs::File, addr: usize, page_size: u64) -> io::Result<u64> {
    let vpn = addr as u64 / page_size;
    let mut buf = [0u8; PAGEMAP_ENTRY_SIZE as usize];
    pagemap.read_exact_at(&mut buf, vpn * PAGEMAP_ENTRY_SIZE)?;
    Ok(u64::from_le_bytes(buf))
}

fn page_offsets(size: u64, extents: &[Extent]) -> Result<Vec<u64>> {
    let page_count = usize::try_from(size / HUGE_PAGE_SIZE)
        .map_err(|_| Error::Protocol("Smartmap mapping has too many pages".into()))?;
    let mut pages = vec![u64::MAX; page_count];
    for extent in extents {
        if extent.file_offset % HUGE_PAGE_SIZE != 0
            || extent.length % HUGE_PAGE_SIZE != 0
            || extent.shm_offset % HUGE_PAGE_SIZE != 0
        {
            return Err(Error::Protocol(format!(
                "Smartmap extent [{}, {}) at shm offset {} is not 2 MiB aligned",
                extent.file_offset,
                extent.file_offset + extent.length,
                extent.shm_offset
            )));
        }
        let start = usize::try_from(extent.file_offset / HUGE_PAGE_SIZE)
            .map_err(|_| Error::Protocol("Smartmap extent offset too large".into()))?;
        let count = usize::try_from(extent.length / HUGE_PAGE_SIZE)
            .map_err(|_| Error::Protocol("Smartmap extent length too large".into()))?;
        for i in 0..count {
            let page = start + i;
            if page >= pages.len() {
                return Err(Error::Protocol(format!(
                    "Smartmap extent [{}, {}) exceeds mapping size {}",
                    extent.file_offset,
                    extent.file_offset + extent.length,
                    size
                )));
            }
            pages[page] = extent.shm_offset + i as u64 * HUGE_PAGE_SIZE;
        }
    }
    if let Some((idx, _)) = pages.iter().enumerate().find(|(_, off)| **off == u64::MAX) {
        return Err(Error::Protocol(format!(
            "Smartmap extents do not cover 2 MiB page {idx}"
        )));
    }
    Ok(pages)
}

impl Drop for Mapping {
    fn drop(&mut self) {
        unsafe {
            libc::munmap(self.ptr as *mut libc::c_void, self.len);
        }
    }
}

unsafe impl Send for Mapping {}
unsafe impl Sync for Mapping {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dirty_offsets_coalesce_adjacent_host_pages() {
        let pages = BTreeSet::from([0, 4096, 3 * 4096, HUGE_PAGE_SIZE as usize]);
        assert_eq!(
            coalesce_dirty_offsets(&pages, 4096, 2 * HUGE_PAGE_SIZE as usize),
            vec![(0, 8192), (12288, 4096), (HUGE_PAGE_SIZE as usize, 4096)]
        );
    }

    #[test]
    fn dirty_offsets_report_containing_huge_pages() {
        let pages = BTreeSet::from([0, 4096, HUGE_PAGE_SIZE as usize + 4096]);
        assert_eq!(huge_page_offsets(&pages), vec![0, HUGE_PAGE_SIZE as usize]);
    }
}
