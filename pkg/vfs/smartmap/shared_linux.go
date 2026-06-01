//go:build linux && cgo
// +build linux,cgo

/*
 * JuiceFS, Copyright 2026 Juicedata, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package smartmap

import (
	"errors"
	"fmt"
	"io"
	"net"
	"path"
	"sort"
	"sync"
	"syscall"
	"time"

	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/vfs"
	"golang.org/x/sys/unix"
)

var uffdPagePool = sync.Pool{New: func() any { return make([]byte, uffdHugePageSize) }}

const (
	uffdBackgroundReclaimHighPercent = 80
	uffdBackgroundReclaimLowPercent  = 70
	uffdRefaultProtectionMultiplier  = 2
)

type uffdSharedCache struct {
	mu                  sync.Mutex
	fd                  int
	mapped              []byte
	next                uint64
	free                []uint64
	resident            int
	maxResidentPages    int
	evictionPolicy      string
	probeCandidatePages int
	probeEvictPages     int
	probeMonitorMillis  int
	clock               uint64
	control             uint64
	probe               uint64
	reclaiming          bool
	closed              bool
	reclaimCond         *sync.Cond
	reclaimWG           sync.WaitGroup
	pages               map[string]*uffdSharedPage
	memories            map[*uffdMemory]struct{}
}

type uffdSharedCacheOptions struct {
	maxResidentPages    int
	evictionPolicy      string
	probeCandidatePages int
	probeEvictPages     int
	probeMonitorMillis  int
}

type uffdSharedPage struct {
	key       string
	shmOff    uint64
	source    uffdPageSource
	refs      int
	populated bool
	loading   bool
	evicting  bool
	probing   bool
	probeSeq  uint64
	probeHit  bool
	probeCold bool
	dirty     bool
	evictedAt uint64
	protected uint64
	lastUsed  uint64
	err       error
	cond      *sync.Cond
}

type uffdMemory struct {
	path     string
	inode    vfs.Ino
	size     uint64
	fileLen  uint64
	extents  []UFFDExtent
	pages    map[uint64]*uffdSharedPage
	sessions int
	closing  bool
	active   map[*uffdSharedSession]struct{}
}

type uffdSharedSession struct {
	v       *vfs.VFS
	ctx     vfs.LogContext
	cache   *uffdSharedCache
	memory  *uffdMemory
	mapping []UFFDRegion
	conn    smartmapConn
	ctrlMu  sync.Mutex
	uffdFd  int
	connFd  int
	exitR   int
	wakeR   int
	wakeW   int
	done    <-chan struct{}
	retries []uffdPagefault
}

type uffdEvictionTarget struct {
	session *uffdSharedSession
	ranges  []uffdControlRange
}

type uffdControlRangeKey struct {
	fileOffset uint64
	length     uint64
	shmOffset  uint64
}

type uffdProbeConfig struct {
	candidates int
	evict      int
	threshold  int
	monitor    time.Duration
}

func newUFFDSharedCache(options ...uffdSharedCacheOptions) *uffdSharedCache {
	var opt uffdSharedCacheOptions
	if len(options) > 0 {
		opt = options[0]
	}
	cache := &uffdSharedCache{
		fd:                  -1,
		maxResidentPages:    opt.maxResidentPages,
		evictionPolicy:      opt.evictionPolicy,
		probeCandidatePages: opt.probeCandidatePages,
		probeEvictPages:     opt.probeEvictPages,
		probeMonitorMillis:  opt.probeMonitorMillis,
		pages:               make(map[string]*uffdSharedPage),
		memories:            make(map[*uffdMemory]struct{}),
	}
	cache.reclaimCond = sync.NewCond(&cache.mu)
	return cache
}

func closeUFFDSharedFDs(fds []int) {
	for _, fd := range fds {
		_ = syscall.Close(fd)
	}
}

func handleSmartmapSession(v *vfs.VFS, conn smartmapConn, done <-chan struct{}, cache *uffdSharedCache, frame smartmapFrame, fds []int) {
	if cache == nil {
		closeUFFDSharedFDs(fds)
		conn.writeFatal(errors.New("smartmap shared memory cache is unavailable"))
		return
	}
	ctx := vfs.NewLogContext(peerMetaContext(conn.conn))
	if frame.Type != smartmapFrameMap {
		closeUFFDSharedFDs(fds)
		conn.writeFatal(fmt.Errorf("smartmap session expected %q frame, got %q", smartmapFrameMap, frame.Type))
		return
	}
	if len(fds) != 0 {
		closeUFFDSharedFDs(fds)
		conn.writeFatal(fmt.Errorf("smartmap map expected no fds, got %d", len(fds)))
		return
	}
	memory, err := cache.openMappedFile(v, ctx, frame.Path, frame.Size)
	if err != nil {
		conn.writeFatal(err)
		return
	}
	defer func() {
		if err := cache.closeMemory(memory); err != nil {
			logger.Warnf("close smartmap memory %s: %s", memory.path, err)
		}
	}()
	clientFD, err := cache.openClientFD()
	if err != nil {
		conn.writeFatal(err)
		return
	}
	mapped := smartmapFrame{Type: smartmapFrameMapped, Size: memory.size, PageSize: uffdHugePageSize, Extents: memory.extents}
	err = conn.writeFrameWithFD(mapped, smartmapFDMemory, clientFD)
	_ = unix.Close(clientFD)
	if err != nil {
		logger.Warnf("write smartmap mapped response for %s: %s", frame.Path, err)
		return
	}

	attach, attachFDs, err := conn.readFrame()
	if err != nil {
		conn.writeFatal(err)
		return
	}
	if attach.Type != smartmapFrameAttach {
		closeUFFDSharedFDs(attachFDs)
		conn.writeFatal(fmt.Errorf("smartmap session expected %q frame, got %q", smartmapFrameAttach, attach.Type))
		return
	}
	if len(attachFDs) != 1 || attach.FD != smartmapFDUFFD {
		closeUFFDSharedFDs(attachFDs)
		conn.writeFatal(fmt.Errorf("smartmap attach expected exactly one uffd fd, got purpose %q count %d", attach.FD, len(attachFDs)))
		return
	}
	mapping := []UFFDRegion{{
		BaseHostVirtAddr: attach.BaseHostVirtAddr,
		Size:             uintptr(attach.Size),
		Offset:           0,
		PageSize:         attach.PageSize,
	}}
	if attach.Size != memory.size {
		closeUFFDSharedFDs(attachFDs)
		conn.writeFatal(fmt.Errorf("smartmap attach size %d does not match mapped size %d", attach.Size, memory.size))
		return
	}
	if err := validateUFFDSharedMappings(mapping); err != nil {
		closeUFFDSharedFDs(attachFDs)
		conn.writeFatal(err)
		return
	}
	connFd, err := unixConnFD(conn.conn)
	if err != nil {
		closeUFFDSharedFDs(attachFDs)
		conn.writeFatal(err)
		return
	}
	s := &uffdSharedSession{
		v: v, ctx: ctx, cache: cache, memory: memory, mapping: mapping,
		conn: conn, uffdFd: attachFDs[0], connFd: connFd, done: done,
	}
	if err := cache.beginMemorySession(memory, s); err != nil {
		closeUFFDSharedFDs(attachFDs)
		conn.writeFatal(err)
		return
	}
	if err := conn.writeFrame(smartmapFrame{Type: smartmapFrameAttached}); err != nil {
		cache.endMemorySession(memory, s)
		closeUFFDSharedFDs(attachFDs)
		return
	}
	err = s.serve()
	cache.endMemorySession(memory, s)
	if err != nil {
		logger.Warnf("smartmap session for %s ended with error: %s", memory.path, err)
		conn.writeFatal(err)
	}
}

func validateUFFDSharedMappings(mappings []UFFDRegion) error {
	if len(mappings) == 0 {
		return errors.New("no uffd shared mappings")
	}
	for i, r := range mappings {
		if r.PageSize != uffdHugePageSize {
			return fmt.Errorf("mapping %d page_size must be %d, got %d", i, uffdHugePageSize, r.PageSize)
		}
		if r.BaseHostVirtAddr == 0 || r.Size == 0 {
			return fmt.Errorf("mapping %d has invalid address range", i)
		}
		if r.BaseHostVirtAddr%uffdHugePageSize != 0 || r.Size%uffdHugePageSize != 0 || r.Offset%uffdHugePageSize != 0 {
			return fmt.Errorf("mapping %d is not 2 MiB aligned", i)
		}
		if r.endHostVirtAddr() < r.BaseHostVirtAddr {
			return fmt.Errorf("mapping %d overflows address space", i)
		}
	}
	return nil
}

func (c *uffdSharedCache) openMappedFile(v *vfs.VFS, ctx vfs.LogContext, reqPath string, size uint64) (*uffdMemory, error) {
	if reqPath == "" {
		return nil, errors.New("smartmap map path is empty")
	}
	if size == 0 || size%uffdHugePageSize != 0 {
		return nil, fmt.Errorf("smartmap map size must be a non-zero %d-byte multiple", uffdHugePageSize)
	}
	p := path.Clean(reqPath)
	if !path.IsAbs(p) {
		return nil, fmt.Errorf("smartmap map path must be absolute: %s", reqPath)
	}
	var ino vfs.Ino
	attr := &vfs.Attr{}
	if st := v.Meta.Resolve(ctx, meta.RootInode, p, &ino, attr, true); st != 0 {
		return nil, fmt.Errorf("resolve %s: %w", p, st)
	}
	if attr.Typ != meta.TypeFile {
		return nil, fmt.Errorf("smartmap map path is not a file: %s", p)
	}
	if attr.Length < size {
		return nil, fmt.Errorf("smartmap map size %d exceeds file length %d", size, attr.Length)
	}
	entry, fh, st := v.Open(ctx, ino, syscall.O_RDONLY)
	if st != 0 {
		return nil, fmt.Errorf("open %s: %w", p, st)
	}
	defer v.Release(ctx, entry.Inode, fh)

	pageCount := int(size / uffdHugePageSize)
	memory := &uffdMemory{
		inode:   entry.Inode,
		path:    p,
		size:    size,
		fileLen: attr.Length,
		pages:   make(map[uint64]*uffdSharedPage, pageCount),
		active:  make(map[*uffdSharedSession]struct{}),
	}
	memory.extents = make([]UFFDExtent, 0, pageCount)
	var chunkIndex uint32
	var chunkSlices []meta.Slice
	var haveChunkSlices bool
	for off := uint64(0); off < size; off += uffdHugePageSize {
		currentChunkIndex := uint32(off / meta.ChunkSize)
		if !haveChunkSlices || currentChunkIndex != chunkIndex {
			chunkSlices = nil
			if st := v.Meta.ReadNoCompact(ctx, entry.Inode, currentChunkIndex, &chunkSlices); st != 0 {
				c.releaseMemoryPages(memory)
				return nil, fmt.Errorf("read metadata slices for inode %d chunk %d: %w", entry.Inode, currentChunkIndex, st)
			}
			chunkIndex = currentChunkIndex
			haveChunkSlices = true
		}
		source, err := buildUFFDPageSource(entry.Inode, attr.Length, off, chunkSlices)
		if err != nil {
			c.releaseMemoryPages(memory)
			return nil, err
		}
		page, err := c.pageForKey(source.key, source)
		if err != nil {
			c.releaseMemoryPages(memory)
			return nil, err
		}
		memory.pages[off] = page
		memory.extents = appendUFFDExtent(memory.extents, UFFDExtent{FileOffset: off, Length: uffdHugePageSize, ShmOffset: page.shmOff})
	}

	c.mu.Lock()
	c.memories[memory] = struct{}{}
	c.mu.Unlock()
	return memory, nil
}

func appendUFFDExtent(extents []UFFDExtent, extent UFFDExtent) []UFFDExtent {
	if len(extents) == 0 {
		return append(extents, extent)
	}
	last := &extents[len(extents)-1]
	if last.FileOffset+last.Length == extent.FileOffset && last.ShmOffset+last.Length == extent.ShmOffset {
		last.Length += extent.Length
		return extents
	}
	return append(extents, extent)
}

func (c *uffdSharedCache) pageForKey(key string, source uffdPageSource) (*uffdSharedPage, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if page := c.pages[key]; page != nil {
		page.refs++
		return page, nil
	}
	return c.allocatePageLocked(key, source, 1)
}

func (c *uffdSharedCache) allocatePageLocked(key string, source uffdPageSource, refs int) (*uffdSharedPage, error) {
	if c.fd < 0 {
		fd, err := unix.MemfdCreate("juicefs-uffd-hugetlb", unix.MFD_CLOEXEC|unix.MFD_HUGETLB|unix.MFD_HUGE_2MB)
		if err != nil {
			return nil, fmt.Errorf("create hugetlb memfd: %w", err)
		}
		c.fd = fd
	}
	var shmOff uint64
	if n := len(c.free); n > 0 {
		shmOff = c.free[n-1]
		c.free = c.free[:n-1]
	} else {
		shmOff = c.next
		if err := unix.Ftruncate(c.fd, int64(shmOff+uffdHugePageSize)); err != nil {
			return nil, fmt.Errorf("grow hugetlb memfd: %w", err)
		}
		c.next += uffdHugePageSize
	}
	page := &uffdSharedPage{key: key, shmOff: shmOff, source: source, refs: refs}
	page.cond = sync.NewCond(&c.mu)
	c.pages[key] = page
	return page, nil
}

func (c *uffdSharedCache) openClientFD() (int, error) {
	c.mu.Lock()
	fd := c.fd
	c.mu.Unlock()
	if fd < 0 {
		return -1, errors.New("shared hugetlb memfd is closed")
	}
	clientFD, err := unix.Open(fmt.Sprintf("/proc/self/fd/%d", fd), unix.O_RDWR|unix.O_CLOEXEC, 0)
	if err != nil {
		return -1, fmt.Errorf("open shared hugetlb memfd for smartmap client: %w", err)
	}
	return clientFD, nil
}

func (c *uffdSharedCache) beginMemorySession(memory *uffdMemory, session *uffdSharedSession) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.memories[memory]; memory.closing || !ok {
		return fmt.Errorf("smartmap memory %s is closing", memory.path)
	}
	memory.sessions++
	memory.active[session] = struct{}{}
	return nil
}

func (c *uffdSharedCache) endMemorySession(memory *uffdMemory, session *uffdSharedSession) {
	c.mu.Lock()
	if _, ok := memory.active[session]; ok {
		delete(memory.active, session)
		if memory.sessions > 0 {
			memory.sessions--
		}
	}
	c.mu.Unlock()
}

func (c *uffdSharedCache) closeMemory(memory *uffdMemory) error {
	if memory == nil {
		return errors.New("smartmap memory is nil")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.memories[memory]; !ok {
		return fmt.Errorf("unknown smartmap memory: %s", memory.path)
	}
	if memory.closing {
		return fmt.Errorf("smartmap memory %s is closing", memory.path)
	}
	if memory.sessions > 0 {
		return fmt.Errorf("smartmap memory %s has %d active uffd sessions", memory.path, memory.sessions)
	}
	memory.closing = true
	for _, page := range memory.pages {
		if err := c.releasePageLocked(page); err != nil {
			memory.closing = false
			return err
		}
	}
	delete(c.memories, memory)
	return nil
}

func (c *uffdSharedCache) releaseMemoryPages(memory *uffdMemory) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, page := range memory.pages {
		_ = c.releasePageLocked(page)
	}
}

func (c *uffdSharedCache) releasePageLocked(page *uffdSharedPage) error {
	if page.refs <= 0 {
		return nil
	}
	page.refs--
	if page.refs > 0 {
		return nil
	}
	if err := c.discardSlotLocked(page.shmOff); err != nil {
		page.refs++
		return err
	}
	delete(c.pages, page.key)
	if page.populated && c.resident > 0 {
		c.resident--
	}
	page.populated = false
	page.loading = false
	page.evicting = false
	page.dirty = false
	c.clearProbeLocked(page)
	page.evictedAt = 0
	page.protected = 0
	page.err = nil
	c.free = append(c.free, page.shmOff)
	return nil
}

func (c *uffdSharedCache) refreshExclusiveSyncedPage(memory *uffdMemory, fileOff uint64, source uffdPageSource) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	page := memory.pages[fileOff]
	if page == nil || page.refs != 1 || c.pages[page.key] != page {
		return false, nil
	}

	oldKey := page.key
	if oldKey != source.key {
		delete(c.pages, oldKey)
		source.key = c.uniqueSyncedSourceKeyLocked(source.key, page)
		page.key = source.key
		c.pages[page.key] = page
	}
	page.source = source
	page.dirty = false
	page.loading = false
	page.evicting = false
	page.evictedAt = 0
	page.protected = 0
	page.err = nil
	c.clearProbeLocked(page)
	page.cond.Broadcast()
	c.reclaimCond.Broadcast()
	return true, nil
}

func (c *uffdSharedCache) uniqueSyncedSourceKeyLocked(key string, page *uffdSharedPage) string {
	if existing := c.pages[key]; existing == nil || existing == page {
		return key
	}
	for i := 0; ; i++ {
		candidate := fmt.Sprintf("%s;smartmap-slot:%d:%d", key, page.shmOff, i)
		if c.pages[candidate] == nil {
			return candidate
		}
	}
}

func (c *uffdSharedCache) discardSlotLocked(shmOff uint64) error {
	if c.fd < 0 {
		return nil
	}
	err := unix.Fallocate(c.fd, unix.FALLOC_FL_KEEP_SIZE|unix.FALLOC_FL_PUNCH_HOLE, int64(shmOff), int64(uffdHugePageSize))
	if err != nil {
		return fmt.Errorf("discard hugetlb slot at %d: %w", shmOff, err)
	}
	return nil
}

func (c *uffdSharedCache) writePage(page *uffdSharedPage, buf []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	required := page.shmOff + uint64(len(buf))
	if required > c.next {
		return fmt.Errorf("shared page at %d exceeds arena size %d", page.shmOff, c.next)
	}
	if err := c.ensureMappedLocked(); err != nil {
		return err
	}
	copy(c.mapped[page.shmOff:required], buf)
	return nil
}

func (c *uffdSharedCache) copyPageAt(buf []byte, shmOff uint64) error {
	if len(buf) != uffdHugePageSize {
		return fmt.Errorf("copy shared page buffer has %d bytes, want %d", len(buf), uffdHugePageSize)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fd < 0 {
		return errors.New("shared hugetlb memfd is closed")
	}
	if shmOff+uint64(len(buf)) > c.next {
		return fmt.Errorf("shared page at %d exceeds arena size %d", shmOff, c.next)
	}
	if err := c.ensureMappedLocked(); err != nil {
		return err
	}
	copy(buf, c.mapped[shmOff:shmOff+uint64(len(buf))])
	return nil
}

func (c *uffdSharedCache) ensureMappedLocked() error {
	if uint64(len(c.mapped)) >= c.next {
		return nil
	}
	if len(c.mapped) > 0 {
		if err := unix.Munmap(c.mapped); err != nil {
			return fmt.Errorf("unmap hugetlb arena: %w", err)
		}
		c.mapped = nil
	}
	mapped, err := unix.Mmap(c.fd, 0, int(c.next), unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
	if err != nil {
		return fmt.Errorf("map hugetlb arena: %w", err)
	}
	c.mapped = mapped
	return nil
}

func (c *uffdSharedCache) close() {
	c.mu.Lock()
	c.closed = true
	c.reclaimCond.Broadcast()
	c.mu.Unlock()
	c.reclaimWG.Wait()

	c.mu.Lock()
	fd := c.fd
	c.fd = -1
	mapped := c.mapped
	c.mapped = nil
	c.memories = make(map[*uffdMemory]struct{})
	c.pages = make(map[string]*uffdSharedPage)
	c.free = nil
	c.resident = 0
	c.mu.Unlock()
	if len(mapped) > 0 {
		_ = unix.Munmap(mapped)
	}
	if fd >= 0 {
		_ = unix.Close(fd)
	}
}

func (s *uffdSharedSession) serve() error {
	defer syscall.Close(s.uffdFd)

	exitPipe := [2]int{}
	if err := syscall.Pipe2(exitPipe[:], syscall.O_NONBLOCK|syscall.O_CLOEXEC); err != nil {
		return fmt.Errorf("create shared uffd exit pipe: %w", err)
	}
	defer syscall.Close(exitPipe[0])
	defer syscall.Close(exitPipe[1])
	s.exitR = exitPipe[0]
	exitW := exitPipe[1]

	wakePipe := [2]int{}
	if err := syscall.Pipe2(wakePipe[:], syscall.O_NONBLOCK|syscall.O_CLOEXEC); err != nil {
		return fmt.Errorf("create shared uffd wake pipe: %w", err)
	}
	defer syscall.Close(wakePipe[0])
	defer syscall.Close(wakePipe[1])
	s.wakeR, s.wakeW = wakePipe[0], wakePipe[1]

	if s.done != nil {
		sessionDone := make(chan struct{})
		defer close(sessionDone)
		go func() {
			select {
			case <-s.done:
				_, _ = syscall.Write(exitW, []byte{1})
			case <-sessionDone:
			}
		}()
	}

	return s.poll()
}

func (s *uffdSharedSession) poll() error {
	pollFds := []unix.PollFd{
		{Fd: int32(s.uffdFd), Events: unix.POLLIN},
		{Fd: int32(s.exitR), Events: unix.POLLIN},
		{Fd: int32(s.wakeR), Events: unix.POLLIN},
		{Fd: int32(s.connFd), Events: unix.POLLIN},
	}
	for {
		if _, err := unix.Poll(pollFds, -1); err != nil {
			if err == unix.EINTR || err == unix.EAGAIN {
				continue
			}
			return fmt.Errorf("poll shared uffd: %w", err)
		}
		if hasPollEvent(pollFds[1].Revents, unix.POLLIN) {
			return nil
		}
		if hasPollEvent(pollFds[2].Revents, unix.POLLIN) {
			drainFd(s.wakeR)
		}
		if hasPollEvent(pollFds[3].Revents, unix.POLLHUP) {
			return nil
		}
		if hasPollEvent(pollFds[3].Revents, unix.POLLERR|unix.POLLNVAL) {
			return fmt.Errorf("shared uffd request socket poll error: revents=%#x", pollFds[3].Revents)
		}
		if hasPollEvent(pollFds[3].Revents, unix.POLLIN) {
			if err := s.handleClientFrame(); err != nil {
				return err
			}
		}
		if hasPollEvent(pollFds[0].Revents, unix.POLLHUP) {
			return nil
		}
		if hasPollEvent(pollFds[0].Revents, unix.POLLERR|unix.POLLNVAL) {
			return fmt.Errorf("shared uffd poll error: revents=%#x", pollFds[0].Revents)
		}
		var faults []uffdPagefault
		if hasPollEvent(pollFds[0].Revents, unix.POLLIN) {
			readFaults, err := readUFFDFaults(s.uffdFd)
			if err != nil {
				return err
			}
			faults = append(faults, readFaults...)
		}
		if len(s.retries) > 0 {
			faults = append(s.retries, faults...)
			s.retries = nil
		}
		for i := range faults {
			if err := s.handleFault(&faults[i]); err != nil {
				return err
			}
		}
	}
}

func (s *uffdSharedSession) handleFault(pf *uffdPagefault) error {
	addr := uintptr(pf.address)
	region, err := findUFFDRegion(s.mapping, addr)
	if err != nil {
		return err
	}
	pageAddr := addr & ^(uintptr(uffdHugePageSize) - 1)
	fileOff := region.fileOffset(pageAddr)
	if fileOff%uffdHugePageSize != 0 {
		return fmt.Errorf("shared fault file offset %d is not 2 MiB aligned", fileOff)
	}
	page := s.memory.pages[fileOff]
	if page == nil {
		return fmt.Errorf("fault file offset %d is outside shared memory layout", fileOff)
	}
	if pf.flags&uffdPagefaultFlagWP != 0 {
		writeRange, _, err := s.prepareWriteFault(fileOff)
		if err != nil {
			// TODO: terminate the affected VM or inject SIGBUS into the blocked mutator.
			logger.Errorf("smartmap write fault CoW setup failed; mutator may remain blocked path=%s file_offset=%d fault_addr=%#x: %s", s.memory.path, fileOff, pf.address, err)
			return err
		}
		ranges := []uffdControlRange{writeRange}
		if err := s.requestWriteFault(ranges); err != nil {
			return err
		}
		if err := uffdWriteProtect(s.uffdFd, pageAddr, uintptr(uffdHugePageSize), false); err != nil {
			return err
		}
		return uffdWake(s.uffdFd, pageAddr, uintptr(uffdHugePageSize))
	}
	if pf.flags&uffdPagefaultFlagWrite != 0 {
		writeRange, _, err := s.prepareWriteFault(fileOff)
		if err != nil {
			// TODO: terminate the affected VM or inject SIGBUS into the blocked mutator.
			logger.Errorf("smartmap write fault CoW setup failed; mutator may remain blocked path=%s file_offset=%d fault_addr=%#x: %s", s.memory.path, fileOff, pf.address, err)
			return err
		}
		ranges := []uffdControlRange{writeRange}
		if err := s.requestWriteFault(ranges); err != nil {
			return err
		}
		if err := s.continueWritableFault(pageAddr, page, pf); err != nil {
			return err
		}
		return s.maybeStartProbeRound(page)
	}
	if pf.flags&uffdPagefaultFlagMinor != 0 {
		s.cache.touchPage(page)
		if err := s.continueCleanReadFault(pageAddr, pf); err != nil {
			return err
		}
		return s.maybeStartProbeRound(page)
	}
	if err := s.populatePage(page); err != nil {
		return err
	}
	if err := s.continueCleanReadFault(pageAddr, pf); err == nil {
		return s.maybeStartProbeRound(page)
	} else if !errors.Is(err, unix.EINVAL) {
		return err
	}
	if err := s.copyFaultFromPage(pageAddr, page, pf); err != nil {
		return err
	}
	return s.maybeStartProbeRound(page)
}

func (s *uffdSharedSession) handleClientFrame() error {
	frame, fds, err := s.conn.readFrame()
	if err != nil {
		return err
	}
	if len(fds) != 0 {
		closeUFFDSharedFDs(fds)
		return fmt.Errorf("unexpected smartmap client frame fds: %d", len(fds))
	}
	return s.handleClientNotification(frame)
}

func (s *uffdSharedSession) handleClientNotification(frame smartmapFrame) error {
	switch frame.Type {
	case smartmapFrameSynced:
		return s.handleSynced(frame.Ranges)
	default:
		return fmt.Errorf("unexpected smartmap client frame type=%s", frame.Type)
	}
}

func (s *uffdSharedSession) handleSynced(ranges []uffdControlRange) error {
	for _, r := range ranges {
		if r.FileOffset%uffdHugePageSize != 0 || r.Length != uffdHugePageSize {
			return fmt.Errorf("synced range [%d, %d) is not one 2 MiB page", r.FileOffset, r.FileOffset+r.Length)
		}
		if page := s.memory.pages[r.FileOffset]; page == nil {
			return fmt.Errorf("synced range file offset %d is outside shared memory layout", r.FileOffset)
		} else if page.shmOff != r.ShmOffset {
			return fmt.Errorf("synced range file offset %d has shared memory offset %d, want %d", r.FileOffset, r.ShmOffset, page.shmOff)
		}
		if st := s.v.Meta.InvalidateChunkCache(s.ctx, s.memory.inode, uint32(r.FileOffset/meta.ChunkSize)); st != 0 {
			return fmt.Errorf("invalidate synced chunk metadata for inode %d offset %d: %w", s.memory.inode, r.FileOffset, st)
		}
		source, err := captureUFFDPageSource(s.v, s.ctx, s.memory.inode, s.memory.fileLen, r.FileOffset)
		if err != nil {
			return err
		}
		if _, err := s.cache.refreshExclusiveSyncedPage(s.memory, r.FileOffset, source); err != nil {
			return err
		}
	}
	return nil
}

func (s *uffdSharedSession) prepareWriteFault(fileOff uint64) (uffdControlRange, bool, error) {
	page := s.memory.pages[fileOff]
	if page == nil {
		return uffdControlRange{}, false, fmt.Errorf("write fault file offset %d is outside shared memory layout", fileOff)
	}
	oldShmOff := page.shmOff
	if err := s.populatePage(page); err != nil {
		return uffdControlRange{}, false, err
	}
	shmOff, err := s.cache.makeWritablePage(s.memory, fileOff)
	if err != nil {
		return uffdControlRange{}, false, err
	}
	return uffdControlRange{
		FileOffset: fileOff,
		Length:     uffdHugePageSize,
		ShmOffset:  shmOff,
	}, shmOff != oldShmOff, nil
}

func (c *uffdSharedCache) makeWritablePage(memory *uffdMemory, fileOff uint64) (uint64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	page := memory.pages[fileOff]
	if page == nil {
		return 0, fmt.Errorf("write fault file offset %d is outside shared memory layout", fileOff)
	}
	for page.loading || page.evicting {
		page.cond.Wait()
	}
	if page.err != nil {
		return 0, page.err
	}
	if !page.populated {
		return 0, fmt.Errorf("write fault page at %d is not populated", fileOff)
	}
	if err := c.ensureMappedLocked(); err != nil {
		return 0, err
	}
	if page.refs == 1 {
		c.markWritableExclusiveLocked(memory, fileOff, page)
		return page.shmOff, nil
	}
	if page.refs < 1 {
		return 0, fmt.Errorf("write fault page at %d has invalid refcount %d", fileOff, page.refs)
	}

	oldPage := page
	oldShmOff := oldPage.shmOff
	newPage, err := c.allocatePageLocked(c.nextPrivateKeyLocked(memory, fileOff), oldPage.source, 1)
	if err != nil {
		return 0, err
	}
	if err := c.ensureMappedLocked(); err != nil {
		_ = c.releasePageLocked(newPage)
		return 0, err
	}
	copy(c.mapped[newPage.shmOff:newPage.shmOff+uffdHugePageSize], c.mapped[oldShmOff:oldShmOff+uffdHugePageSize])
	newPage.populated = true
	newPage.dirty = true
	c.resident++
	c.touchPageLocked(newPage)
	memory.pages[fileOff] = newPage
	oldPage.refs--
	c.clearProbeLocked(oldPage)
	oldPage.cond.Broadcast()
	c.reclaimCond.Broadcast()
	return newPage.shmOff, nil
}

func (c *uffdSharedCache) markWritableExclusiveLocked(memory *uffdMemory, fileOff uint64, page *uffdSharedPage) {
	if c.pages[page.key] == page {
		delete(c.pages, page.key)
	}
	page.key = c.nextPrivateKeyLocked(memory, fileOff)
	c.pages[page.key] = page
	page.dirty = true
	page.protected = 0
	page.evictedAt = 0
	c.clearProbeLocked(page)
	c.touchPageLocked(page)
}

func (c *uffdSharedCache) nextPrivateKeyLocked(memory *uffdMemory, fileOff uint64) string {
	c.control++
	return fmt.Sprintf("private:%p:%d:%d", memory, fileOff, c.control)
}

func (s *uffdSharedSession) continueCleanReadFault(pageAddr uintptr, pf *uffdPagefault) error {
	err := uffdContinueMode(
		s.uffdFd,
		pageAddr,
		uintptr(uffdHugePageSize),
		uint64(uffdioContinueModeDontWake|uffdioContinueModeWP),
	)
	if errors.Is(err, unix.EEXIST) || errors.Is(err, unix.ESRCH) {
		return nil
	}
	if errors.Is(err, unix.EAGAIN) {
		s.retries = append(s.retries, *pf)
		s.signalWake()
		return nil
	}
	if err != nil {
		return err
	}
	return uffdWake(s.uffdFd, pageAddr, uintptr(uffdHugePageSize))
}

func (s *uffdSharedSession) continueWritableFault(pageAddr uintptr, page *uffdSharedPage, pf *uffdPagefault) error {
	err := uffdContinueMode(s.uffdFd, pageAddr, uintptr(uffdHugePageSize), uint64(uffdioContinueModeDontWake))
	if errors.Is(err, unix.EEXIST) || errors.Is(err, unix.ESRCH) {
		return nil
	}
	if errors.Is(err, unix.EAGAIN) {
		s.retries = append(s.retries, *pf)
		s.signalWake()
		return nil
	}
	if errors.Is(err, unix.EINVAL) {
		return s.copyFaultFromPageMode(pageAddr, page, pf, false)
	}
	if err != nil {
		return err
	}
	return uffdWake(s.uffdFd, pageAddr, uintptr(uffdHugePageSize))
}

func (s *uffdSharedSession) copyFaultFromPage(pageAddr uintptr, page *uffdSharedPage, pf *uffdPagefault) error {
	return s.copyFaultFromPageMode(pageAddr, page, pf, true)
}

func (s *uffdSharedSession) copyFaultFromPageMode(pageAddr uintptr, page *uffdSharedPage, pf *uffdPagefault, writeProtect bool) error {
	buf := uffdPagePool.Get().([]byte)
	if cap(buf) < uffdHugePageSize {
		buf = make([]byte, uffdHugePageSize)
	}
	buf = buf[:uffdHugePageSize]
	defer uffdPagePool.Put(buf)
	if err := s.cache.copyPageAt(buf, page.shmOff); err != nil {
		return err
	}
	mode := uint64(uffdioCopyModeDontWake)
	if writeProtect {
		mode |= uint64(uffdioCopyModeWP)
	}
	err := uffdCopyMode(s.uffdFd, pageAddr, uintptr(uffdHugePageSize), buf, mode)
	if errors.Is(err, unix.EAGAIN) {
		s.retries = append(s.retries, *pf)
		s.signalWake()
		return nil
	}
	if errors.Is(err, unix.EEXIST) {
		if !writeProtect {
			return uffdWake(s.uffdFd, pageAddr, uintptr(uffdHugePageSize))
		}
		return s.continueCleanReadFault(pageAddr, pf)
	}
	if errors.Is(err, unix.ESRCH) {
		return nil
	}
	if err != nil {
		_ = uffdWake(s.uffdFd, pageAddr, uintptr(uffdHugePageSize))
		return err
	}
	return uffdWake(s.uffdFd, pageAddr, uintptr(uffdHugePageSize))
}

func (s *uffdSharedSession) populatePage(page *uffdSharedPage) error {
	s.cache.mu.Lock()
	for page.loading || page.evicting {
		page.cond.Wait()
	}
	if page.populated {
		err := page.err
		if err == nil {
			s.cache.touchPageLocked(page)
		}
		s.cache.mu.Unlock()
		return err
	}
	page.loading = true
	s.cache.mu.Unlock()

	if err := s.ensureResidentCapacity(page); err != nil {
		s.finishPageLoad(page, err)
		return err
	}

	buf := uffdPagePool.Get().([]byte)
	if cap(buf) < uffdHugePageSize {
		buf = make([]byte, uffdHugePageSize)
	}
	buf = buf[:uffdHugePageSize]
	defer uffdPagePool.Put(buf)
	err := s.readSharedPage(buf, page.source)
	if err == nil {
		err = s.cache.writePage(page, buf)
	}

	s.cache.mu.Lock()
	page.err = err
	if err == nil {
		if !page.populated {
			s.cache.resident++
		}
		page.populated = true
		s.markRefaultProtectionLocked(page)
		s.cache.touchPageLocked(page)
	} else {
		page.populated = false
	}
	page.loading = false
	page.cond.Broadcast()
	s.cache.mu.Unlock()
	if err == nil {
		s.cache.maybeStartBackgroundReclaim(page)
	}
	return err
}

func (s *uffdSharedSession) markRefaultProtectionLocked(page *uffdSharedPage) {
	limit := s.cache.maxResidentPages
	if limit <= 0 || page.evictedAt == 0 {
		return
	}
	refaultWindow := uint64(limit)
	if s.cache.clock < page.evictedAt || s.cache.clock-page.evictedAt > refaultWindow {
		page.evictedAt = 0
		return
	}
	protectFor := uint64(limit * uffdRefaultProtectionMultiplier)
	if protectFor == 0 {
		protectFor = 1
	}
	protected := s.cache.clock + protectFor
	if protected > page.protected {
		page.protected = protected
	}
	page.evictedAt = 0
}

func (s *uffdSharedSession) finishPageLoad(page *uffdSharedPage, err error) {
	s.cache.mu.Lock()
	page.err = err
	page.loading = false
	page.cond.Broadcast()
	s.cache.mu.Unlock()
}

func (s *uffdSharedSession) ensureResidentCapacity(skip *uffdSharedPage) error {
	limit := s.cache.maxResidentPages
	if limit <= 0 {
		return nil
	}
	blocked := make(map[*uffdSharedPage]struct{})
	for {
		s.cache.waitForBackgroundReclaim(limit)
		if s.probeEvictionEnabled() {
			victim, targets := s.cache.reserveProbeColdVictim(skip, blocked, limit)
			if victim != nil {
				evicted, err := s.cache.evictReservedPages([]*uffdSharedPage{victim}, targets)
				if err != nil {
					return err
				}
				if evicted == 0 {
					blocked[victim] = struct{}{}
				}
				continue
			}
		}
		victim, targets := s.cache.reserveEvictionVictim(skip, blocked, limit)
		if victim == nil {
			return nil
		}
		evicted, err := s.cache.evictReservedPages([]*uffdSharedPage{victim}, targets)
		if err != nil {
			return err
		}
		if evicted == 0 {
			blocked[victim] = struct{}{}
		}
	}
}

func (c *uffdSharedCache) reserveProbeColdVictim(skip *uffdSharedPage, blocked map[*uffdSharedPage]struct{}, limit int) (*uffdSharedPage, []uffdEvictionTarget) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if limit <= 0 || c.resident < limit {
		return nil, nil
	}
	pages := c.reserveEvictionBatchLocked(skip, blocked, 1, true, false)
	if len(pages) == 0 {
		return nil, nil
	}
	return pages[0], c.controlTargetsLocked(pages)
}

func (c *uffdSharedCache) reserveEvictionVictim(skip *uffdSharedPage, blocked map[*uffdSharedPage]struct{}, limit int) (*uffdSharedPage, []uffdEvictionTarget) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if limit <= 0 || c.resident < limit {
		return nil, nil
	}
	pages := c.reserveEvictionBatchLocked(skip, blocked, 1, false, false)
	if len(pages) == 0 {
		pages = c.reserveEvictionBatchLocked(skip, blocked, 1, false, true)
	}
	if len(pages) == 0 {
		return nil, nil
	}
	return pages[0], c.controlTargetsLocked(pages)
}

func (c *uffdSharedCache) maybeStartBackgroundReclaim(skip *uffdSharedPage) {
	c.mu.Lock()
	if !c.shouldStartBackgroundReclaimLocked() {
		c.mu.Unlock()
		return
	}
	c.reclaiming = true
	c.reclaimWG.Add(1)
	c.mu.Unlock()

	go c.runBackgroundReclaim(skip)
}

func (c *uffdSharedCache) shouldStartBackgroundReclaimLocked() bool {
	limit := c.maxResidentPages
	if c.closed || c.reclaiming || limit <= 0 {
		return false
	}
	high := c.backgroundReclaimHighPagesLocked()
	target := c.backgroundReclaimTargetPagesLocked()
	return c.resident >= high && c.resident > target
}

func (c *uffdSharedCache) backgroundReclaimHighPagesLocked() int {
	return percentCeil(c.maxResidentPages, uffdBackgroundReclaimHighPercent)
}

func (c *uffdSharedCache) backgroundReclaimTargetPagesLocked() int {
	limit := c.maxResidentPages
	if limit <= 1 {
		return limit
	}
	high := c.backgroundReclaimHighPagesLocked()
	target := percentCeil(limit, uffdBackgroundReclaimLowPercent)
	if target >= high {
		target = high - 1
	}
	if target < 0 {
		target = 0
	}
	return target
}

func percentCeil(n, percent int) int {
	if n <= 0 {
		return 0
	}
	return (n*percent + 99) / 100
}

func (c *uffdSharedCache) runBackgroundReclaim(skip *uffdSharedPage) {
	defer func() {
		c.mu.Lock()
		c.reclaiming = false
		c.reclaimCond.Broadcast()
		c.mu.Unlock()
		c.reclaimWG.Done()
	}()

	for {
		pages, targets := c.reserveBackgroundReclaimBatch(skip)
		if len(pages) == 0 {
			return
		}
		evicted, err := c.evictReservedPages(pages, targets)
		if err != nil {
			logger.Warnf("background smartmap reclaim failed: %s", err)
			return
		}
		if evicted == 0 {
			return
		}
	}
}

func (c *uffdSharedCache) waitForBackgroundReclaim(limit int) {
	c.mu.Lock()
	for c.reclaiming && c.resident >= limit && !c.closed {
		c.reclaimCond.Wait()
	}
	c.mu.Unlock()
}

func (c *uffdSharedCache) reserveBackgroundReclaimBatch(skip *uffdSharedPage) ([]*uffdSharedPage, []uffdEvictionTarget) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.maxResidentPages <= 0 {
		return nil, nil
	}
	target := c.backgroundReclaimTargetPagesLocked()
	if c.resident <= target {
		return nil, nil
	}
	need := c.resident - target
	var pages []*uffdSharedPage
	if c.evictionPolicy == uffdEvictionPolicyProbe {
		pages = c.reserveEvictionBatchLocked(skip, nil, need, true, false)
	}
	if len(pages) == 0 {
		pages = c.reserveEvictionBatchLocked(skip, nil, need, false, false)
	}
	if len(pages) == 0 {
		return nil, nil
	}
	return pages, c.controlTargetsLocked(pages)
}

func (c *uffdSharedCache) reserveEvictionBatchLocked(skip *uffdSharedPage, blocked map[*uffdSharedPage]struct{}, maxPages int, probeColdOnly, allowProtected bool) []*uffdSharedPage {
	if maxPages <= 0 {
		return nil
	}
	var victim *uffdSharedPage
	for _, page := range c.pages {
		if !c.evictionCandidateLocked(page, skip, blocked, probeColdOnly, allowProtected) {
			continue
		}
		if c.betterEvictionVictimLocked(page, victim) {
			victim = page
		}
	}
	if victim == nil {
		return nil
	}
	score := c.evictionScoreLocked(victim)
	pages := c.sequentialEvictionBatchLocked(victim, score, skip, blocked, maxPages, probeColdOnly, allowProtected)
	if len(pages) == 0 {
		pages = []*uffdSharedPage{victim}
	}
	for _, page := range pages {
		page.evicting = true
	}
	return pages
}

func (c *uffdSharedCache) evictionCandidateLocked(page, skip *uffdSharedPage, blocked map[*uffdSharedPage]struct{}, probeColdOnly, allowProtected bool) bool {
	if page == nil || page == skip || !page.populated || page.dirty || page.loading || page.evicting || page.refs <= 0 {
		return false
	}
	if blocked != nil {
		if _, ok := blocked[page]; ok {
			return false
		}
	}
	if probeColdOnly && (!page.probeCold || page.probeHit) {
		return false
	}
	if !allowProtected && (page.probing || c.refaultProtectedLocked(page)) {
		return false
	}
	return true
}

func (c *uffdSharedCache) sequentialEvictionBatchLocked(victim *uffdSharedPage, score int, skip *uffdSharedPage, blocked map[*uffdSharedPage]struct{}, maxPages int, probeColdOnly, allowProtected bool) []*uffdSharedPage {
	best := []*uffdSharedPage{victim}
	for memory := range c.memories {
		for fileOff, page := range memory.pages {
			if page != victim {
				continue
			}
			group := c.collectSequentialEvictionBatchLocked(memory, fileOff, score, skip, blocked, maxPages, probeColdOnly, allowProtected)
			if len(group) > len(best) {
				best = group
				if len(best) >= maxPages {
					return best
				}
			}
		}
	}
	return best
}

func (c *uffdSharedCache) collectSequentialEvictionBatchLocked(memory *uffdMemory, anchor uint64, score int, skip *uffdSharedPage, blocked map[*uffdSharedPage]struct{}, maxPages int, probeColdOnly, allowProtected bool) []*uffdSharedPage {
	seen := make(map[*uffdSharedPage]struct{}, maxPages)
	backward := make([]*uffdSharedPage, 0, maxPages)
	for off := anchor; off >= uffdHugePageSize && len(backward)+1 < maxPages; {
		off -= uffdHugePageSize
		page := memory.pages[off]
		if !c.sameScoreEvictionCandidateLocked(page, score, skip, blocked, probeColdOnly, allowProtected) {
			break
		}
		if _, ok := seen[page]; ok {
			break
		}
		seen[page] = struct{}{}
		backward = append(backward, page)
	}
	for i, j := 0, len(backward)-1; i < j; i, j = i+1, j-1 {
		backward[i], backward[j] = backward[j], backward[i]
	}
	group := append([]*uffdSharedPage{}, backward...)
	victim := memory.pages[anchor]
	seen[victim] = struct{}{}
	group = append(group, victim)
	for off := anchor + uffdHugePageSize; len(group) < maxPages; off += uffdHugePageSize {
		page := memory.pages[off]
		if !c.sameScoreEvictionCandidateLocked(page, score, skip, blocked, probeColdOnly, allowProtected) {
			break
		}
		if _, ok := seen[page]; ok {
			break
		}
		seen[page] = struct{}{}
		group = append(group, page)
	}
	return group
}

func (c *uffdSharedCache) sameScoreEvictionCandidateLocked(page *uffdSharedPage, score int, skip *uffdSharedPage, blocked map[*uffdSharedPage]struct{}, probeColdOnly, allowProtected bool) bool {
	if !c.evictionCandidateLocked(page, skip, blocked, probeColdOnly, allowProtected) {
		return false
	}
	return c.evictionScoreLocked(page) == score
}

func (c *uffdSharedCache) evictionScoreLocked(page *uffdSharedPage) int {
	return c.activeMappingCountLocked(page)
}

func (c *uffdSharedCache) betterEvictionVictimLocked(page, victim *uffdSharedPage) bool {
	if victim == nil {
		return true
	}
	pageMappings := c.evictionScoreLocked(page)
	victimMappings := c.evictionScoreLocked(victim)
	if pageMappings != victimMappings {
		return pageMappings < victimMappings
	}
	return page.lastUsed < victim.lastUsed
}

func (c *uffdSharedCache) activeMappingCountLocked(page *uffdSharedPage) int {
	mappings := 0
	for memory := range c.memories {
		for _, memoryPage := range memory.pages {
			if memoryPage != page {
				continue
			}
			mappings += len(memory.active)
		}
	}
	return mappings
}

func (c *uffdSharedCache) controlTargetsLocked(pages []*uffdSharedPage) []uffdEvictionTarget {
	pageSet := make(map[*uffdSharedPage]struct{}, len(pages))
	for _, page := range pages {
		pageSet[page] = struct{}{}
	}
	bySession := make(map[*uffdSharedSession][]uffdControlRange)
	for memory := range c.memories {
		for fileOff, memoryPage := range memory.pages {
			if _, ok := pageSet[memoryPage]; !ok {
				continue
			}
			for session := range memory.active {
				bySession[session] = append(bySession[session], uffdControlRange{
					FileOffset: fileOff,
					Length:     uffdHugePageSize,
					ShmOffset:  memoryPage.shmOff,
				})
			}
		}
	}
	targets := make([]uffdEvictionTarget, 0, len(bySession))
	for session, ranges := range bySession {
		sort.Slice(ranges, func(i, j int) bool {
			if ranges[i].FileOffset != ranges[j].FileOffset {
				return ranges[i].FileOffset < ranges[j].FileOffset
			}
			return ranges[i].ShmOffset < ranges[j].ShmOffset
		})
		targets = append(targets, uffdEvictionTarget{session: session, ranges: ranges})
	}
	return targets
}

func (s *uffdSharedSession) maybeStartProbeRound(skip *uffdSharedPage) error {
	cfg, ok := s.probeConfig()
	if !ok {
		return nil
	}
	pages, targets, seq := s.cache.reserveProbeCandidates(skip, cfg)
	if len(pages) == 0 {
		return nil
	}
	for _, target := range targets {
		released, err := target.session.requestProbe(target.ranges)
		if err != nil {
			s.cache.cancelProbeRound(seq, pages)
			if isUFFDControlClosedErr(err) {
				return nil
			}
			return err
		}
		if !controlRangesCover(target.ranges, released) {
			s.cache.cancelProbeRound(seq, pages)
			return nil
		}
	}
	s.cache.finishProbeRoundAfter(seq, pages, cfg.monitor)
	return nil
}

func (s *uffdSharedSession) probeEvictionEnabled() bool {
	return s.cache.evictionPolicy == uffdEvictionPolicyProbe
}

func (s *uffdSharedSession) probeConfig() (uffdProbeConfig, bool) {
	limit := s.cache.maxResidentPages
	if !s.probeEvictionEnabled() || limit <= 0 {
		return uffdProbeConfig{}, false
	}
	candidates := s.cache.probeCandidatePages
	if candidates <= 0 {
		candidates = limit / 2
	}
	if candidates <= 0 {
		candidates = 1
	}
	if candidates > limit {
		candidates = limit
	}
	evict := s.cache.probeEvictPages
	if evict <= 0 {
		evict = candidates / 2
	}
	if evict <= 0 {
		evict = 1
	}
	if evict > candidates {
		evict = candidates
	}
	monitorMillis := s.cache.probeMonitorMillis
	if monitorMillis <= 0 {
		monitorMillis = 10
	}
	threshold := limit - evict
	if threshold < 1 {
		threshold = 1
	}
	return uffdProbeConfig{
		candidates: candidates,
		evict:      evict,
		threshold:  threshold,
		monitor:    time.Duration(monitorMillis) * time.Millisecond,
	}, true
}

func (c *uffdSharedCache) reserveProbeCandidates(skip *uffdSharedPage, cfg uffdProbeConfig) ([]*uffdSharedPage, []uffdEvictionTarget, uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.resident < cfg.threshold || c.probeOutstandingLocked() >= cfg.evict {
		return nil, nil, 0
	}
	candidates := c.oldestProbeCandidatesLocked(skip, cfg.candidates)
	if len(candidates) == 0 {
		return nil, nil, 0
	}
	c.probe++
	seq := c.probe
	for _, page := range candidates {
		page.probing = true
		page.probeSeq = seq
		page.probeHit = false
		page.probeCold = false
	}
	return candidates, c.controlTargetsLocked(candidates), seq
}

func (c *uffdSharedCache) probeOutstandingLocked() int {
	outstanding := 0
	for _, page := range c.pages {
		if page.populated && (page.probing || page.probeCold) {
			outstanding++
		}
	}
	return outstanding
}

func (c *uffdSharedCache) oldestProbeCandidatesLocked(skip *uffdSharedPage, limit int) []*uffdSharedPage {
	candidates := make([]*uffdSharedPage, 0, limit)
	for len(candidates) < limit {
		var next *uffdSharedPage
		for _, page := range c.pages {
			if page == skip || !page.populated || page.loading || page.evicting || page.probing || page.probeCold || c.refaultProtectedLocked(page) || containsUFFDSharedPage(candidates, page) {
				continue
			}
			if next == nil || page.lastUsed < next.lastUsed {
				next = page
			}
		}
		if next == nil {
			break
		}
		candidates = append(candidates, next)
	}
	return candidates
}

func containsUFFDSharedPage(pages []*uffdSharedPage, page *uffdSharedPage) bool {
	for _, candidate := range pages {
		if candidate == page {
			return true
		}
	}
	return false
}

func (c *uffdSharedCache) cancelProbeRound(seq uint64, pages []*uffdSharedPage) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, page := range pages {
		if page.probeSeq == seq && page.probing {
			c.clearProbeLocked(page)
		}
	}
}

func (c *uffdSharedCache) finishProbeRoundAfter(seq uint64, pages []*uffdSharedPage, delay time.Duration) {
	go func() {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		<-timer.C
		c.finishProbeRound(seq, pages)
	}()
}

func (c *uffdSharedCache) finishProbeRound(seq uint64, pages []*uffdSharedPage) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, page := range pages {
		if page.probeSeq != seq || !page.probing || page.refs <= 0 || c.pages[page.key] != page {
			continue
		}
		page.probing = false
		if !page.probeHit && page.populated {
			page.probeCold = true
		}
	}
}

func (c *uffdSharedCache) evictReservedPages(pages []*uffdSharedPage, targets []uffdEvictionTarget) (int, error) {
	blocked := make(map[uint64]struct{})
	for _, target := range targets {
		released, err := target.session.requestRelease(target.ranges)
		if err != nil {
			if isUFFDControlClosedErr(err) {
				continue
			}
			c.cancelEvictions(pages, err)
			return 0, err
		}
		releasedSet := controlRangeSet(released)
		for _, want := range target.ranges {
			if _, ok := releasedSet[controlRangeKey(want)]; !ok {
				blocked[want.ShmOffset] = struct{}{}
			}
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	evicted := 0
	for _, page := range pages {
		if page.refs <= 0 || c.pages[page.key] != page {
			c.finishEvictionLocked(page, nil)
			continue
		}
		if _, ok := blocked[page.shmOff]; ok {
			c.finishEvictionLocked(page, nil)
			continue
		}
		err := c.discardSlotLocked(page.shmOff)
		if err != nil {
			c.finishEvictionLocked(page, err)
			return evicted, err
		}
		page.populated = false
		if c.resident > 0 {
			c.resident--
		}
		page.evictedAt = c.clock
		page.protected = 0
		c.clearProbeLocked(page)
		c.finishEvictionLocked(page, nil)
		evicted++
	}
	c.reclaimCond.Broadcast()
	return evicted, nil
}

func controlRangeSet(ranges []uffdControlRange) map[uffdControlRangeKey]struct{} {
	set := make(map[uffdControlRangeKey]struct{}, len(ranges))
	for _, r := range ranges {
		set[controlRangeKey(r)] = struct{}{}
	}
	return set
}

func controlRangeKey(r uffdControlRange) uffdControlRangeKey {
	return uffdControlRangeKey{fileOffset: r.FileOffset, length: r.Length, shmOffset: r.ShmOffset}
}

func controlRangesCover(want, got []uffdControlRange) bool {
	for _, w := range want {
		found := false
		for _, g := range got {
			if g.FileOffset == w.FileOffset && g.Length == w.Length {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func (c *uffdSharedCache) cancelEviction(page *uffdSharedPage, err error) {
	c.mu.Lock()
	c.finishEvictionLocked(page, err)
	c.mu.Unlock()
}

func (c *uffdSharedCache) cancelEvictions(pages []*uffdSharedPage, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, page := range pages {
		c.finishEvictionLocked(page, err)
	}
	c.reclaimCond.Broadcast()
}

func (c *uffdSharedCache) finishEvictionLocked(page *uffdSharedPage, err error) {
	if err == nil || !page.populated {
		page.err = err
	} else {
		page.err = nil
	}
	page.evicting = false
	page.cond.Broadcast()
}

func isUFFDControlClosedErr(err error) bool {
	return errors.Is(err, io.EOF) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, net.ErrClosed)
}

func (c *uffdSharedCache) touchPage(page *uffdSharedPage) {
	c.mu.Lock()
	c.touchPageLocked(page)
	c.mu.Unlock()
}

func (c *uffdSharedCache) refaultProtectedLocked(page *uffdSharedPage) bool {
	return page.protected > c.clock
}

func (c *uffdSharedCache) touchPageLocked(page *uffdSharedPage) {
	c.clock++
	page.lastUsed = c.clock
	if page.probing || page.probeCold {
		page.probeHit = true
		page.probeCold = false
	}
}

func (c *uffdSharedCache) clearProbeLocked(page *uffdSharedPage) {
	page.probing = false
	page.probeSeq = 0
	page.probeHit = false
	page.probeCold = false
}

func (s *uffdSharedSession) requestRelease(ranges []uffdControlRange) ([]uffdControlRange, error) {
	ack, err := s.requestControl(smartmapFrameRelease, ranges)
	return ack.Released, err
}

func (s *uffdSharedSession) requestProbe(ranges []uffdControlRange) ([]uffdControlRange, error) {
	ack, err := s.requestControl(smartmapFrameProbe, ranges)
	return ack.Released, err
}

func (s *uffdSharedSession) requestWriteFault(ranges []uffdControlRange) error {
	_, err := s.requestControl(smartmapFrameWriteFault, ranges)
	return err
}

func (s *uffdSharedSession) requestControl(messageType string, ranges []uffdControlRange) (smartmapFrame, error) {
	s.ctrlMu.Lock()
	defer s.ctrlMu.Unlock()

	if err := s.conn.writeFrame(smartmapFrame{Type: messageType, Ranges: ranges}); err != nil {
		return smartmapFrame{}, fmt.Errorf("send smartmap %s request: %w", messageType, err)
	}
	for {
		ack, fds, err := s.conn.readFrame()
		if err != nil {
			return smartmapFrame{}, fmt.Errorf("read smartmap %s ack: %w", messageType, err)
		}
		if len(fds) != 0 {
			closeUFFDSharedFDs(fds)
			return smartmapFrame{}, fmt.Errorf("unexpected smartmap %s ack fds: %d", messageType, len(fds))
		}
		if ack.Type == smartmapFrameSynced {
			if err := s.handleClientNotification(ack); err != nil {
				return smartmapFrame{}, err
			}
			continue
		}
		if ack.Type != smartmapFrameAck {
			return smartmapFrame{}, fmt.Errorf("unexpected smartmap %s ack type=%s", messageType, ack.Type)
		}
		if ack.OK == nil || !*ack.OK {
			if ack.Error == "" {
				ack.Error = fmt.Sprintf("client rejected smartmap %s", messageType)
			}
			return smartmapFrame{}, errors.New(ack.Error)
		}
		return ack, nil
	}
}

func (s *uffdSharedSession) readSharedPage(buf []byte, source uffdPageSource) error {
	written := 0
	for _, slice := range source.slices {
		end := written + int(slice.Len)
		if end > len(buf) {
			return fmt.Errorf("shared page source inode %d chunk %d offset %d overflows page: %d > %d",
				source.inode, source.chunkIndex, source.offset, end, len(buf))
		}
		if slice.Id == 0 {
			clear(buf[written:end])
			written = end
			continue
		}
		reader := s.v.Store.NewReader(slice.Id, int(slice.Size))
		read := 0
		for read < int(slice.Len) {
			page := chunk.NewPage(buf[written+read : end])
			n, err := reader.ReadAt(s.ctx, page, int(slice.Off)+read)
			page.Release()
			if n == 0 {
				if err != nil {
					return fmt.Errorf("read shared page source inode %d slice %d at %d: %w", source.inode, slice.Id, int(slice.Off)+read, err)
				}
				return fmt.Errorf("read shared page source inode %d slice %d at %d: short read", source.inode, slice.Id, int(slice.Off)+read)
			}
			read += n
		}
		written = end
	}
	if written != len(buf) {
		clear(buf[written:])
		return fmt.Errorf("shared page source inode %d chunk %d offset %d produced %d bytes, want %d",
			source.inode, source.chunkIndex, source.offset, written, len(buf))
	}
	return nil
}

func (s *uffdSharedSession) signalWake() {
	_, _ = syscall.Write(s.wakeW, []byte{1})
}
