/*
 * JuiceFS, Copyright 2020 Juicedata, Inc.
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

package vfs

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gofrs/flock"
	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/utils"
)

const orderedCheckpointVersion = 2

type orderedSlice struct {
	Order         uint64 `json:"order"`
	Chunk         uint32 `json:"chunk"`
	Pos           uint32 `json:"pos"`
	ID            uint64 `json:"id"`
	Size          uint32 `json:"size"`
	Off           uint32 `json:"off"`
	Len           uint32 `json:"len"`
	MtimeUnixNano int64  `json:"mtimeUnixNano"`
}

func (s orderedSlice) slice() meta.Slice {
	return meta.Slice{Id: s.ID, Size: s.Size, Off: s.Off, Len: s.Len}
}

type orderedCheckpoint struct {
	Version   int            `json:"version"`
	Inode     Ino            `json:"inode"`
	Sequence  uint64         `json:"sequence"`
	Global    uint64         `json:"globalSequence"`
	Committed int            `json:"committed"`
	Slices    []orderedSlice `json:"slices"`
	path      string
	recovered bool
}

type orderedCoordinator struct {
	sync.RWMutex
	m               meta.Meta
	store           chunk.OrderedStore
	reader          DataReader
	root            string
	maxSync         int
	queues          map[Ino][]*orderedCheckpoint
	next            map[Ino]uint64
	global          []*orderedCheckpoint
	nextGlobal      uint64
	committedGlobal uint64
	workers         map[Ino]bool
	changed         chan struct{}
	held            map[Ino]bool
	completed       []*orderedCheckpoint
	floorWake       chan struct{}
	floorMu         sync.Mutex
	owner           *flock.Flock
}

func newOrderedCoordinator(conf *Config, m meta.Meta, store chunk.ChunkStore, reader DataReader) (*orderedCoordinator, *flock.Flock, error) {
	dirs := utils.SplitDir(conf.Chunk.CacheDir)
	if len(dirs) == 0 || dirs[0] == "memory" {
		if !conf.Chunk.OrderedWriteback {
			return nil, nil, nil
		}
		return nil, nil, errors.New("ordered writeback requires a disk cache")
	}
	root := filepath.Join(dirs[0], "orderedstaging")
	if !conf.Chunk.OrderedWriteback {
		if _, err := os.Stat(root); os.IsNotExist(err) {
			return nil, nil, nil
		} else if err != nil {
			return nil, nil, err
		}
		owner, err := lockOrderedJournal(root)
		if err != nil {
			return nil, nil, err
		}
		pending, err := hasOrderedCheckpoints(root)
		if err != nil {
			_ = owner.Close()
			return nil, nil, err
		}
		if pending {
			_ = owner.Close()
			return nil, nil, errors.New("ordered writeback checkpoints are pending; remount with ordered-writeback to recover them")
		}
		return nil, owner, nil
	}
	staging, ok := store.(chunk.OrderedStore)
	if !ok {
		return nil, nil, errors.New("chunk store does not support ordered writeback")
	}
	if err := ensureDirectory(root); err != nil {
		return nil, nil, err
	}
	owner, err := lockOrderedJournal(root)
	if err != nil {
		return nil, nil, err
	}
	o := &orderedCoordinator{
		m:         m,
		store:     staging,
		reader:    reader,
		root:      root,
		maxSync:   conf.Chunk.MaxUpload,
		queues:    make(map[Ino][]*orderedCheckpoint),
		next:      make(map[Ino]uint64),
		workers:   make(map[Ino]bool),
		changed:   make(chan struct{}),
		held:      make(map[Ino]bool),
		floorWake: make(chan struct{}, 1),
		owner:     owner,
	}
	if err := syncDirectory(filepath.Dir(filepath.Dir(o.root))); err != nil {
		_ = owner.Close()
		return nil, nil, err
	}
	if err := o.load(); err != nil {
		_ = owner.Close()
		return nil, nil, err
	}
	go o.runFloorFlusher()
	return o, nil, nil
}

func lockOrderedJournal(root string) (*flock.Flock, error) {
	owner := flock.New(filepath.Join(root, ".owner.lock"))
	locked, err := owner.TryLock()
	if err != nil {
		return nil, fmt.Errorf("lock ordered writeback journal: %w", err)
	}
	if !locked {
		return nil, errors.New("ordered writeback journal is already owned by another mount")
	}
	return owner, nil
}

func hasOrderedCheckpoints(root string) (bool, error) {
	found := false
	err := filepath.WalkDir(root, func(_ string, d fs.DirEntry, err error) error {
		if os.IsNotExist(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.HasSuffix(d.Name(), ".json") {
			found = true
			return fs.SkipAll
		}
		return nil
	})
	return found, err
}

func (o *orderedCoordinator) load() error {
	if err := o.loadGlobalFloor(); err != nil {
		return err
	}
	o.nextGlobal = o.committedGlobal
	var stale []*orderedCheckpoint
	err := filepath.WalkDir(o.root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), ".json") {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var cp orderedCheckpoint
		if err = json.Unmarshal(data, &cp); err != nil {
			return fmt.Errorf("decode ordered checkpoint %s: %w", path, err)
		}
		if cp.Version != orderedCheckpointVersion {
			return fmt.Errorf("unsupported ordered checkpoint version %d", cp.Version)
		}
		cp.path = path
		cp.recovered = true
		if cp.Global < o.committedGlobal {
			stale = append(stale, &cp)
			return nil
		}
		o.queues[cp.Inode] = append(o.queues[cp.Inode], &cp)
		o.global = append(o.global, &cp)
		if cp.Sequence >= o.next[cp.Inode] {
			o.next[cp.Inode] = cp.Sequence + 1
		}
		if cp.Global >= o.nextGlobal {
			o.nextGlobal = cp.Global + 1
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, cp := range stale {
		_ = os.Remove(cp.path)
		for _, slice := range cp.Slices {
			o.store.RemoveStaging(slice.ID, int(slice.Size))
		}
	}
	keep := make(map[uint64]int)
	for _, cp := range o.global {
		for _, slice := range cp.Slices {
			keep[slice.ID] = int(slice.Size)
		}
	}
	if err = o.store.CleanupStaging(keep); err != nil {
		return fmt.Errorf("clean orphaned ordered staging blocks: %w", err)
	}
	var inodes []Ino
	sort.Slice(o.global, func(i, j int) bool {
		return o.global[i].Global < o.global[j].Global
	})
	expected := o.committedGlobal
	for _, cp := range o.global {
		if cp.Global != expected {
			return fmt.Errorf("missing global ordered checkpoint %d before %d", expected, cp.Global)
		}
		expected++
	}
	if expected > o.nextGlobal {
		o.nextGlobal = expected
	}
	for inode := range o.queues {
		sort.Slice(o.queues[inode], func(i, j int) bool {
			return o.queues[inode][i].Sequence < o.queues[inode][j].Sequence
		})
		inodes = append(inodes, inode)
	}
	o.Lock()
	for _, inode := range inodes {
		var attr meta.Attr
		if st := o.m.Open(meta.Background(), inode, syscall.O_RDONLY, &attr); st == 0 {
			o.held[inode] = true
		} else {
			logger.Errorf("hold inode %d for ordered checkpoint recovery: %s", inode, st)
		}
		o.startWorkerLocked(inode)
	}
	o.Unlock()
	return nil
}

func (o *orderedCoordinator) loadGlobalFloor() error {
	data, err := os.ReadFile(filepath.Join(o.root, "committed"))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	floor, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
	if err != nil {
		return fmt.Errorf("decode ordered checkpoint floor: %w", err)
	}
	o.committedGlobal = floor
	return nil
}

func (o *orderedCoordinator) saveGlobalFloor(floor uint64) error {
	path := filepath.Join(o.root, "committed")
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	_, writeErr := fmt.Fprintf(f, "%d\n", floor)
	if writeErr == nil {
		writeErr = f.Sync()
	}
	closeErr := f.Close()
	if writeErr != nil {
		_ = os.Remove(tmp)
		return writeErr
	}
	if closeErr != nil {
		_ = os.Remove(tmp)
		return closeErr
	}
	if err = os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return syncDirectory(o.root)
}

func (o *orderedCoordinator) checkpoint(inode Ino, slices []orderedSlice) error {
	if len(slices) == 0 {
		return nil
	}
	sort.Slice(slices, func(i, j int) bool { return slices[i].Order < slices[j].Order })
	limit := o.maxSync
	if limit <= 0 || limit > len(slices) {
		limit = len(slices)
	}
	sem := make(chan struct{}, limit)
	errs := make(chan error, len(slices))
	for _, s := range slices {
		go func(s orderedSlice) {
			sem <- struct{}{}
			err := o.store.SyncStaging(s.ID, int(s.Size))
			<-sem
			if err != nil {
				err = fmt.Errorf("sync staged slice %d: %w", s.ID, err)
			}
			errs <- err
		}(s)
	}
	var firstErr error
	for range slices {
		if err := <-errs; err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if firstErr != nil {
		return firstErr
	}

	o.Lock()
	cp := &orderedCheckpoint{
		Version:  orderedCheckpointVersion,
		Inode:    inode,
		Sequence: o.next[inode],
		Global:   o.nextGlobal,
		Slices:   append([]orderedSlice(nil), slices...),
	}
	o.next[inode]++
	o.nextGlobal++
	if err := o.saveLocked(cp); err != nil {
		o.next[inode]--
		o.nextGlobal--
		o.Unlock()
		return err
	}
	o.queues[inode] = append(o.queues[inode], cp)
	o.global = append(o.global, cp)
	o.startWorkerLocked(inode)
	o.Unlock()
	return nil
}

func (o *orderedCoordinator) saveLocked(cp *orderedCheckpoint) error {
	// This record preserves publication order across client restarts. Ordered
	// writeback permits data loss, so returning from fsync does not require a
	// stable-storage barrier here; recovery rejects any surviving sequence gap.
	dir := filepath.Join(o.root, strconv.FormatUint(uint64(cp.Inode), 10))
	if err := ensureDirectory(dir); err != nil {
		return err
	}
	path := filepath.Join(dir, fmt.Sprintf("%020d.json", cp.Sequence))
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	encErr := json.NewEncoder(f).Encode(cp)
	closeErr := f.Close()
	if encErr != nil {
		_ = os.Remove(tmp)
		return encErr
	}
	if closeErr != nil {
		_ = os.Remove(tmp)
		return closeErr
	}
	if err = os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	cp.path = path
	return nil
}

func (o *orderedCoordinator) prepare(inode Ino) error {
	return ensureDirectory(filepath.Join(o.root, strconv.FormatUint(uint64(inode), 10)))
}

func ensureDirectory(path string) error {
	if _, err := os.Stat(path); err == nil {
		return nil
	} else if !os.IsNotExist(err) {
		return err
	}
	if err := os.MkdirAll(path, 0700); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(path))
}

func syncDirectory(path string) error {
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func (o *orderedCoordinator) startWorkerLocked(inode Ino) {
	if o.workers[inode] {
		return
	}
	o.workers[inode] = true
	go o.run(inode)
}

func (o *orderedCoordinator) run(inode Ino) {
	for {
		o.RLock()
		queue := o.queues[inode]
		var cp *orderedCheckpoint
		if len(queue) > 0 {
			cp = queue[0]
		}
		o.RUnlock()
		if cp == nil {
			o.Lock()
			if len(o.queues[inode]) == 0 {
				delete(o.queues, inode)
				delete(o.workers, inode)
				o.Unlock()
				return
			}
			o.Unlock()
			continue
		}
		if err := o.process(cp); err != nil {
			logger.Errorf("ordered checkpoint %d for inode %d: %s", cp.Sequence, inode, err)
			time.Sleep(time.Second)
			continue
		}
	}
}

func (o *orderedCoordinator) process(cp *orderedCheckpoint) error {
	errs := make(chan error, len(cp.Slices))
	for _, s := range cp.Slices {
		go func(s orderedSlice) {
			errs <- o.store.UploadStaging(s.ID, int(s.Size))
		}(s)
	}
	var firstErr error
	for range cp.Slices {
		if err := <-errs; err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if firstErr != nil {
		return firstErr
	}
	if err := o.waitForCommitTurn(cp); err != nil {
		return err
	}

	for cp.Committed < len(cp.Slices) {
		s := cp.Slices[cp.Committed]
		committed := false
		if cp.recovered {
			var slices []meta.Slice
			if st := o.m.Read(meta.Background(), cp.Inode, s.Chunk, &slices); st == 0 {
				committed = containsOrderedSlice(slices, s.Pos, s.slice())
			}
		}
		if !committed {
			st := o.m.Write(meta.Background(), cp.Inode, s.Chunk, s.Pos, s.slice(), time.Unix(0, s.MtimeUnixNano))
			if st != 0 {
				return st
			}
		}
		cp.Committed++
		o.reader.Invalidate(cp.Inode, uint64(s.Chunk)*meta.ChunkSize+uint64(s.Pos), uint64(s.Len))
	}

	o.Lock()
	if cp.Global != o.committedGlobal {
		o.Unlock()
		return fmt.Errorf("global checkpoint floor is %d, expected %d", o.committedGlobal, cp.Global)
	}
	o.committedGlobal = cp.Global + 1
	queue := o.queues[cp.Inode]
	if len(queue) == 0 || queue[0] != cp {
		o.Unlock()
		return errors.New("ordered checkpoint queue changed unexpectedly")
	}
	if len(o.global) == 0 || o.global[0] != cp {
		o.Unlock()
		return errors.New("global ordered checkpoint queue changed unexpectedly")
	}
	o.queues[cp.Inode] = queue[1:]
	o.global = o.global[1:]
	o.completed = append(o.completed, cp)
	releaseHold := len(o.queues[cp.Inode]) == 0 && o.held[cp.Inode]
	if releaseHold {
		delete(o.held, cp.Inode)
	}
	close(o.changed)
	o.changed = make(chan struct{})
	o.Unlock()
	o.notifyFloorFlusher()
	if releaseHold {
		_ = o.m.Close(meta.Background(), cp.Inode)
	}
	return nil
}

func (o *orderedCoordinator) notifyFloorFlusher() {
	if o.floorWake == nil {
		return
	}
	select {
	case o.floorWake <- struct{}{}:
	default:
	}
}

func (o *orderedCoordinator) runFloorFlusher() {
	for range o.floorWake {
		time.Sleep(100 * time.Millisecond)
		for len(o.floorWake) > 0 {
			<-o.floorWake
		}
		if err := o.flushCompleted(); err != nil {
			logger.Errorf("persist ordered checkpoint floor: %s", err)
			time.Sleep(time.Second)
			o.notifyFloorFlusher()
		}
	}
}

func (o *orderedCoordinator) flushCompleted() error {
	o.floorMu.Lock()
	defer o.floorMu.Unlock()

	o.RLock()
	if len(o.completed) == 0 {
		o.RUnlock()
		return nil
	}
	floor := o.completed[len(o.completed)-1].Global + 1
	o.RUnlock()

	if err := o.saveGlobalFloor(floor); err != nil {
		return err
	}

	o.Lock()
	count := 0
	for count < len(o.completed) && o.completed[count].Global < floor {
		count++
	}
	completed := append([]*orderedCheckpoint(nil), o.completed[:count]...)
	o.completed = o.completed[count:]
	o.Unlock()

	for _, cp := range completed {
		if err := os.Remove(cp.path); err != nil && !os.IsNotExist(err) {
			logger.Warnf("remove ordered checkpoint %s: %s", cp.path, err)
		}
		for _, s := range cp.Slices {
			o.store.RemoveStaging(s.ID, int(s.Size))
		}
	}
	return nil
}

func (o *orderedCoordinator) waitForCommitTurn(cp *orderedCheckpoint) error {
	for {
		o.RLock()
		ready := len(o.global) > 0 && o.global[0] == cp
		changed := o.changed
		o.RUnlock()
		if ready {
			return nil
		}
		<-changed
	}
}

func containsOrderedSlice(slices []meta.Slice, pos uint32, expected meta.Slice) bool {
	wantEnd := pos + expected.Len
	var cursor, covered uint32
	for _, slice := range slices {
		end := cursor + slice.Len
		start := cursor
		if start < pos {
			start = pos
		}
		if end > wantEnd {
			end = wantEnd
		}
		if start < end {
			if slice.Id != expected.Id || slice.Size != expected.Size || slice.Off+start-cursor != expected.Off+start-pos {
				return false
			}
			covered += end - start
		}
		cursor += slice.Len
		if cursor >= wantEnd {
			break
		}
	}
	return covered == expected.Len
}

func (o *orderedCoordinator) drain(ctx meta.Context, inode Ino) syscall.Errno {
	for {
		o.RLock()
		empty := len(o.queues[inode]) == 0
		completed := false
		for _, cp := range o.completed {
			if cp.Inode == inode {
				completed = true
				break
			}
		}
		changed := o.changed
		o.RUnlock()
		if empty {
			if completed {
				if err := o.flushCompleted(); err != nil {
					logger.Errorf("persist ordered checkpoints before draining inode %d: %s", inode, err)
					return syscall.EIO
				}
			}
			return 0
		}
		if ctx.Canceled() {
			return syscall.EINTR
		}
		select {
		case <-changed:
		case <-time.After(time.Millisecond * 100):
		}
	}
}

func (o *orderedCoordinator) drainAll() error {
	for {
		o.RLock()
		empty := true
		for _, queue := range o.queues {
			if len(queue) > 0 {
				empty = false
				break
			}
		}
		changed := o.changed
		o.RUnlock()
		if empty {
			return o.flushCompleted()
		}
		<-changed
	}
}

func (o *orderedCoordinator) length(inode Ino) uint64 {
	o.RLock()
	defer o.RUnlock()
	var length uint64
	for _, cp := range o.queues[inode] {
		for _, s := range cp.Slices {
			end := uint64(s.Chunk)*meta.ChunkSize + uint64(s.Pos+s.Len)
			if end > length {
				length = end
			}
		}
	}
	return length
}

func (o *orderedCoordinator) overlay(inode Ino, chunkIndex uint32, base []meta.Slice) []meta.Slice {
	o.RLock()
	var pending []orderedSlice
	for _, cp := range o.queues[inode] {
		for _, s := range cp.Slices {
			if s.Chunk == chunkIndex {
				pending = append(pending, s)
			}
		}
	}
	o.RUnlock()
	for _, s := range pending {
		base = overlaySlice(base, s.Pos, s.slice())
	}
	return base
}

func overlaySlice(base []meta.Slice, pos uint32, replacement meta.Slice) []meta.Slice {
	end := pos + replacement.Len
	var out []meta.Slice
	var cursor uint32
	inserted := false
	for _, current := range base {
		currentEnd := cursor + current.Len
		switch {
		case currentEnd <= pos:
			out = append(out, current)
		case cursor >= end:
			if !inserted {
				out = append(out, replacement)
				inserted = true
			}
			out = append(out, current)
		default:
			if cursor < pos {
				out = append(out, subslice(current, 0, pos-cursor))
			}
			if !inserted {
				out = append(out, replacement)
				inserted = true
			}
			if currentEnd > end {
				out = append(out, subslice(current, end-cursor, currentEnd-end))
			}
		}
		cursor = currentEnd
	}
	if !inserted {
		if cursor < pos {
			out = append(out, meta.Slice{Size: pos - cursor, Len: pos - cursor})
		}
		out = append(out, replacement)
	}
	return out
}

func subslice(s meta.Slice, delta, length uint32) meta.Slice {
	if s.Id == 0 {
		return meta.Slice{Size: length, Len: length}
	}
	s.Off += delta
	s.Len = length
	return s
}
