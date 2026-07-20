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
	"container/heap"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/object"
	"github.com/juicedata/juicefs/pkg/utils"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

type delayedPutStore struct {
	object.ObjectStorage
	delay         time.Duration
	gate          <-chan struct{}
	started       chan string
	completed     atomic.Uint64
	putActive     atomic.Int64
	putMaxActive  atomic.Int64
	putNanos      atomic.Uint64
	firstPutStart atomic.Int64
	lastPutEnd    atomic.Int64
}

type writeModeMetrics struct {
	finishCalls      atomic.Uint64
	finishNanos      atomic.Uint64
	syncCalls        atomic.Uint64
	syncNanos        atomic.Uint64
	uploadCalls      atomic.Uint64
	uploadNanos      atomic.Uint64
	metadataCalls    atomic.Uint64
	metadataNanos    atomic.Uint64
	writeNanos       time.Duration
	fsyncNanos       time.Duration
	foregroundStart  time.Time
	foregroundFinish time.Time
}

type measuredChunkStore struct {
	chunk.ChunkStore
	ordered chunk.OrderedStore
	metrics *writeModeMetrics
}

type measuredChunkWriter struct {
	chunk.Writer
	metrics *writeModeMetrics
}

func (w *measuredChunkWriter) Finish(length int) error {
	start := time.Now()
	err := w.Writer.Finish(length)
	w.metrics.finishNanos.Add(uint64(time.Since(start)))
	w.metrics.finishCalls.Add(1)
	return err
}

func (s *measuredChunkStore) NewWriter(id uint64, tierID uint8) chunk.Writer {
	return &measuredChunkWriter{Writer: s.ChunkStore.NewWriter(id, tierID), metrics: s.metrics}
}

func (s *measuredChunkStore) SyncStaging(id uint64, length int) error {
	start := time.Now()
	err := s.ordered.SyncStaging(id, length)
	s.metrics.syncNanos.Add(uint64(time.Since(start)))
	s.metrics.syncCalls.Add(1)
	return err
}

func (s *measuredChunkStore) StagingBlocks(id uint64, length int) int {
	return s.ordered.StagingBlocks(id, length)
}

func (s *measuredChunkStore) UploadStagingBlock(id uint64, length, block int) error {
	start := time.Now()
	err := s.ordered.UploadStagingBlock(id, length, block)
	s.metrics.uploadNanos.Add(uint64(time.Since(start)))
	s.metrics.uploadCalls.Add(1)
	return err
}

func (s *measuredChunkStore) RemoveStaging(id uint64, length int) {
	s.ordered.RemoveStaging(id, length)
}

func (s *measuredChunkStore) CleanupStaging(keep map[uint64]int) error {
	return s.ordered.CleanupStaging(keep)
}

type measuredMeta struct {
	meta.Meta
	metrics *writeModeMetrics
}

func (m *measuredMeta) Write(ctx meta.Context, inode meta.Ino, indx, off uint32, slice meta.Slice, mtime time.Time) syscall.Errno {
	start := time.Now()
	st := m.Meta.Write(ctx, inode, indx, off, slice, mtime)
	m.metrics.metadataNanos.Add(uint64(time.Since(start)))
	m.metrics.metadataCalls.Add(1)
	return st
}

type recordingOrderedStore struct {
	uploaded chan uint64
}

func (s *recordingOrderedStore) SyncStaging(uint64, int) error { return nil }
func (s *recordingOrderedStore) StagingBlocks(uint64, int) int { return 1 }
func (s *recordingOrderedStore) UploadStagingBlock(id uint64, _, _ int) error {
	s.uploaded <- id
	return nil
}
func (s *recordingOrderedStore) RemoveStaging(uint64, int)           {}
func (s *recordingOrderedStore) CleanupStaging(map[uint64]int) error { return nil }

type orderedChunkStore struct {
	chunk.ChunkStore
	chunk.OrderedStore
}

type recordingDataReader struct{}

func (recordingDataReader) Open(Ino, uint64) FileReader    { return nil }
func (recordingDataReader) Truncate(Ino, uint64)           {}
func (recordingDataReader) Invalidate(Ino, uint64, uint64) {}

func TestOrderedUploadQueuePrioritizesEarlierFsync(t *testing.T) {
	earlier := &orderedCheckpoint{Global: 7}
	later := &orderedCheckpoint{Global: 8}
	queue := orderedUploadQueue{
		{checkpoint: later, slice: 0, block: 0},
		{checkpoint: earlier, slice: 1, block: 0},
		{checkpoint: earlier, slice: 0, block: 1},
		{checkpoint: earlier, slice: 0, block: 0},
	}
	heap.Init(&queue)

	for _, expected := range []struct {
		checkpoint *orderedCheckpoint
		slice      int
		block      int
	}{
		{earlier, 0, 0},
		{earlier, 0, 1},
		{earlier, 1, 0},
		{later, 0, 0},
	} {
		job := heap.Pop(&queue).(*orderedUpload)
		require.Same(t, expected.checkpoint, job.checkpoint)
		require.Equal(t, expected.slice, job.slice)
		require.Equal(t, expected.block, job.block)
	}
}

type keyedPutStore struct {
	object.ObjectStorage
	started   chan string
	completed chan string
	mu        sync.Mutex
	gates     map[string]chan struct{}
}

func (s *keyedPutStore) Put(ctx context.Context, key string, in io.Reader, getters ...object.AttrGetter) error {
	s.mu.Lock()
	gate := make(chan struct{})
	s.gates[key] = gate
	s.mu.Unlock()
	s.started <- key
	select {
	case <-gate:
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := s.ObjectStorage.Put(ctx, key, in, getters...); err != nil {
		return err
	}
	s.completed <- key
	return nil
}

func (s *keyedPutStore) allow(key string) {
	s.mu.Lock()
	close(s.gates[key])
	s.mu.Unlock()
}

func (s *delayedPutStore) Put(ctx context.Context, key string, in io.Reader, getters ...object.AttrGetter) (err error) {
	start := time.Now()
	s.firstPutStart.CompareAndSwap(0, start.UnixNano())
	active := s.putActive.Add(1)
	for max := s.putMaxActive.Load(); active > max && !s.putMaxActive.CompareAndSwap(max, active); max = s.putMaxActive.Load() {
	}
	defer func() {
		s.putActive.Add(-1)
		s.putNanos.Add(uint64(time.Since(start)))
		s.lastPutEnd.Store(time.Now().UnixNano())
		if err == nil {
			s.completed.Add(1)
		}
	}()
	if s.started != nil {
		s.started <- key
	}
	if s.gate != nil {
		select {
		case <-s.gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	} else if s.delay > 0 {
		timer := time.NewTimer(s.delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err = s.ObjectStorage.Put(ctx, key, in, getters...); err != nil {
		return err
	}
	return nil
}

func newOrderedTestVFS(tb testing.TB, mode string, blob object.ObjectStorage, cacheDir string) (*VFS, meta.Meta) {
	return newOrderedTestVFSMeasured(tb, mode, blob, cacheDir, nil)
}

func newOrderedTestVFSMeasured(tb testing.TB, mode string, blob object.ObjectStorage, cacheDir string, metrics *writeModeMetrics) (*VFS, meta.Meta) {
	tb.Helper()
	metaConf := meta.DefaultConf()
	metaConf.MountPoint = "/ordered-writeback-test"
	metaConf.NoBGJob = true
	m := meta.NewClient("memkv://", metaConf)
	format := &meta.Format{
		Name:        "ordered-writeback-test-" + uuid.NewString(),
		UUID:        uuid.NewString(),
		Storage:     "mem",
		BlockSize:   1024,
		Compression: "none",
		DirStats:    true,
	}
	require.NoError(tb, m.Init(format, true))

	if cacheDir == "" {
		cacheDir = tb.TempDir()
	}
	chunkConf := &chunk.Config{
		BlockSize:      format.BlockSize * 1024,
		Compress:       format.Compression,
		MaxUpload:      32,
		MaxDownload:    32,
		MaxRetries:     1,
		BufferSize:     64 << 20,
		CacheSize:      256 << 20,
		CacheDir:       cacheDir,
		CacheMode:      0600,
		CacheChecksum:  chunk.CsNone,
		CacheFullBlock: true,
		AutoCreate:     true,
	}
	switch mode {
	case "non-writeback":
	case "writeback":
		chunkConf.Writeback = true
	case "ordered-writeback":
		chunkConf.OrderedWriteback = true
	default:
		tb.Fatalf("unknown write mode %q", mode)
	}
	chunkConf.SelfCheck(format.UUID)
	conf := &Config{
		Meta:     metaConf,
		Format:   *format,
		Version:  "JuiceFS",
		Chunk:    chunkConf,
		FuseOpts: &FuseOptions{},
	}
	registry := prometheus.NewRegistry()
	store := chunk.NewCachedStore(blob, *chunkConf, registry)
	var vfsMeta meta.Meta = m
	var vfsStore chunk.ChunkStore = store
	if metrics != nil {
		vfsMeta = &measuredMeta{Meta: m, metrics: metrics}
		vfsStore = &measuredChunkStore{ChunkStore: store, ordered: store.(chunk.OrderedStore), metrics: metrics}
	}
	return NewVFS(conf, vfsMeta, vfsStore, registry, registry), m
}

func TestOrderedWritebackFsyncAndOrdering(t *testing.T) {
	mem, err := object.CreateStorage("mem", "", "", "", "")
	require.NoError(t, err)
	blob := &keyedPutStore{
		ObjectStorage: mem,
		started:       make(chan string, 2),
		completed:     make(chan string, 2),
		gates:         make(map[string]chan struct{}),
	}
	v, m := newOrderedTestVFS(t, "ordered-writeback", blob, "")
	ctx := NewLogContext(meta.NewContext(1, 0, []uint32{0}))
	entry, fh, st := v.Create(ctx, rootID, "file", 0644, 0, syscall.O_RDWR)
	require.Zero(t, st)

	first := []byte("first checkpoint")
	require.Zero(t, v.Write(ctx, entry.Inode, first, 0, fh))
	fsyncDone := make(chan syscall.Errno, 1)
	go func() { fsyncDone <- v.Fsync(ctx, entry.Inode, 0, fh) }()
	select {
	case st = <-fsyncDone:
		require.Zero(t, st)
	case <-time.After(2 * time.Second):
		t.Fatal("fsync waited for object upload")
	}
	var firstKey string
	select {
	case firstKey = <-blob.started:
	case <-time.After(2 * time.Second):
		t.Fatal("first checkpoint upload did not start")
	}

	var slices []meta.Slice
	require.Zero(t, m.Read(meta.Background(), entry.Inode, 0, &slices))
	require.Empty(t, slices, "metadata became visible before upload completed")
	buf := make([]byte, len(first))
	n, st := v.Read(ctx, entry.Inode, buf, 0, fh)
	require.Zero(t, st)
	require.Equal(t, len(first), n)
	require.Equal(t, first, buf)

	second := []byte("second checkpoint")
	require.Zero(t, v.Write(ctx, entry.Inode, second, 0, fh))
	require.Zero(t, v.Fsync(ctx, entry.Inode, 0, fh))
	var secondKey string
	select {
	case secondKey = <-blob.started:
	case <-time.After(2 * time.Second):
		t.Fatal("later checkpoint did not use an available global upload slot")
	}

	blob.allow(secondKey)
	select {
	case completed := <-blob.completed:
		require.Equal(t, secondKey, completed)
	case <-time.After(2 * time.Second):
		t.Fatal("later checkpoint upload did not complete")
	}
	slices = nil
	require.Zero(t, m.Read(meta.Background(), entry.Inode, 0, &slices))
	require.Empty(t, slices, "later checkpoint became visible before the earlier upload completed")

	blob.allow(firstKey)
	require.Zero(t, v.writer.Drain(ctx, entry.Inode))
	slices = nil
	require.Zero(t, m.Read(meta.Background(), entry.Inode, 0, &slices))
	require.NotEmpty(t, slices)
	buf = make([]byte, len(second))
	n, st = v.Read(ctx, entry.Inode, buf, 0, fh)
	require.Zero(t, st)
	require.Equal(t, second, buf[:n])
}

func TestOrderedWritebackRecoversCheckpoint(t *testing.T) {
	mem, err := object.CreateStorage("mem", "", "", "", "")
	require.NoError(t, err)
	v, m := newOrderedTestVFS(t, "non-writeback", mem, "")
	ctx := NewLogContext(meta.NewContext(1, 0, []uint32{0}))
	entry, _, st := v.Create(ctx, rootID, "recovered", 0644, 0, syscall.O_WRONLY)
	require.Zero(t, st)

	root := filepath.Join(t.TempDir(), "orderedstaging")
	require.NoError(t, os.MkdirAll(root, 0700))
	checkpoint := &orderedCheckpoint{
		Version:  orderedCheckpointVersion,
		Inode:    entry.Inode,
		Sequence: 7,
		Slices: []orderedSlice{{
			Chunk: 0,
			Pos:   0,
			ID:    101,
			Size:  4,
			Len:   4,
		}},
	}
	writer := &orderedCoordinator{root: root}
	require.NoError(t, writer.saveLocked(checkpoint))

	store := &recordingOrderedStore{uploaded: make(chan uint64, 1)}
	recovered := &orderedCoordinator{
		m:              m,
		store:          store,
		reader:         recordingDataReader{},
		root:           root,
		pendingByInode: make(map[Ino][]*orderedCheckpoint),
		next:           make(map[Ino]uint64),
		changed:        make(chan struct{}),
		held:           make(map[Ino]bool),
	}
	require.NoError(t, recovered.load())
	require.Zero(t, recovered.drain(meta.Background(), entry.Inode))
	select {
	case id := <-store.uploaded:
		require.Equal(t, uint64(101), id)
	default:
		t.Fatal("recovered checkpoint was not uploaded")
	}
	var slices []meta.Slice
	require.Zero(t, m.Read(meta.Background(), entry.Inode, 0, &slices))
	require.Len(t, slices, 1)
	require.Equal(t, uint64(101), slices[0].Id)
	_, err = os.Stat(checkpoint.path)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestOrderedWritebackRecoversCommittedCheckpointWithoutRewritingMetadata(t *testing.T) {
	mem, err := object.CreateStorage("mem", "", "", "", "")
	require.NoError(t, err)
	v, m := newOrderedTestVFS(t, "non-writeback", mem, "")
	ctx := NewLogContext(meta.NewContext(1, 0, []uint32{0}))
	entry, _, st := v.Create(ctx, rootID, "committed", 0644, 0, syscall.O_WRONLY)
	require.Zero(t, st)
	slice := meta.Slice{Id: 103, Size: 4, Len: 4}
	require.Zero(t, m.Write(meta.Background(), entry.Inode, 0, 0, slice, time.Now()))

	root := filepath.Join(t.TempDir(), "orderedstaging")
	require.NoError(t, os.MkdirAll(root, 0700))
	checkpoint := &orderedCheckpoint{
		Version: orderedCheckpointVersion,
		Inode:   entry.Inode,
		Slices:  []orderedSlice{{ID: slice.Id, Size: slice.Size, Len: slice.Len}},
	}
	require.NoError(t, (&orderedCoordinator{root: root}).saveLocked(checkpoint))

	metrics := &writeModeMetrics{}
	recovered := &orderedCoordinator{
		m:              &measuredMeta{Meta: m, metrics: metrics},
		store:          &recordingOrderedStore{uploaded: make(chan uint64, 1)},
		reader:         recordingDataReader{},
		root:           root,
		pendingByInode: make(map[Ino][]*orderedCheckpoint),
		next:           make(map[Ino]uint64),
		changed:        make(chan struct{}),
		held:           make(map[Ino]bool),
	}
	require.NoError(t, recovered.load())
	require.Zero(t, recovered.drain(meta.Background(), entry.Inode))
	require.Zero(t, metrics.metadataCalls.Load())
	_, err = os.Stat(checkpoint.path)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestOrderedWritebackPreservesCrossFileFsyncOrder(t *testing.T) {
	mem, err := object.CreateStorage("mem", "", "", "", "")
	require.NoError(t, err)
	blob := &keyedPutStore{
		ObjectStorage: mem,
		started:       make(chan string, 2),
		completed:     make(chan string, 2),
		gates:         make(map[string]chan struct{}),
	}
	v, m := newOrderedTestVFS(t, "ordered-writeback", blob, "")
	ctx := NewLogContext(meta.NewContext(1, 0, []uint32{0}))
	a, afh, st := v.Create(ctx, rootID, "a", 0644, 0, syscall.O_WRONLY)
	require.Zero(t, st)
	b, bfh, st := v.Create(ctx, rootID, "b", 0644, 0, syscall.O_WRONLY)
	require.Zero(t, st)

	require.Zero(t, v.Write(ctx, a.Inode, []byte("a"), 0, afh))
	require.Zero(t, v.Fsync(ctx, a.Inode, 0, afh))
	keyA := <-blob.started
	require.Zero(t, v.Write(ctx, b.Inode, []byte("b"), 0, bfh))
	require.Zero(t, v.Fsync(ctx, b.Inode, 0, bfh))
	keyB := <-blob.started

	blob.allow(keyB)
	require.Equal(t, keyB, <-blob.completed)
	var slices []meta.Slice
	require.Zero(t, m.Read(meta.Background(), b.Inode, 0, &slices))
	require.Empty(t, slices, "later file became visible before the earlier fsync checkpoint")

	blob.allow(keyA)
	require.NoError(t, v.writer.FlushAll())
	for _, inode := range []Ino{a.Inode, b.Inode} {
		slices = nil
		require.Zero(t, m.Read(meta.Background(), inode, 0, &slices))
		require.NotEmpty(t, slices)
	}
}

func TestOrderedWritebackCommitsReadyMetadataWithoutWaitingForLaterUploads(t *testing.T) {
	mem, err := object.CreateStorage("mem", "", "", "", "")
	require.NoError(t, err)
	blob := &keyedPutStore{
		ObjectStorage: mem,
		started:       make(chan string, 2),
		completed:     make(chan string, 2),
		gates:         make(map[string]chan struct{}),
	}
	v, m := newOrderedTestVFS(t, "ordered-writeback", blob, "")
	ordered := v.writer.(*dataWriter).ordered
	ordered.Lock()
	ordered.maxUpload = 1
	ordered.Unlock()
	ctx := NewLogContext(meta.NewContext(1, 0, []uint32{0}))
	a, afh, st := v.Create(ctx, rootID, "a", 0644, 0, syscall.O_WRONLY)
	require.Zero(t, st)
	b, bfh, st := v.Create(ctx, rootID, "b", 0644, 0, syscall.O_WRONLY)
	require.Zero(t, st)

	require.Zero(t, v.Write(ctx, a.Inode, []byte("a"), 0, afh))
	require.Zero(t, v.Fsync(ctx, a.Inode, 0, afh))
	keyA := <-blob.started
	require.Zero(t, v.Write(ctx, b.Inode, []byte("b"), 0, bfh))
	require.Zero(t, v.Fsync(ctx, b.Inode, 0, bfh))

	blob.allow(keyA)
	require.Equal(t, keyA, <-blob.completed)
	keyB := <-blob.started
	require.Eventually(t, func() bool {
		var slices []meta.Slice
		return m.Read(meta.Background(), a.Inode, 0, &slices) == 0 && len(slices) > 0
	}, time.Second, time.Millisecond, "ready metadata was not committed while a later upload remained pending")

	var slices []meta.Slice
	require.Zero(t, m.Read(meta.Background(), b.Inode, 0, &slices))
	require.Empty(t, slices)
	blob.allow(keyB)
	require.NoError(t, v.writer.FlushAll())
}

func TestOrderedWritebackRejectsMissingGlobalCheckpoint(t *testing.T) {
	mem, err := object.CreateStorage("mem", "", "", "", "")
	require.NoError(t, err)
	v, m := newOrderedTestVFS(t, "non-writeback", mem, "")
	ctx := NewLogContext(meta.NewContext(1, 0, []uint32{0}))
	entry, _, st := v.Create(ctx, rootID, "gap", 0644, 0, syscall.O_WRONLY)
	require.Zero(t, st)

	root := filepath.Join(t.TempDir(), "orderedstaging")
	require.NoError(t, os.MkdirAll(root, 0700))
	checkpoint := &orderedCheckpoint{
		Version:  orderedCheckpointVersion,
		Inode:    entry.Inode,
		Sequence: 0,
		Global:   1,
		Slices:   []orderedSlice{{ID: 102, Size: 4, Len: 4}},
	}
	require.NoError(t, (&orderedCoordinator{root: root}).saveLocked(checkpoint))
	recovered := &orderedCoordinator{
		m:              m,
		store:          &recordingOrderedStore{uploaded: make(chan uint64, 1)},
		reader:         recordingDataReader{},
		root:           root,
		pendingByInode: make(map[Ino][]*orderedCheckpoint),
		next:           make(map[Ino]uint64),
		changed:        make(chan struct{}),
		held:           make(map[Ino]bool),
	}
	err = recovered.load()
	require.ErrorContains(t, err, "missing global ordered checkpoint 0 before 1")
}

func TestOrderedWritebackJournalHasSingleOwner(t *testing.T) {
	conf := &Config{Chunk: &chunk.Config{CacheDir: t.TempDir(), OrderedWriteback: true}}
	store := &orderedChunkStore{OrderedStore: &recordingOrderedStore{uploaded: make(chan uint64, 1)}}
	first, guard, err := newOrderedCoordinator(conf, nil, store, recordingDataReader{})
	require.NoError(t, err)
	require.Nil(t, guard)
	t.Cleanup(func() { require.NoError(t, first.owner.Close()) })

	_, _, err = newOrderedCoordinator(conf, nil, store, recordingDataReader{})
	require.ErrorContains(t, err, "already owned")
}

func TestOrderedWritebackRejectsDowngradeWithPendingCheckpoint(t *testing.T) {
	cacheDir := t.TempDir()
	root := filepath.Join(cacheDir, "orderedstaging")
	require.NoError(t, os.MkdirAll(root, 0700))
	require.NoError(t, (&orderedCoordinator{root: root}).saveLocked(&orderedCheckpoint{
		Version: orderedCheckpointVersion,
		Inode:   2,
		Slices:  []orderedSlice{{ID: 1, Size: 1, Len: 1}},
	}))

	conf := &Config{Chunk: &chunk.Config{CacheDir: cacheDir}}
	_, _, err := newOrderedCoordinator(conf, nil, nil, recordingDataReader{})
	require.ErrorContains(t, err, "remount with ordered-writeback")
}

func TestOrderedWritebackJournalPreventsMixedModeCacheUse(t *testing.T) {
	conf := &Config{Chunk: &chunk.Config{CacheDir: t.TempDir(), OrderedWriteback: true}}
	store := &orderedChunkStore{OrderedStore: &recordingOrderedStore{uploaded: make(chan uint64, 1)}}
	ordered, _, err := newOrderedCoordinator(conf, nil, store, recordingDataReader{})
	require.NoError(t, err)
	require.NoError(t, ordered.owner.Close())

	conf.Chunk.OrderedWriteback = false
	_, guard, err := newOrderedCoordinator(conf, nil, nil, recordingDataReader{})
	require.NoError(t, err)
	require.NotNil(t, guard)
	t.Cleanup(func() { require.NoError(t, guard.Close()) })

	conf.Chunk.OrderedWriteback = true
	_, _, err = newOrderedCoordinator(conf, nil, store, recordingDataReader{})
	require.ErrorContains(t, err, "already owned")
}

func TestOrderedWritebackDrainClearsPendingInode(t *testing.T) {
	mem, err := object.CreateStorage("mem", "", "", "", "")
	require.NoError(t, err)
	v, _ := newOrderedTestVFS(t, "ordered-writeback", mem, "")
	ctx := NewLogContext(meta.NewContext(1, 0, []uint32{0}))
	entry, fh, st := v.Create(ctx, rootID, "worker", 0644, 0, syscall.O_WRONLY)
	require.Zero(t, st)
	require.Zero(t, v.Write(ctx, entry.Inode, []byte("data"), 0, fh))
	require.Zero(t, v.Fsync(ctx, entry.Inode, 0, fh))
	require.Zero(t, v.writer.Drain(ctx, entry.Inode))

	ordered := v.writer.(*dataWriter).ordered
	require.Eventually(t, func() bool {
		ordered.RLock()
		defer ordered.RUnlock()
		return len(ordered.pendingByInode[entry.Inode]) == 0
	}, time.Second, time.Millisecond)
}

func TestOrderedWritebackRemovesOrphanedStagingBlocks(t *testing.T) {
	mem, err := object.CreateStorage("mem", "", "", "", "")
	require.NoError(t, err)
	chunkConf := &chunk.Config{
		CacheDir:         t.TempDir(),
		CacheSize:        16 << 20,
		BlockSize:        1 << 20,
		BufferSize:       64 << 20,
		CacheMode:        0600,
		CacheFullBlock:   true,
		AutoCreate:       true,
		OrderedWriteback: true,
	}
	chunkConf.SelfCheck("ordered-orphan-test")
	store := chunk.NewCachedStore(mem, *chunkConf, prometheus.NewRegistry())
	dirs := utils.SplitDir(chunkConf.CacheDir)
	require.NotEmpty(t, dirs)
	orphan := filepath.Join(dirs[0], "orderedstaging", "blocks", "chunks_1_1_1_0_4")
	require.NoError(t, os.WriteFile(orphan, []byte("data"), 0600))

	conf := &Config{Chunk: chunkConf}
	ordered, guard, err := newOrderedCoordinator(conf, nil, store, recordingDataReader{})
	require.NoError(t, err)
	require.Nil(t, guard)
	t.Cleanup(func() { require.NoError(t, ordered.owner.Close()) })
	_, err = os.Stat(orphan)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func BenchmarkFsyncWriteModes(b *testing.B) {
	benchmarkFsyncWriteModes(b, 64)
}

func BenchmarkSingleFileFsyncWriteModes(b *testing.B) {
	benchmarkFsyncWriteModes(b, 1)
}

func benchmarkFsyncWriteModes(b *testing.B, fileCount int) {
	delay := 50 * time.Millisecond
	if value := os.Getenv("JFS_BENCH_S3_PUT_LATENCY"); value != "" {
		parsed, err := time.ParseDuration(value)
		if err != nil {
			b.Fatalf("invalid JFS_BENCH_S3_PUT_LATENCY %q: %s", value, err)
		}
		delay = parsed
	}
	const writeSize = 64 << 10
	batchBytes := fileCount * writeSize
	data := make([]byte, writeSize)
	cacheRoot := b.TempDir()

	for _, mode := range []string{"non-writeback", "writeback", "ordered-writeback"} {
		b.Run(mode, func(b *testing.B) {
			mem, err := object.CreateStorage("mem", "", "", "", "")
			require.NoError(b, err)
			blob := &delayedPutStore{ObjectStorage: mem, delay: delay}
			metrics := &writeModeMetrics{}
			cacheDir, err := os.MkdirTemp(cacheRoot, mode+"-")
			require.NoError(b, err)
			v, _ := newOrderedTestVFSMeasured(b, mode, blob, cacheDir, metrics)
			ctx := NewLogContext(meta.NewContext(1, 0, []uint32{0}))
			inodes := make([]Ino, fileCount)
			handles := make([]uint64, fileCount)
			for i := range fileCount {
				entry, fh, st := v.Create(ctx, rootID, fmt.Sprintf("file-%d", i), 0644, 0, syscall.O_WRONLY)
				require.Zero(b, st)
				inodes[i], handles[i] = entry.Inode, fh
			}

			operations := b.N * fileCount
			b.SetBytes(int64(batchBytes))
			b.ResetTimer()
			metrics.foregroundStart = time.Now()
			for range b.N {
				for file := range fileCount {
					start := time.Now()
					require.Zero(b, v.Write(ctx, inodes[file], data, 0, handles[file]))
					metrics.writeNanos += time.Since(start)
					start = time.Now()
					require.Zero(b, v.Fsync(ctx, inodes[file], 0, handles[file]))
					metrics.fsyncNanos += time.Since(start)
				}
			}
			b.StopTimer()
			metrics.foregroundFinish = time.Now()
			foregroundElapsed := metrics.foregroundFinish.Sub(metrics.foregroundStart)
			drainStart := time.Now()
			if err = v.writer.FlushAll(); err != nil {
				b.Fatal(err)
			}
			deadline := time.Now().Add(time.Minute)
			for blob.completed.Load() < uint64(operations) && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if completed := blob.completed.Load(); completed < uint64(operations) {
				b.Fatalf("only %d of %d uploads completed", completed, operations)
			}
			drainElapsed := time.Since(drainStart)
			completionTime := time.Now()
			totalBytes := float64(operations * writeSize)
			finishNanos := time.Duration(metrics.finishNanos.Load())
			syncNanos := time.Duration(metrics.syncNanos.Load())
			otherFsyncNanos := metrics.fsyncNanos - finishNanos - syncNanos
			if otherFsyncNanos < 0 {
				otherFsyncNanos = 0
			}
			putSpan := time.Duration(blob.lastPutEnd.Load() - blob.firstPutStart.Load())
			commitTail := completionTime.Sub(time.Unix(0, blob.lastPutEnd.Load()))
			b.ReportMetric(totalBytes/foregroundElapsed.Seconds()/1e6, "app-MB/s")
			b.ReportMetric(float64(commitTail.Microseconds()), "commit-tail-us")
			b.ReportMetric(float64(drainElapsed.Microseconds()), "drain-us")
			b.ReportMetric(float64(finishNanos.Nanoseconds())/float64(operations), "finish-ns/op")
			b.ReportMetric(float64(metrics.fsyncNanos.Nanoseconds())/float64(operations), "fsync-ns/op")
			b.ReportMetric(float64(otherFsyncNanos.Nanoseconds())/float64(operations), "fsync-other-ns/op")
			b.ReportMetric(float64(metrics.metadataNanos.Load())/float64(operations), "meta-write-ns/op")
			b.ReportMetric(float64(metrics.uploadNanos.Load())/float64(operations), "ordered-upload-ns/op")
			b.ReportMetric(float64(blob.putMaxActive.Load()), "put-max-active")
			b.ReportMetric(float64(delay.Microseconds()), "put-delay-us")
			b.ReportMetric(float64(blob.putNanos.Load())/float64(operations), "put-ns/op")
			b.ReportMetric(float64(putSpan.Microseconds()), "put-span-us")
			b.ReportMetric(float64(syncNanos.Nanoseconds())/float64(operations), "stage-sync-ns/op")
			b.ReportMetric(totalBytes/(foregroundElapsed+drainElapsed).Seconds()/1e6, "uploaded-MB/s")
			b.ReportMetric(float64(metrics.writeNanos.Nanoseconds())/float64(operations), "write-ns/op")
		})
	}
}

func BenchmarkOrderedCheckpointFiles(b *testing.B) {
	root := b.TempDir()
	o := &orderedCoordinator{root: root}

	b.Run("record-checkpoint", func(b *testing.B) {
		checkpoints := make([]*orderedCheckpoint, b.N)
		b.ResetTimer()
		for i := range b.N {
			cp := &orderedCheckpoint{Version: orderedCheckpointVersion, Inode: 1, Sequence: uint64(i), Global: uint64(i)}
			if err := o.saveLocked(cp); err != nil {
				b.Fatal(err)
			}
			checkpoints[i] = cp
		}
		b.StopTimer()
		for _, cp := range checkpoints {
			_ = os.Remove(cp.path)
		}
	})

	b.Run("advance-global-floor", func(b *testing.B) {
		b.ResetTimer()
		for i := range b.N {
			if err := o.saveGlobalFloor(uint64(i + 1)); err != nil {
				b.Fatal(err)
			}
		}
	})
}
