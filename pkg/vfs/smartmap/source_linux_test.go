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
	"syscall"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/vfs"
	"github.com/stretchr/testify/require"
)

func TestCaptureUFFDPageSourceDoesNotCompactFragmentedChunk(t *testing.T) {
	jfs, _ := createTestVFS(nil, "")
	ctx := vfs.NewLogContext(meta.Background())
	ino := createFragmentedSmartmapFile(t, jfs, ctx, "target", 8)

	before := readSmartmapChunkNoCompact(t, jfs, ino, 0)
	require.Len(t, before, 8)

	source, err := captureUFFDPageSource(jfs, ctx, ino, uint64(8*4096), 0)
	require.NoError(t, err)
	require.Greater(t, len(source.slices), 4)

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		after := readSmartmapChunkNoCompact(t, jfs, ino, 0)
		require.Len(t, after, len(before), "captureUFFDPageSource compacted target chunk")
		time.Sleep(10 * time.Millisecond)
	}
}

func TestCaptureUFFDPageSourceDedupesZeroPagesAcrossOffsets(t *testing.T) {
	jfs, _ := createTestVFS(nil, "")
	ctx := vfs.NewLogContext(meta.Background())
	ino := createSparseVFSFile(t, jfs, ctx, "sparse", 2*uffdHugePageSize)

	first, err := captureUFFDPageSource(jfs, ctx, ino, 2*uffdHugePageSize, 0)
	require.NoError(t, err)
	second, err := captureUFFDPageSource(jfs, ctx, ino, 2*uffdHugePageSize, uffdHugePageSize)
	require.NoError(t, err)

	require.Equal(t, first.key, second.key)
	require.Len(t, first.slices, 1)
	require.Len(t, second.slices, 1)
	require.Equal(t, uint64(0), first.slices[0].Id)
	require.Equal(t, uint64(0), second.slices[0].Id)
}

func createFragmentedSmartmapFile(t testing.TB, jfs *vfs.VFS, ctx vfs.LogContext, name string, fragments int) vfs.Ino {
	t.Helper()
	entry, fh, st := jfs.Create(ctx, 1, name, 0644, 0, syscall.O_RDWR)
	require.Equal(t, syscall.Errno(0), st)
	jfs.Release(ctx, entry.Inode, fh)

	for i := 0; i < fragments; i++ {
		var id uint64
		require.Equal(t, syscall.Errno(0), jfs.Meta.NewSlice(meta.Background(), &id))
		require.Equal(t, syscall.Errno(0), jfs.Meta.Write(
			meta.Background(),
			entry.Inode,
			0,
			uint32(i*4096),
			meta.Slice{Id: id, Size: 4096, Len: 4096},
			time.Now(),
		))
	}
	return entry.Inode
}

func readSmartmapChunkNoCompact(t testing.TB, jfs *vfs.VFS, ino vfs.Ino, chunk uint32) []meta.Slice {
	t.Helper()
	require.Equal(t, syscall.Errno(0), jfs.Meta.InvalidateChunkCache(meta.Background(), ino, chunk))
	var slices []meta.Slice
	require.Equal(t, syscall.Errno(0), jfs.Meta.ReadNoCompact(meta.Background(), ino, chunk, &slices))
	return slices
}
