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

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/vfs"
	"github.com/stretchr/testify/require"
)

func BenchmarkSmartmapOpenMappedFileSparse64MiB(b *testing.B) {
	jfs, _ := createTestVFS(nil, "")
	ctx := vfs.NewLogContext(meta.Background())
	const size = 64 << 20
	createSparseVFSFile(b, jfs, ctx, "sparse-memory", size)

	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		cache := newUFFDSharedCache()
		memory, err := cache.openMappedFile(jfs, ctx, "/sparse-memory", size)
		if err != nil {
			cache.close()
			if reason := hugeTLBUnavailableReason(err); reason != "" {
				b.Skip(reason)
			}
			b.Fatal(err)
		}
		b.ReportMetric(float64(len(cache.pages)), "unique_pages/op")
		b.ReportMetric(float64(len(memory.extents)), "extents/op")
		if err := cache.closeMemory(memory); err != nil {
			b.Fatal(err)
		}
		cache.close()
	}
}

func createSparseVFSFile(t testing.TB, jfs *vfs.VFS, ctx vfs.LogContext, name string, size uint64) vfs.Ino {
	t.Helper()
	entry, fh, st := jfs.Create(ctx, meta.RootInode, name, 0644, 0, syscall.O_RDWR)
	require.Equal(t, syscall.Errno(0), st)
	attr := &vfs.Attr{}
	require.Equal(t, syscall.Errno(0), jfs.Truncate(ctx, entry.Inode, int64(size), fh, attr))
	require.Equal(t, syscall.Errno(0), jfs.Flush(ctx, entry.Inode, fh, 0))
	jfs.Release(ctx, entry.Inode, fh)
	return entry.Inode
}
