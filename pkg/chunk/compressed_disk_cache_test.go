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

package chunk

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/compress"
	"github.com/juicedata/juicefs/pkg/utils"
	"github.com/stretchr/testify/require"
)

func compressedCacheTestConfig(t testing.TB) Config {
	t.Helper()
	return Config{
		BlockSize:         1 << 20,
		CacheDir:          t.TempDir(),
		CacheMode:         0600,
		CacheSize:         10 << 20,
		CacheItems:        1024,
		CacheChecksum:     CsFull,
		Compress:          "lz4",
		AutoCreate:        true,
		BufferSize:        32 << 20,
		CacheScanInterval: 300 * time.Second,
	}
}

func BenchmarkDiskCacheStageCompression(b *testing.B) {
	for _, algorithm := range []string{"none", "lz4", "zstd"} {
		b.Run(algorithm, func(b *testing.B) {
			metrics := &cacheManagerMetrics{}
			metrics.initMetrics()
			keys, err := NewKeyIndex(&Config{CacheEviction: Eviction2Random})
			require.NoError(b, err)
			cache := &cacheStore{
				dir:        b.TempDir() + string(os.PathSeparator),
				mode:       0600,
				m:          metrics,
				checksum:   CsFull,
				compressor: compress.NewCompressor(algorithm),
				keys:       keys,
				opTs:       make(map[time.Duration]func() error),
			}
			cache.state = newDCState(dcUnchanged, cache)
			data := bytes.Repeat([]byte("compressible-cache-data-"), (1<<20)/24)
			path := filepath.Join(cache.dir, "benchmark")
			size, err := cache.flushPage(path, data, false, 0)
			require.NoError(b, err)
			b.SetBytes(int64(len(data)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := cache.flushPage(path, data, false, 0); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(size), "disk-B/op")
		})
	}
}

func TestCompressedDiskCacheRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		algorithm string
		name      string
		checksum  string
	}{
		{algorithm: "lz4", name: "LZ4", checksum: CsNone},
		{algorithm: "lz4", name: "LZ4", checksum: CsFull},
		{algorithm: "zstd", name: "Zstd", checksum: CsFull},
	} {
		t.Run(tc.algorithm+"-"+tc.checksum, func(t *testing.T) {
			conf := compressedCacheTestConfig(t)
			conf.Compress = tc.algorithm
			conf.CacheChecksum = tc.checksum
			m := newCacheManager(&conf, nil, nil)
			data := bytes.Repeat([]byte("compressible-cache-data-"), 16<<10)
			key := fmt.Sprintf("chunks/0/5/5000_2_%d", len(data))

			stagingPath, err := m.stage(key, data, 2)
			require.NoError(t, err)
			fi, err := os.Stat(stagingPath)
			require.NoError(t, err)
			require.Less(t, fi.Size(), int64(len(data)))

			cf, err := openCacheFile(stagingPath, len(data), conf.CacheChecksum)
			require.NoError(t, err)
			require.NotNil(t, cf.compressedFooter)
			require.Equal(t, tc.name, cf.compressedFooter.Compression)
			require.Equal(t, uint8(2), cf.compressedFooter.Tier)
			got := make([]byte, len(data))
			n, err := cf.ReadAt(got, 0)
			require.NoError(t, err)
			require.Equal(t, len(data), n)
			require.Equal(t, data, got)
			encoded, ok, err := cf.encodedPage()
			require.NoError(t, err)
			require.True(t, ok)
			require.Less(t, len(encoded.Data), len(data))
			encoded.Release()
			require.NoError(t, cf.Close())

			r, err := m.load(key)
			require.NoError(t, err)
			partial := make([]byte, 257)
			n, err = r.ReadAt(partial, 123)
			require.NoError(t, err)
			require.Equal(t, len(partial), n)
			require.Equal(t, data[123:123+len(partial)], partial)
			require.NoError(t, r.Close())

			m.uploaded(key, len(data))
			require.NoError(t, m.removeStage(key))
			store := m.(*cacheManager).getStore(key)
			store.scanCached(true)
			_, used := m.stats()
			require.Equal(t, fi.Size()+4096, used)
		})
	}
}

func TestCompressedDiskCacheReadsLegacyRawFile(t *testing.T) {
	data := bytes.Repeat([]byte("legacy-cache-data"), 1024)
	content := append(append([]byte(nil), data...), checksum(data)...)
	path := filepath.Join(t.TempDir(), "legacy")
	require.NoError(t, os.WriteFile(path, content, 0600))

	cf, err := openCacheFile(path, len(data), CsFull)
	require.NoError(t, err)
	defer cf.Close()
	require.Nil(t, cf.compressedFooter)
	got := make([]byte, len(data))
	n, err := cf.ReadAt(got, 0)
	require.NoError(t, err)
	require.Equal(t, len(data), n)
	require.Equal(t, data, got)
}

func TestCompressedDiskCacheFallsBackWhenCompressionDoesNotSaveSpace(t *testing.T) {
	conf := compressedCacheTestConfig(t)
	m := newCacheManager(&conf, nil, nil)
	data := make([]byte, 256<<10)
	utils.RandRead(data)
	key := fmt.Sprintf("chunks/0/6/6000_0_%d", len(data))

	stagingPath, err := m.stage(key, data, 0)
	require.NoError(t, err)
	cf, err := openCacheFile(stagingPath, len(data), conf.CacheChecksum)
	require.NoError(t, err)
	defer cf.Close()
	require.Nil(t, cf.compressedFooter)
	got := make([]byte, len(data))
	n, err := cf.ReadAt(got, 0)
	require.NoError(t, err)
	require.Equal(t, len(data), n)
	require.Equal(t, data, got)
}

func TestCompressedDiskCacheDetectsCorruption(t *testing.T) {
	conf := compressedCacheTestConfig(t)
	m := newCacheManager(&conf, nil, nil)
	data := bytes.Repeat([]byte("checksum-protected-cache-data"), 16<<10)
	key := fmt.Sprintf("chunks/0/7/7000_0_%d", len(data))

	stagingPath, err := m.stage(key, data, 0)
	require.NoError(t, err)
	f, err := os.OpenFile(stagingPath, os.O_RDWR, 0)
	require.NoError(t, err)
	first := []byte{0}
	_, err = f.ReadAt(first, 0)
	require.NoError(t, err)
	first[0] ^= 0xff
	_, err = f.WriteAt(first, 0)
	require.NoError(t, err)
	require.NoError(t, f.Close())

	cf, err := openCacheFile(stagingPath, len(data), conf.CacheChecksum)
	require.NoError(t, err)
	defer cf.Close()
	_, err = cf.ReadAt(make([]byte, len(data)), 0)
	require.Error(t, err)
}
