package vfs

import (
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"sync"
	"syscall"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/utils"
)

type SharedExtentSourcesRequest struct {
	Files  []Ino
	Ranges []SharedExtentSourceRange
}

type SharedExtentSourceRange struct {
	Off uint64
	Len uint64
}

type SharedExtentSourcesResponse struct {
	Spans []SharedExtentSourceSpan `json:"spans"`
}

type SharedExtentSourceSpan struct {
	Off         uint64 `json:"off"`
	Len         uint64 `json:"len"`
	SourceIndex int    `json:"sourceIndex"`
	SourceIno   Ino    `json:"sourceIno"`
	SourceOff   uint64 `json:"sourceOff"`
	SliceID     uint64 `json:"sliceId,omitempty"`
	SliceOff    uint64 `json:"sliceOff,omitempty"`
}

type MappingPlanRequest struct {
	Target Ino
	Off    uint64
	Len    uint64
}

type MappingPlanResponse struct {
	ArenaPath string                   `json:"arenaPath"`
	ArenaIno  Ino                      `json:"arenaIno"`
	TargetIno Ino                      `json:"targetIno"`
	Spans     []SharedExtentSourceSpan `json:"spans"`
}

type patchworkArenaCopyJob struct {
	srcOff uint64
	dstOff uint64
	len    uint64
}

const patchworkArenaAlign = 2 * 1024 * 1024
const patchworkArenaSourceIndex = 0
const patchworkLeafSourceIndex = 1

type sharedExtentSliceSpan struct {
	start uint64
	end   uint64
	id    uint64
	off   uint64
}

func decodeMappingPlanRequest(r *utils.Buffer) (*MappingPlanRequest, error) {
	if r.Left() != 24 {
		return nil, errors.New("invalid mapping plan request")
	}
	return &MappingPlanRequest{
		Target: Ino(r.Get64()),
		Off:    r.Get64(),
		Len:    r.Get64(),
	}, nil
}

func (v *VFS) GetMappingPlan(ctx meta.Context, req *MappingPlanRequest) (*MappingPlanResponse, syscall.Errno) {
	if req == nil || req.Len == 0 || req.Off+req.Len < req.Off {
		return nil, syscall.EINVAL
	}
	var targetAttr meta.Attr
	if st := v.Meta.GetAttr(ctx, req.Target, &targetAttr); st != 0 {
		return nil, st
	}
	if targetAttr.Typ != meta.TypeFile {
		return nil, syscall.EINVAL
	}
	arenaIno, st := v.ensurePatchworkArenaFile(ctx)
	if st != 0 {
		return nil, st
	}
	spans, st := v.sharedExtentSourceSpans(ctx, []Ino{req.Target, req.Target}, []uint64{targetAttr.Length, targetAttr.Length}, req.Off, req.Len)
	if st != 0 {
		return nil, st
	}
	spans = coarsenFragmentedMappingBlocks(spans, req.Target, targetAttr.Length, req.Off, req.Len)
	if st := v.populatePatchworkArena(ctx, req.Target, arenaIno, spans); st != 0 {
		return nil, st
	}
	arenaPath := filepath.Join(v.Conf.Mountpoint, ".patchwork", "arena", "extents")
	return &MappingPlanResponse{ArenaPath: arenaPath, ArenaIno: arenaIno, TargetIno: req.Target, Spans: spans}, 0
}

func (v *VFS) ensurePatchworkArenaFile(ctx meta.Context) (Ino, syscall.Errno) {
	patchwork, st := v.ensurePatchworkDir(ctx, meta.RootInode, ".patchwork")
	if st != 0 {
		return 0, st
	}
	arenaDir, st := v.ensurePatchworkDir(ctx, patchwork, "arena")
	if st != 0 {
		return 0, st
	}
	var ino Ino
	var attr meta.Attr
	st = v.Meta.Lookup(ctx, arenaDir, "extents", &ino, &attr, true)
	if st == 0 {
		if attr.Typ != meta.TypeFile {
			return 0, syscall.EINVAL
		}
		return ino, 0
	}
	if st != syscall.ENOENT {
		return 0, st
	}
	st = v.Meta.Create(ctx, arenaDir, "extents", 0644, 0, 0, &ino, &attr)
	if st != 0 && st != syscall.EEXIST {
		return 0, st
	}
	if st == syscall.EEXIST {
		st = v.Meta.Lookup(ctx, arenaDir, "extents", &ino, &attr, true)
	}
	return ino, st
}

func (v *VFS) ensurePatchworkDir(ctx meta.Context, parent Ino, name string) (Ino, syscall.Errno) {
	var ino Ino
	var attr meta.Attr
	st := v.Meta.Lookup(ctx, parent, name, &ino, &attr, true)
	if st == 0 {
		if attr.Typ != meta.TypeDirectory {
			return 0, syscall.EINVAL
		}
		return ino, 0
	}
	if st != syscall.ENOENT {
		return 0, st
	}
	st = v.Meta.Mkdir(ctx, parent, name, 0755, 0, 0, &ino, &attr)
	if st != 0 && st != syscall.EEXIST {
		return 0, st
	}
	if st == syscall.EEXIST {
		st = v.Meta.Lookup(ctx, parent, name, &ino, &attr, true)
	}
	return ino, st
}

func (v *VFS) populatePatchworkArena(ctx meta.Context, target, arena Ino, spans []SharedExtentSourceSpan) syscall.Errno {
	v.patchworkArenaM.Lock()
	defer v.patchworkArenaM.Unlock()

	var attr meta.Attr
	if st := v.Meta.GetAttr(ctx, arena, &attr); st != 0 {
		return st
	}
	if v.patchworkArenaNext < attr.Length {
		v.patchworkArenaNext = alignUp(attr.Length, patchworkArenaAlign)
	}

	var jobs []patchworkArenaCopyJob
	for i := range spans {
		span := &spans[i]
		if span.SourceIndex != patchworkArenaSourceIndex {
			continue
		}
		key := fmt.Sprintf("%d:%d:%d", span.SliceID, span.SliceOff, span.Len)
		dstOff, ok := v.patchworkArenaEntries[key]
		if !ok {
			dstOff = alignUp(v.patchworkArenaNext, patchworkArenaAlign)
			v.patchworkArenaEntries[key] = dstOff
			v.patchworkArenaNext = dstOff + alignUp(span.Len, patchworkArenaAlign)
			jobs = append(jobs, patchworkArenaCopyJob{srcOff: span.Off, dstOff: dstOff, len: span.Len})
		}
		span.SourceIndex = 0
		span.SourceIno = arena
		span.SourceOff = dstOff
	}
	return v.copyPatchworkArenaRanges(ctx, target, arena, jobs)
}

func coarsenFragmentedMappingBlocks(spans []SharedExtentSourceSpan, target Ino, targetLength, off, length uint64) []SharedExtentSourceSpan {
	if len(spans) == 0 || length == 0 || off+length < off {
		return spans
	}
	end := off + length
	directBlocks := fragmentedFullHugeBlocks(spans, targetLength, off, end)
	if len(directBlocks) == 0 {
		return spans
	}

	out := make([]SharedExtentSourceSpan, 0, len(spans))
	i := 0
	cursor := off
	for cursor < end {
		if directBlocks[cursor] {
			appendSharedExtentSourceSpanSlice(&out, directLeafSpan(target, cursor, patchworkArenaAlign))
			cursor += patchworkArenaAlign
			for i < len(spans) && spans[i].Off+spans[i].Len <= cursor {
				i++
			}
			continue
		}
		for i < len(spans) && spans[i].Off+spans[i].Len <= cursor {
			i++
		}
		if i >= len(spans) || spans[i].Off > cursor {
			break
		}
		stop := min(spans[i].Off+spans[i].Len, end)
		nextDirect := nextDirectBlockStart(directBlocks, cursor, stop)
		if nextDirect != 0 {
			stop = nextDirect
		}
		appendSharedExtentSourceSpanSlice(&out, sliceSharedExtentSourceSpan(spans[i], cursor, stop))
		cursor = stop
	}
	return out
}

func fragmentedFullHugeBlocks(spans []SharedExtentSourceSpan, targetLength, off, end uint64) map[uint64]bool {
	first := alignUp(off, patchworkArenaAlign)
	direct := map[uint64]bool{}
	for blockStart := first; blockStart+patchworkArenaAlign <= end && blockStart+patchworkArenaAlign <= targetLength; blockStart += patchworkArenaAlign {
		blockEnd := blockStart + patchworkArenaAlign
		count := 0
		for _, span := range spans {
			spanEnd := span.Off + span.Len
			if spanEnd <= blockStart {
				continue
			}
			if span.Off >= blockEnd {
				break
			}
			count++
			if count > 1 {
				direct[blockStart] = true
				break
			}
		}
	}
	return direct
}

func nextDirectBlockStart(directBlocks map[uint64]bool, start, stop uint64) uint64 {
	for blockStart := alignUp(start, patchworkArenaAlign); blockStart < stop; blockStart += patchworkArenaAlign {
		if directBlocks[blockStart] {
			return blockStart
		}
	}
	return 0
}

func sliceSharedExtentSourceSpan(span SharedExtentSourceSpan, start, stop uint64) SharedExtentSourceSpan {
	if start == span.Off && stop == span.Off+span.Len {
		return span
	}
	delta := start - span.Off
	span.Off = start
	span.Len = stop - start
	if span.SourceIndex >= 0 {
		span.SourceOff += delta
	}
	if span.SliceID != 0 {
		span.SliceOff += delta
	}
	return span
}

func directLeafSpan(target Ino, off, length uint64) SharedExtentSourceSpan {
	return SharedExtentSourceSpan{
		Off:         off,
		Len:         length,
		SourceIndex: patchworkLeafSourceIndex,
		SourceIno:   target,
		SourceOff:   off,
	}
}

func (v *VFS) copyPatchworkArenaRanges(ctx meta.Context, target, arena Ino, jobs []patchworkArenaCopyJob) syscall.Errno {
	if len(jobs) == 0 {
		return 0
	}
	const workers = 8
	jobCh := make(chan patchworkArenaCopyJob)
	errCh := make(chan syscall.Errno, 1)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for job := range jobCh {
				var copied, outLength uint64
				st := v.Meta.CopyFileRange(ctx, target, job.srcOff, arena, job.dstOff, job.len, 0, &copied, &outLength)
				if st == 0 && copied != job.len {
					st = syscall.EIO
				}
				if st != 0 {
					select {
					case errCh <- st:
					default:
					}
					return
				}
			}
		}()
	}
	for _, job := range jobs {
		select {
		case st := <-errCh:
			close(jobCh)
			wg.Wait()
			return st
		case jobCh <- job:
		}
	}
	close(jobCh)
	wg.Wait()
	select {
	case st := <-errCh:
		return st
	default:
		for _, job := range jobs {
			v.reader.Invalidate(arena, job.dstOff, job.len)
		}
		v.invalidateAttr(arena)
		return 0
	}
}

func alignUp(v, align uint64) uint64 {
	return (v + align - 1) / align * align
}

func decodeSharedExtentSourcesRequest(r *utils.Buffer) (*SharedExtentSourcesRequest, error) {
	if r.Left() < 4 {
		return nil, errors.New("missing file count")
	}
	nfiles := int(r.Get32())
	if nfiles < 2 || r.Left() < nfiles*8+4 {
		return nil, errors.New("invalid file count")
	}
	req := &SharedExtentSourcesRequest{Files: make([]Ino, nfiles)}
	for i := range req.Files {
		req.Files[i] = Ino(r.Get64())
	}
	nranges := int(r.Get32())
	if nranges == 0 || r.Left() != nranges*16 {
		return nil, errors.New("invalid range count")
	}
	req.Ranges = make([]SharedExtentSourceRange, nranges)
	for i := range req.Ranges {
		req.Ranges[i] = SharedExtentSourceRange{Off: r.Get64(), Len: r.Get64()}
	}
	return req, nil
}

func (v *VFS) SharedExtentSources(ctx meta.Context, req *SharedExtentSourcesRequest) (*SharedExtentSourcesResponse, syscall.Errno) {
	if req == nil || len(req.Files) < 2 || len(req.Ranges) == 0 {
		return nil, syscall.EINVAL
	}
	lengths := make([]uint64, len(req.Files))
	for i, ino := range req.Files {
		var attr meta.Attr
		if st := v.Meta.GetAttr(ctx, ino, &attr); st != 0 {
			return nil, st
		}
		if attr.Typ != meta.TypeFile {
			return nil, syscall.EINVAL
		}
		lengths[i] = attr.Length
	}

	resp := &SharedExtentSourcesResponse{}
	for _, rg := range req.Ranges {
		if rg.Len == 0 || rg.Off+rg.Len < rg.Off {
			return nil, syscall.EINVAL
		}
		spans, st := v.sharedExtentSourceSpans(ctx, req.Files, lengths, rg.Off, rg.Len)
		if st != 0 {
			return nil, st
		}
		for _, span := range spans {
			appendSharedExtentSourceSpan(resp, span)
		}
	}
	return resp, 0
}

func (v *VFS) sharedExtentSourceSpans(ctx meta.Context, files []Ino, lengths []uint64, off, length uint64) ([]SharedExtentSourceSpan, syscall.Errno) {
	end := off + length
	firstChunk := off / meta.ChunkSize
	lastChunk := (end - 1) / meta.ChunkSize
	var out []SharedExtentSourceSpan
	targetIndex := len(files) - 1
	byFile := make([][]sharedExtentSliceSpan, len(files))
	for i, ino := range files {
		startChunk := uint64(0)
		endChunk := uint64(0)
		if i == targetIndex {
			startChunk = firstChunk
			endChunk = lastChunk
		} else if lengths[i] > 0 {
			endChunk = (lengths[i] - 1) / meta.ChunkSize
		} else {
			continue
		}
		var st syscall.Errno
		byFile[i], st = v.sharedExtentFileSpans(ctx, ino, startChunk, endChunk)
		if st != 0 {
			return nil, st
		}
	}

	for chunk := firstChunk; chunk <= lastChunk; chunk++ {
		chunkStart := chunk * meta.ChunkSize
		chunkEnd := chunkStart + meta.ChunkSize
		if chunkEnd > end {
			chunkEnd = end
		}
		if chunkStart < off {
			chunkStart = off
		}

		bounds := []uint64{chunkStart, chunkEnd}
		for _, target := range byFile[targetIndex] {
			if target.end <= chunkStart || target.start >= chunkEnd {
				continue
			}
			bounds = append(bounds, max(chunkStart, target.start), min(chunkEnd, target.end))
			if target.id == 0 {
				continue
			}
			for j := 0; j < targetIndex; j++ {
				for _, source := range byFile[j] {
					start, stop, ok := sharedExtentTargetIntersection(target, source)
					if !ok || stop <= chunkStart || start >= chunkEnd {
						continue
					}
					bounds = append(bounds, max(chunkStart, start), min(chunkEnd, stop))
				}
			}
		}
		bounds = sortedUniqueBounds(bounds)
		for i := 0; i+1 < len(bounds); i++ {
			start, stop := bounds[i], bounds[i+1]
			if start == stop {
				continue
			}
			sourceIndex := -1
			sourceIno := Ino(0)
			sourceOff := uint64(0)
			target, ok := sharedExtentSpanAt(byFile[targetIndex], start)
			if ok && target.id != 0 {
				sourceIndex = targetIndex
				sourceIno = files[targetIndex]
				sourceOff = start
				for j := 0; j < targetIndex; j++ {
					if source, ok := sharedExtentSourceSpanAt(byFile[j], target, start); ok {
						sourceIndex = j
						sourceIno = files[j]
						sourceOff = sharedExtentSourceOffset(target, source, start)
						break
					}
				}
			}
			sliceID := uint64(0)
			sliceOff := uint64(0)
			if ok && target.id != 0 {
				sliceID = target.id
				sliceOff = target.off + start - target.start
			}
			appendSharedExtentSourceSpanSlice(&out, SharedExtentSourceSpan{
				Off:         start,
				Len:         stop - start,
				SourceIndex: sourceIndex,
				SourceIno:   sourceIno,
				SourceOff:   sourceOff,
				SliceID:     sliceID,
				SliceOff:    sliceOff,
			})
		}
	}
	return out, 0
}

func (v *VFS) sharedExtentFileSpans(ctx meta.Context, ino Ino, firstChunk, lastChunk uint64) ([]sharedExtentSliceSpan, syscall.Errno) {
	var out []sharedExtentSliceSpan
	for chunk := firstChunk; chunk <= lastChunk; chunk++ {
		var slices []meta.Slice
		if st := v.Meta.ReadNoCompact(ctx, ino, uint32(chunk), &slices); st != 0 {
			return nil, st
		}
		out = append(out, sharedExtentSliceSpans(chunk*meta.ChunkSize, slices)...)
	}
	return out, 0
}

func sharedExtentSliceSpans(chunkStart uint64, slices []meta.Slice) []sharedExtentSliceSpan {
	var pos uint64
	spans := make([]sharedExtentSliceSpan, 0, len(slices))
	for _, s := range slices {
		start := chunkStart + pos
		end := start + uint64(s.Len)
		spans = append(spans, sharedExtentSliceSpan{
			start: start,
			end:   end,
			id:    s.Id,
			off:   uint64(s.Off),
		})
		pos += uint64(s.Len)
	}
	return spans
}

func sharedExtentSpanAt(spans []sharedExtentSliceSpan, off uint64) (sharedExtentSliceSpan, bool) {
	i := sort.Search(len(spans), func(i int) bool { return spans[i].end > off })
	if i < len(spans) && spans[i].start <= off && off < spans[i].end {
		return spans[i], true
	}
	return sharedExtentSliceSpan{}, false
}

func sharedExtentSourceSpanAt(spans []sharedExtentSliceSpan, target sharedExtentSliceSpan, targetOff uint64) (sharedExtentSliceSpan, bool) {
	if target.id == 0 {
		return sharedExtentSliceSpan{}, false
	}
	objectOff := target.off + targetOff - target.start
	for _, source := range spans {
		if source.id != target.id {
			continue
		}
		if source.off <= objectOff && objectOff < source.off+source.end-source.start {
			return source, true
		}
	}
	return sharedExtentSliceSpan{}, false
}

func sharedExtentSourceOffset(target, source sharedExtentSliceSpan, targetOff uint64) uint64 {
	objectOff := target.off + targetOff - target.start
	return source.start + objectOff - source.off
}

func sharedExtentTargetIntersection(target, source sharedExtentSliceSpan) (uint64, uint64, bool) {
	if target.id == 0 || target.id != source.id {
		return 0, 0, false
	}
	start := max(target.off, source.off)
	stop := min(target.off+target.end-target.start, source.off+source.end-source.start)
	if start >= stop {
		return 0, 0, false
	}
	return target.start + start - target.off, target.start + stop - target.off, true
}

func sortedUniqueBounds(bounds []uint64) []uint64 {
	sort.Slice(bounds, func(i, j int) bool { return bounds[i] < bounds[j] })
	n := 0
	for _, b := range bounds {
		if n == 0 || bounds[n-1] != b {
			bounds[n] = b
			n++
		}
	}
	return bounds[:n]
}

func appendSharedExtentSourceSpan(resp *SharedExtentSourcesResponse, span SharedExtentSourceSpan) {
	appendSharedExtentSourceSpanSlice(&resp.Spans, span)
}

func appendSharedExtentSourceSpanSlice(spans *[]SharedExtentSourceSpan, span SharedExtentSourceSpan) {
	if span.Len == 0 {
		return
	}
	last := len(*spans) - 1
	if last >= 0 {
		prev := &(*spans)[last]
		if prev.Off+prev.Len == span.Off && prev.SourceIndex == span.SourceIndex && prev.SourceIno == span.SourceIno && prev.SliceID == span.SliceID && (span.SourceIndex < 0 || prev.SourceOff+prev.Len == span.SourceOff) && (span.SliceID == 0 || prev.SliceOff+prev.Len == span.SliceOff) {
			prev.Len += span.Len
			return
		}
	}
	*spans = append(*spans, span)
}
