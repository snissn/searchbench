package main

import (
	"fmt"
	"sort"
	"sync"

	"github.com/snissn/gomap/TreeDB/collections"
)

type colPrefetchSpan struct {
	baseOff  int64
	firstBlk int
	lastBlk  int
	data     []byte
}

type colPrefetchBuf struct {
	spans []colPrefetchSpan
}

func (p *colPrefetchBuf) slice(blkIdx int, ref BlockRef) ([]byte, bool) {
	if p == nil || len(p.spans) == 0 {
		return nil, false
	}
	if len(p.spans) == 1 {
		sp := &p.spans[0]
		if blkIdx < sp.firstBlk || blkIdx > sp.lastBlk {
			return nil, false
		}
		rel := ref.Offset - sp.baseOff
		end := rel + int64(ref.Length)
		if rel < 0 || end > int64(len(sp.data)) {
			return nil, false
		}
		return sp.data[rel:end], true
	}
	lo, hi := 0, len(p.spans)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if p.spans[mid].lastBlk < blkIdx {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= len(p.spans) {
		return nil, false
	}
	sp := &p.spans[lo]
	if blkIdx < sp.firstBlk || blkIdx > sp.lastBlk {
		return nil, false
	}
	rel := ref.Offset - sp.baseOff
	end := rel + int64(ref.Length)
	if rel < 0 || end > int64(len(sp.data)) {
		return nil, false
	}
	return sp.data[rel:end], true
}

func prefetchBlocks(r *ColsReader, blocks []BlockRef, minDoc, maxDoc uint32, hasMaxDoc bool) (*colPrefetchBuf, error) {
	if len(blocks) == 0 || r.Footer.RowCount == 0 {
		return nil, nil
	}
	blkSize := r.Footer.FastBlockRows
	firstBlk := int(minDoc / blkSize)
	lastDoc := r.Footer.RowCount - 1
	if hasMaxDoc {
		if maxDoc <= minDoc {
			return nil, nil
		}
		if maxDoc-1 < lastDoc {
			lastDoc = maxDoc - 1
		}
	}
	lastBlk := int(lastDoc / blkSize)
	if firstBlk >= len(blocks) {
		return nil, nil
	}
	if lastBlk >= len(blocks) {
		lastBlk = len(blocks) - 1
	}
	if firstBlk > lastBlk {
		return nil, nil
	}

	baseOff := blocks[firstBlk].Offset
	endOff := blocks[lastBlk].Offset + int64(blocks[lastBlk].Length)
	totalLen := endOff - baseOff
	if totalLen <= 0 {
		return nil, nil
	}
	buf := make([]byte, totalLen)
	if _, err := r.ra.ReadAt(buf, baseOff); err != nil {
		return nil, fmt.Errorf("prefetch blocks [%d..%d] (%d bytes): %w", firstBlk, lastBlk, totalLen, err)
	}
	return &colPrefetchBuf{
		spans: []colPrefetchSpan{{
			baseOff:  baseOff,
			firstBlk: firstBlk,
			lastBlk:  lastBlk,
			data:     buf,
		}},
	}, nil
}

// buildCoalescedSpans sorts and deduplicates blkIndices, then merges consecutive
// blocks whose byte gap is <= maxGapBytes into contiguous byte-range spans.
func buildCoalescedSpans(blocks []BlockRef, blkIndices []int, maxGapBytes int64) []colPrefetchSpan {
	if len(blocks) == 0 || len(blkIndices) == 0 {
		return nil
	}
	sorted := make([]int, 0, len(blkIndices))
	for _, idx := range blkIndices {
		if idx >= 0 && idx < len(blocks) && blocks[idx].Length > 0 {
			sorted = append(sorted, idx)
		}
	}
	if len(sorted) == 0 {
		return nil
	}
	sort.Ints(sorted)
	// Deduplicate in-place.
	uniq := sorted[:0]
	for _, idx := range sorted {
		if len(uniq) == 0 || uniq[len(uniq)-1] != idx {
			uniq = append(uniq, idx)
		}
	}

	var spans []colPrefetchSpan
	curFirst := uniq[0]
	curLast := uniq[0]
	curStart := blocks[curFirst].Offset
	curEnd := curStart + int64(blocks[curFirst].Length)

	for _, idx := range uniq[1:] {
		ref := blocks[idx]
		refEnd := ref.Offset + int64(ref.Length)
		if ref.Offset >= curStart && ref.Offset-curEnd <= maxGapBytes {
			curLast = idx
			if refEnd > curEnd {
				curEnd = refEnd
			}
		} else {
			spans = append(spans, colPrefetchSpan{
				baseOff:  curStart,
				firstBlk: curFirst,
				lastBlk:  curLast,
				data:     make([]byte, curEnd-curStart),
			})
			curFirst = idx
			curLast = idx
			curStart = ref.Offset
			curEnd = refEnd
		}
	}
	spans = append(spans, colPrefetchSpan{
		baseOff:  curStart,
		firstBlk: curFirst,
		lastBlk:  curLast,
		data:     make([]byte, curEnd-curStart),
	})
	return spans
}

func prefetchSelectedBlocks(r *ColsReader, blocks []BlockRef, blkIndices []int, maxGapBytes int64) (*colPrefetchBuf, error) {
	spans := buildCoalescedSpans(blocks, blkIndices, maxGapBytes)
	if len(spans) == 0 {
		return nil, nil
	}
	if len(spans) == 1 {
		if _, err := r.ra.ReadAt(spans[0].data, spans[0].baseOff); err != nil {
			return nil, fmt.Errorf("prefetch span [%d..%d] (%d bytes): %w", spans[0].firstBlk, spans[0].lastBlk, len(spans[0].data), err)
		}
		return &colPrefetchBuf{spans: spans}, nil
	}

	const maxPar = 16
	sem := make(chan struct{}, maxPar)
	var wg sync.WaitGroup
	errs := make([]error, len(spans))
	for i := range spans {
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int) {
			defer wg.Done()
			defer func() { <-sem }()
			sp := &spans[idx]
			if _, err := r.ra.ReadAt(sp.data, sp.baseOff); err != nil {
				errs[idx] = fmt.Errorf("prefetch span [%d..%d] (%d bytes): %w", sp.firstBlk, sp.lastBlk, len(sp.data), err)
			}
		}(i)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}
	return &colPrefetchBuf{spans: spans}, nil
}

// startAsyncPrefetch launches one or more prefetch functions concurrently and
// returns an idempotent wait function that blocks until all complete and
// returns the first error encountered.
func startAsyncPrefetch(fns ...func() error) func() error {
	var active []func() error
	for _, fn := range fns {
		if fn != nil {
			active = append(active, fn)
		}
	}
	if len(active) == 0 {
		return func() error { return nil }
	}
	var wg sync.WaitGroup
	errs := make([]error, len(active))
	for i, fn := range active {
		wg.Add(1)
		go func(idx int, f func() error) {
			defer wg.Done()
			errs[idx] = f()
		}(i, fn)
	}
	var once sync.Once
	var firstErr error
	return func() error {
		once.Do(func() {
			wg.Wait()
			for _, e := range errs {
				if e != nil {
					firstErr = e
					break
				}
			}
		})
		return firstErr
	}
}

func (s *ColsQuerySession) PrefetchTimestamp(minDoc, maxDoc uint32, hasMaxDoc bool) error {
	p, err := prefetchBlocks(s.r, s.r.Footer.TsBlocks, minDoc, maxDoc, hasMaxDoc)
	if err != nil {
		return err
	}
	s.tsPrefetch = p
	return nil
}

// PrefetchTimestampForSlices prefetches the Timestamp blocks needed for
// sorted-slice top-K evaluation. When the contiguous block span is <= 4 MiB,
// it issues 1 bulk Range GET; otherwise it coalesces and fetches the tail
// block of each slice in parallel without downloading unrelated interior blocks.
func (s *ColsQuerySession) PrefetchTimestampForSlices(slices []collections.TextV3SortedSlice) error {
	blocks := s.r.Footer.TsBlocks
	if len(blocks) == 0 || len(slices) == 0 || s.r.Footer.RowCount == 0 {
		return nil
	}
	blkSize := s.r.Footer.FastBlockRows
	minDoc := slices[0].MinDoc
	maxDoc := slices[0].MaxDoc
	for _, sl := range slices[1:] {
		if sl.MinDoc < minDoc {
			minDoc = sl.MinDoc
		}
		if sl.MaxDoc > maxDoc {
			maxDoc = sl.MaxDoc
		}
	}
	if maxDoc <= minDoc {
		return nil
	}
	firstBlk := int(minDoc / blkSize)
	lastDoc := maxDoc - 1
	if lastDoc >= s.r.Footer.RowCount {
		lastDoc = s.r.Footer.RowCount - 1
	}
	lastBlk := int(lastDoc / blkSize)
	if firstBlk >= len(blocks) {
		return nil
	}
	if lastBlk >= len(blocks) {
		lastBlk = len(blocks) - 1
	}
	const maxBulkTsBytes = 4 << 20
	totalLen := blocks[lastBlk].Offset + int64(blocks[lastBlk].Length) - blocks[firstBlk].Offset
	if totalLen > 0 && totalLen <= maxBulkTsBytes {
		return s.PrefetchTimestamp(minDoc, maxDoc, true)
	}
	tailBlks := make([]int, 0, len(slices))
	for _, sl := range slices {
		if sl.MaxDoc <= sl.MinDoc {
			continue
		}
		td := sl.MaxDoc - 1
		if td >= s.r.Footer.RowCount {
			td = s.r.Footer.RowCount - 1
		}
		tailBlks = append(tailBlks, int(td/blkSize))
	}
	p, err := prefetchSelectedBlocks(s.r, blocks, tailBlks, 160<<10)
	if err != nil {
		return err
	}
	s.tsPrefetch = p
	return nil
}

func (s *ColsQuerySession) PrefetchMinute(minDoc, maxDoc uint32, hasMaxDoc bool) error {
	if len(s.r.Footer.MinuteBlocks) == 0 {
		return s.PrefetchTimestamp(minDoc, maxDoc, hasMaxDoc)
	}
	p, err := prefetchBlocks(s.r, s.r.Footer.MinuteBlocks, minDoc, maxDoc, hasMaxDoc)
	if err != nil {
		return err
	}
	s.minutePrefetch = p
	return nil
}

func (s *ColsQuerySession) PrefetchSeverityText(minDoc, maxDoc uint32, hasMaxDoc bool) error {
	p, err := prefetchBlocks(s.r, s.r.Footer.SevTextBlocks, minDoc, maxDoc, hasMaxDoc)
	if err != nil {
		return err
	}
	s.sevTxtPrefetch = p
	return nil
}

func (s *ColsQuerySession) PrefetchSeverityNumber(minDoc, maxDoc uint32, hasMaxDoc bool) error {
	p, err := prefetchBlocks(s.r, s.r.Footer.SevNumBlocks, minDoc, maxDoc, hasMaxDoc)
	if err != nil {
		return err
	}
	s.sevNumPrefetch = p
	return nil
}

func (s *ColsQuerySession) PrefetchScopeName(minDoc, maxDoc uint32, hasMaxDoc bool) error {
	p, err := prefetchBlocks(s.r, s.r.Footer.ScopeBlocks, minDoc, maxDoc, hasMaxDoc)
	if err != nil {
		return err
	}
	s.scopePrefetch = p
	return nil
}
