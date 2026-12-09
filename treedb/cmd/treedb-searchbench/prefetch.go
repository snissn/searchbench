package main

import (
	"encoding/binary"
	"fmt"
	"sort"
	"sync"

	"github.com/snissn/gomap/TreeDB/collections"
)

const (
	maxPoolFlatU8Cap  = 32 << 20 // 32 MiB
	maxPoolFlatU16Cap = 16 << 20 // 32 MiB
)

var (
	flatU8Pool  sync.Pool
	flatU16Pool sync.Pool
)

func getFlatU8(minCap int) []uint8 {
	if v := flatU8Pool.Get(); v != nil {
		p := v.(*[]uint8)
		if cap(*p) >= minCap {
			return (*p)[:0]
		}
	}
	return make([]uint8, 0, minCap)
}

func putFlatU8(b []uint8) {
	if cap(b) == 0 || cap(b) > maxPoolFlatU8Cap {
		return
	}
	b = b[:0]
	flatU8Pool.Put(&b)
}

func getFlatU16(minCap int) []uint16 {
	if v := flatU16Pool.Get(); v != nil {
		p := v.(*[]uint16)
		if cap(*p) >= minCap {
			return (*p)[:0]
		}
	}
	return make([]uint16, 0, minCap)
}

func putFlatU16(b []uint16) {
	if cap(b) == 0 || cap(b) > maxPoolFlatU16Cap {
		return
	}
	b = b[:0]
	flatU16Pool.Put(&b)
}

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

func prefetchBlocks(r *ColsReader, blocks []BlockRef, blkSize uint32, minDoc, maxDoc uint32, hasMaxDoc bool) (*colPrefetchBuf, error) {
	if len(blocks) == 0 || r.Footer.RowCount == 0 || blkSize == 0 {
		return nil, nil
	}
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

// prefetchDictColumnFlat fetches the contiguous block span for a dict-encoded
// column in 1 bulk Range GET and immediately decodes it into a pooled flat
// []uint8 (width==1) or []uint16 (width==2) slice covering [baseDoc..endDoc).
func prefetchDictColumnFlat(r *ColsReader, blocks []BlockRef, blkSize uint32, width uint8, codec uint8, minDoc, maxDoc uint32, hasMaxDoc bool) (baseDoc uint32, flat8 []uint8, flat16 []uint16, err error) {
	p, err := prefetchBlocks(r, blocks, blkSize, minDoc, maxDoc, hasMaxDoc)
	if err != nil || p == nil || len(p.spans) == 0 {
		return 0, nil, nil, err
	}
	sp := &p.spans[0]
	baseDoc = uint32(sp.firstBlk) * blkSize
	endDoc := uint32(sp.lastBlk+1) * blkSize
	if endDoc > r.Footer.RowCount {
		endDoc = r.Footer.RowCount
	}
	if endDoc <= baseDoc {
		return 0, nil, nil, nil
	}
	totalRows := int(endDoc - baseDoc)

	if width == 1 {
		flat8 = getFlatU8(totalRows)
		for blkIdx := sp.firstBlk; blkIdx <= sp.lastBlk; blkIdx++ {
			comp, ok := p.slice(blkIdx, blocks[blkIdx])
			if !ok {
				putFlatU8(flat8)
				return 0, nil, nil, fmt.Errorf("missing prefetched dict block %d", blkIdx)
			}
			flat8, err = appendDecodedBlock(codec, flat8, comp)
			if err != nil {
				putFlatU8(flat8)
				return 0, nil, nil, fmt.Errorf("decode dict block %d: %w", blkIdx, err)
			}
		}
		if len(flat8) < totalRows {
			putFlatU8(flat8)
			return 0, nil, nil, fmt.Errorf("corrupt dict column: decoded %d rows, want %d", len(flat8), totalRows)
		}
		return baseDoc, flat8, nil, nil
	}

	flat16 = getFlatU16(totalRows)
	var raw []byte
	for blkIdx := sp.firstBlk; blkIdx <= sp.lastBlk; blkIdx++ {
		comp, ok := p.slice(blkIdx, blocks[blkIdx])
		if !ok {
			putFlatU16(flat16)
			return 0, nil, nil, fmt.Errorf("missing prefetched dict block %d", blkIdx)
		}
		raw, err = decodeBlock(codec, comp, raw)
		if err != nil {
			putFlatU16(flat16)
			return 0, nil, nil, fmt.Errorf("decode dict block %d: %w", blkIdx, err)
		}
		cnt := len(raw) / 2
		for i := 0; i < cnt; i++ {
			flat16 = append(flat16, binary.LittleEndian.Uint16(raw[i*2:i*2+2]))
		}
	}
	if len(flat16) < totalRows {
		putFlatU16(flat16)
		return 0, nil, nil, fmt.Errorf("corrupt dict16 column: decoded %d rows, want %d", len(flat16), totalRows)
	}
	return baseDoc, nil, flat16, nil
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
	p, err := prefetchBlocks(s.r, s.r.Footer.TsBlocks, s.r.Footer.FastBlockRows, minDoc, maxDoc, hasMaxDoc)
	if err != nil {
		return err
	}
	s.tsPrefetch = p
	return nil
}

const maxSliceBulkPrefetchBytes = 2 << 20 // 2 MiB hybrid threshold per slice

// collectSlicePrefetchBlocks selects blocks to prefetch for each sorted slice
// (newest rows at MinDoc in Timestamp DESC order):
//   - If the slice's contiguous block span is <= maxSliceBulkBytes, all
//     overlapping blocks [headBlk..lastBlk] are included so selective queries
//     (like Q69) coalesce into 1 Range GET with zero lazy fallback.
//   - Otherwise, only the first 2 overlapping blocks (headBlk, headBlk+1) are
//     prefetched to cap origin bytes on huge 1B+ S3 splits.
func collectSlicePrefetchBlocks(rowCount, blkSize uint32, blocks []BlockRef, slices []collections.TextV3SortedSlice, maxSliceBulkBytes int64) []int {
	numBlocks := len(blocks)
	if blkSize == 0 || numBlocks == 0 || rowCount == 0 || len(slices) == 0 {
		return nil
	}
	// Visit slices in MaxScore DESC order so top-minute TsBlocks are always
	// prefetched first, and cap total split prefetch bytes to avoid eagerly
	// fetching older minutes that CollectTopKSortedSlices skips.
	ordered := slices
	if len(slices) > 1 {
		ordered = make([]collections.TextV3SortedSlice, len(slices))
		copy(ordered, slices)
		sort.Slice(ordered, func(i, j int) bool {
			if ordered[i].MaxScore != ordered[j].MaxScore {
				return ordered[i].MaxScore > ordered[j].MaxScore
			}
			return ordered[i].MinDoc < ordered[j].MinDoc
		})
	}
	maxSplitBytes := maxSliceBulkBytes * 2 // 4 MiB cap per split (lazy fallback handles older minutes)
	seen := make(map[int]struct{}, 32)
	blks := make([]int, 0, 32)
	var totalBytes int64
	addBlk := func(b int) {
		if _, ok := seen[b]; ok {
			return
		}
		seen[b] = struct{}{}
		blks = append(blks, b)
		totalBytes += int64(blocks[b].Length)
	}
	var topScore int64
	if ordered[0].HasMaxScore {
		topScore = ordered[0].MaxScore
	}
	for _, sl := range ordered {
		if sl.MaxDoc <= sl.MinDoc || sl.MinDoc >= rowCount {
			continue
		}
		// Always include all slices in the top minute; stop once split budget is reached for older minutes.
		if totalBytes >= maxSplitBytes && (!sl.HasMaxScore || sl.MaxScore < topScore) {
			break
		}
		lastDoc := sl.MaxDoc - 1
		if lastDoc >= rowCount {
			lastDoc = rowCount - 1
		}
		headBlk := int(sl.MinDoc / blkSize)
		lastBlk := int(lastDoc / blkSize)
		if headBlk >= numBlocks {
			continue
		}
		if lastBlk >= numBlocks {
			lastBlk = numBlocks - 1
		}
		spanBytes := blocks[lastBlk].Offset + int64(blocks[lastBlk].Length) - blocks[headBlk].Offset
		if spanBytes > 0 && spanBytes <= maxSliceBulkBytes && totalBytes+spanBytes <= maxSplitBytes {
			for b := headBlk; b <= lastBlk; b++ {
				addBlk(b)
			}
		} else {
			addBlk(headBlk)
			if headBlk+1 <= lastBlk && totalBytes < maxSplitBytes {
				addBlk(headBlk + 1)
			}
		}
	}
	return blks
}

// PrefetchTimestampForSlices uses a 2 MiB per-slice hybrid threshold: slices
// with <= 2 MiB of overlapping TsBlocks are bulk-coalesced, while larger
// slices prefetch only the first 2 head blocks with lazy fallback.
func (s *ColsQuerySession) PrefetchTimestampForSlices(slices []collections.TextV3SortedSlice) error {
	blocks := s.r.Footer.TsBlocks
	blks := collectSlicePrefetchBlocks(s.r.Footer.RowCount, s.r.Footer.FastBlockRows, blocks, slices, maxSliceBulkPrefetchBytes)
	if len(blks) == 0 {
		return nil
	}
	p, err := prefetchSelectedBlocks(s.r, blocks, blks, 64<<10)
	if err != nil {
		return err
	}
	s.tsPrefetch = p
	return nil
}

// PrefetchSeverityNumberForSlices uses the same 2 MiB per-slice hybrid
// threshold for SeverityNumber blocks.
func (s *ColsQuerySession) PrefetchSeverityNumberForSlices(slices []collections.TextV3SortedSlice) error {
	blocks := s.r.Footer.SevNumBlocks
	blks := collectSlicePrefetchBlocks(s.r.Footer.RowCount, s.r.Footer.FastBlockRows, blocks, slices, maxSliceBulkPrefetchBytes)
	if len(blks) == 0 {
		return nil
	}
	p, err := prefetchSelectedBlocks(s.r, blocks, blks, 32<<10)
	if err != nil {
		return err
	}
	s.sevNumPrefetch = p
	return nil
}

func (s *ColsQuerySession) PrefetchMinute(minDoc, maxDoc uint32, hasMaxDoc bool) error {
	if len(s.r.Footer.MinuteRuns) > 0 {
		return nil
	}
	if len(s.r.Footer.MinuteBlocks) == 0 {
		return s.PrefetchTimestamp(minDoc, maxDoc, hasMaxDoc)
	}
	p, err := prefetchBlocks(s.r, s.r.Footer.MinuteBlocks, s.r.Footer.FastBlockRows, minDoc, maxDoc, hasMaxDoc)
	if err != nil {
		return err
	}
	s.minutePrefetch = p
	return nil
}

func (s *ColsQuerySession) PrefetchSeverityText(minDoc, maxDoc uint32, hasMaxDoc bool) error {
	if len(s.r.Footer.SeverityRuns) > 0 {
		return nil
	}
	baseDoc, flat8, flat16, err := prefetchDictColumnFlat(
		s.r, s.r.Footer.SevTextBlocks, s.r.dictBlockRows(), s.r.Footer.SevTextWidth, s.r.Footer.SevTextCodec,
		minDoc, maxDoc, hasMaxDoc,
	)
	if err != nil {
		return err
	}
	if s.sevTxtFlatU8 != nil {
		putFlatU8(s.sevTxtFlatU8)
	}
	if s.sevTxtFlatU16 != nil {
		putFlatU16(s.sevTxtFlatU16)
	}
	s.sevTxtFlatBase = baseDoc
	s.sevTxtFlatU8 = flat8
	s.sevTxtFlatU16 = flat16
	return nil
}

func (s *ColsQuerySession) PrefetchSeverityNumber(minDoc, maxDoc uint32, hasMaxDoc bool) error {
	p, err := prefetchBlocks(s.r, s.r.Footer.SevNumBlocks, s.r.Footer.FastBlockRows, minDoc, maxDoc, hasMaxDoc)
	if err != nil {
		return err
	}
	s.sevNumPrefetch = p
	return nil
}

func (s *ColsQuerySession) PrefetchScopeName(minDoc, maxDoc uint32, hasMaxDoc bool) error {
	if len(s.r.Footer.ScopeRuns) > 0 {
		return nil
	}
	baseDoc, flat8, flat16, err := prefetchDictColumnFlat(
		s.r, s.r.Footer.ScopeBlocks, s.r.dictBlockRows(), s.r.scopeWidth(), s.r.Footer.ScopeCodec,
		minDoc, maxDoc, hasMaxDoc,
	)
	if err != nil {
		return err
	}
	if s.scopeFlatU8 != nil {
		putFlatU8(s.scopeFlatU8)
	}
	if s.scopeFlatU16 != nil {
		putFlatU16(s.scopeFlatU16)
	}
	s.scopeFlatBase = baseDoc
	s.scopeFlatU8 = flat8
	s.scopeFlatU16 = flat16
	return nil
}
