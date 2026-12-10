package main

import (
	"sort"
	"sync"

	"github.com/snissn/gomap/TreeDB/collections"
)

const maxSliceBulkPrefetchBytes = 2 << 20 // 2 MiB hybrid threshold per slice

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

func blockRangeIndices(rowCount, blkSize uint32, numBlocks int, minDoc, maxDoc uint32, hasMaxDoc bool) []int {
	if rowCount == 0 || blkSize == 0 || numBlocks == 0 {
		return nil
	}
	firstBlk := int(minDoc / blkSize)
	lastDoc := rowCount - 1
	if hasMaxDoc {
		if maxDoc <= minDoc {
			return nil
		}
		if maxDoc-1 < lastDoc {
			lastDoc = maxDoc - 1
		}
	}
	lastBlk := int(lastDoc / blkSize)
	if firstBlk >= numBlocks {
		return nil
	}
	if lastBlk >= numBlocks {
		lastBlk = numBlocks - 1
	}
	if firstBlk > lastBlk {
		return nil
	}
	out := make([]int, lastBlk-firstBlk+1)
	for i := range out {
		out[i] = firstBlk + i
	}
	return out
}

// collectSlicePrefetchBlocks selects blocks to prefetch for each sorted slice
// (newest rows at MinDoc in Timestamp DESC order):
//   - If the slice's contiguous block span is <= maxSliceBulkBytes, all
//     overlapping blocks [headBlk..lastBlk] are included so selective queries
//     coalesce into 1 Range GET with zero lazy fallback.
//   - Otherwise, only the first 2 overlapping blocks (headBlk, headBlk+1) are
//     prefetched to cap origin bytes on huge S3 splits.
func collectSlicePrefetchBlocks(rowCount, blkSize uint32, blocks []collections.ColumnSplitBlockMeta, slices []collections.TextV3SortedSlice, maxSliceBulkBytes int64) []int {
	numBlocks := len(blocks)
	if blkSize == 0 || numBlocks == 0 || rowCount == 0 || len(slices) == 0 {
		return nil
	}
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
	maxSplitBytes := maxSliceBulkBytes * 2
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
		spanBytes := int64(blocks[lastBlk].Offset) + int64(blocks[lastBlk].Length) - int64(blocks[headBlk].Offset)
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

func (s *ColsQuerySession) PrefetchTimestamp(minDoc, maxDoc uint32, hasMaxDoc bool) error {
	blks := blockRangeIndices(s.r.rowCount, s.r.blockRows, len(s.r.tsBlocks), minDoc, maxDoc, hasMaxDoc)
	return s.cs.PrefetchColumnBlocks(colNameTimestamp, blks)
}

func (s *ColsQuerySession) PrefetchTimestampForSlices(slices []collections.TextV3SortedSlice) error {
	blks := collectSlicePrefetchBlocks(s.r.rowCount, s.r.blockRows, s.r.tsBlocks, slices, maxSliceBulkPrefetchBytes)
	return s.cs.PrefetchColumnBlocks(colNameTimestamp, blks)
}

func (s *ColsQuerySession) PrefetchSeverityNumber(minDoc, maxDoc uint32, hasMaxDoc bool) error {
	blks := blockRangeIndices(s.r.rowCount, s.r.blockRows, len(s.r.sevNumBlocks), minDoc, maxDoc, hasMaxDoc)
	return s.cs.PrefetchColumnBlocks(colNameSeverityNumber, blks)
}

func (s *ColsQuerySession) PrefetchSeverityNumberForSlices(slices []collections.TextV3SortedSlice) error {
	blks := collectSlicePrefetchBlocks(s.r.rowCount, s.r.blockRows, s.r.sevNumBlocks, slices, maxSliceBulkPrefetchBytes)
	return s.cs.PrefetchColumnBlocks(colNameSeverityNumber, blks)
}

func (s *ColsQuerySession) PrefetchMinute(minDoc, maxDoc uint32, hasMaxDoc bool) error {
	if len(s.r.minuteDocRuns) > 0 {
		return nil
	}
	return s.PrefetchTimestamp(minDoc, maxDoc, hasMaxDoc)
}

func (s *ColsQuerySession) PrefetchSeverityText(minDoc, maxDoc uint32, hasMaxDoc bool) error {
	if len(s.r.severityDocRuns) > 0 {
		return nil
	}
	blks := blockRangeIndices(s.r.rowCount, s.r.blockRows, s.r.cs.NumBlocks(), minDoc, maxDoc, hasMaxDoc)
	return s.cs.PrefetchColumnBlocks(colNameSeverityText, blks)
}

func (s *ColsQuerySession) PrefetchScopeName(minDoc, maxDoc uint32, hasMaxDoc bool) error {
	if len(s.r.scopeDocRuns) > 0 {
		return nil
	}
	blks := blockRangeIndices(s.r.rowCount, s.r.blockRows, s.r.cs.NumBlocks(), minDoc, maxDoc, hasMaxDoc)
	return s.cs.PrefetchColumnBlocks(colNameScopeName, blks)
}
