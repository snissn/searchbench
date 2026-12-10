package main

import (
	"fmt"
	"io"
	"sort"

	"github.com/snissn/gomap/TreeDB/collections"
)

const (
	colsBlockRows   = 4096
	minuteBucketDiv = int64(60_000_000_000)

	colNameTimestamp          = "Timestamp"
	colNameTimestampTime      = "TimestampTime"
	colNameTraceId            = "TraceId"
	colNameSpanId             = "SpanId"
	colNameTraceFlags         = "TraceFlags"
	colNameSeverityText       = "SeverityText"
	colNameSeverityNumber     = "SeverityNumber"
	colNameServiceName        = "ServiceName"
	colNameBody               = "Body"
	colNameResourceSchemaUrl  = "ResourceSchemaUrl"
	colNameResourceAttributes = "ResourceAttributes"
	colNameScopeSchemaUrl     = "ScopeSchemaUrl"
	colNameScopeName          = "ScopeName"
	colNameScopeVersion       = "ScopeVersion"
	colNameScopeAttributes    = "ScopeAttributes"
	colNameLogAttributes      = "LogAttributes"
)

// ServiceRange describes the half-open [MinDoc, MaxDoc) docID range and
// inclusive [MinTs, MaxTs] timestamp bounds for a single ServiceName in a split.
type ServiceRange struct {
	Name   string
	MinDoc uint32
	MaxDoc uint32 // exclusive
	MinTs  int64
	MaxTs  int64
}

func tsToMinute(ts int64) int64 {
	q := ts / minuteBucketDiv
	if ts%minuteBucketDiv < 0 {
		q--
	}
	return q
}

func otelHotSchema(noIndex bool) []collections.ColumnSplitColumnSpec {
	bodyProfile := collections.AutoCodecDensity
	if noIndex {
		bodyProfile = collections.AutoCodecSpeed
	}
	return []collections.ColumnSplitColumnSpec{
		{
			Name:            colNameTimestamp,
			Type:            collections.ColumnSplitInt64,
			BucketDiv:       minuteBucketDiv,
			CodecProfile:    collections.AutoCodecSpeed,
			HasCodecProfile: true,
		},
		{
			Name:              colNameSeverityText,
			Type:              collections.ColumnSplitDictString,
			BuildRLE:          true,
			BoundsUint8Column: colNameSeverityNumber,
			CodecProfile:      collections.AutoCodecSpeed,
			HasCodecProfile:   true,
		},
		{
			Name:            colNameSeverityNumber,
			Type:            collections.ColumnSplitUint8,
			CodecProfile:    collections.AutoCodecSpeed,
			HasCodecProfile: true,
		},
		{
			Name:                 colNameServiceName,
			Type:                 collections.ColumnSplitDictString,
			BuildRLE:             true,
			BuildPartitionRanges: true,
			PartitionKeyColumn:   colNameTimestamp,
			CodecProfile:         collections.AutoCodecSpeed,
			HasCodecProfile:      true,
		},
		{
			Name:            colNameScopeName,
			Type:            collections.ColumnSplitDictString,
			BuildRLE:        true,
			CodecProfile:    collections.AutoCodecSpeed,
			HasCodecProfile: true,
		},
		{
			Name:            colNameBody,
			Type:            collections.ColumnSplitString,
			DisableHexPack:  true,
			CodecProfile:    bodyProfile,
			HasCodecProfile: true,
		},
	}
}

func otelColdSchema() []collections.ColumnSplitColumnSpec {
	return []collections.ColumnSplitColumnSpec{
		{Name: colNameTimestampTime, Type: collections.ColumnSplitInt64, CodecProfile: collections.AutoCodecDensity, HasCodecProfile: true},
		{Name: colNameTraceId, Type: collections.ColumnSplitString, CodecProfile: collections.AutoCodecDensity, HasCodecProfile: true},
		{Name: colNameSpanId, Type: collections.ColumnSplitString, CodecProfile: collections.AutoCodecDensity, HasCodecProfile: true},
		{Name: colNameTraceFlags, Type: collections.ColumnSplitUint8, CodecProfile: collections.AutoCodecDensity, HasCodecProfile: true},
		{Name: colNameResourceSchemaUrl, Type: collections.ColumnSplitDictString, CodecProfile: collections.AutoCodecDensity, HasCodecProfile: true},
		{Name: colNameResourceAttributes, Type: collections.ColumnSplitStringMap, CodecProfile: collections.AutoCodecDensity, HasCodecProfile: true},
		{Name: colNameScopeSchemaUrl, Type: collections.ColumnSplitDictString, CodecProfile: collections.AutoCodecDensity, HasCodecProfile: true},
		{Name: colNameScopeVersion, Type: collections.ColumnSplitDictString, CodecProfile: collections.AutoCodecDensity, HasCodecProfile: true},
		{Name: colNameScopeAttributes, Type: collections.ColumnSplitStringMap, CodecProfile: collections.AutoCodecDensity, HasCodecProfile: true},
		{Name: colNameLogAttributes, Type: collections.ColumnSplitStringMap, CodecProfile: collections.AutoCodecDensity, HasCodecProfile: true},
	}
}

func otelFullSchema(noIndex bool) []collections.ColumnSplitColumnSpec {
	hot := otelHotSchema(noIndex)
	cold := otelColdSchema()
	full := make([]collections.ColumnSplitColumnSpec, 0, len(hot)+len(cold))
	full = append(full, hot...)
	full = append(full, cold...)
	return full
}

func otelColdColumnNames() []string {
	cold := otelColdSchema()
	names := make([]string, len(cold))
	for i, c := range cold {
		names[i] = c.Name
	}
	return names
}

// ColsReader is a thin adapter over TreeDB's native collections.ColumnSplitReader
// exposing SearchBench's OTel pruning, RLE aggregation, and monotonic slice helpers.
type ColsReader struct {
	ra io.ReaderAt
	cs *collections.ColumnSplitReader

	tsColIdx     int
	sevTxtColIdx int
	sevNumColIdx int
	svcColIdx    int
	scopeColIdx  int
	bodyColIdx   int

	rowCount     uint32
	blockRows    uint32
	minTimestamp int64
	maxTimestamp int64
	clustered    bool

	services        []ServiceRange
	serviceMap      map[string]ServiceRange
	tsBlocks        []collections.ColumnSplitBlockMeta
	sevNumBlocks    []collections.ColumnSplitBlockMeta
	bodyBlocks      []collections.ColumnSplitBlockMeta
	sevTextDict     []string
	sevTextBounds   []collections.ColumnSplitUint8Range
	scopeNameDict   []string
	baseMinute      int64
	minuteDocRuns   []collections.TextV3DocRun
	minuteNumBucket int
	severityDocRuns []collections.TextV3DocRun
	scopeDocRuns    []collections.TextV3DocRun
}

func OpenColsReader(ra io.ReaderAt, size int64) (*ColsReader, error) {
	cs, err := collections.OpenColumnSplitReader(ra, size)
	if err != nil {
		return nil, fmt.Errorf("open cols.tcs: %w", err)
	}
	requireCol := func(name string) (int, *collections.ColumnSplitColumnMeta, error) {
		idx, ok := cs.ColumnIndex(name)
		if !ok {
			return -1, nil, fmt.Errorf("cols.tcs missing required column %q", name)
		}
		meta, _ := cs.ColumnMeta(idx)
		return idx, meta, nil
	}
	tsIdx, tsMeta, err := requireCol(colNameTimestamp)
	if err != nil {
		return nil, err
	}
	sevTxtIdx, sevTxtMeta, err := requireCol(colNameSeverityText)
	if err != nil {
		return nil, err
	}
	sevNumIdx, sevNumMeta, err := requireCol(colNameSeverityNumber)
	if err != nil {
		return nil, err
	}
	svcIdx, svcMeta, err := requireCol(colNameServiceName)
	if err != nil {
		return nil, err
	}
	scopeIdx, scopeMeta, err := requireCol(colNameScopeName)
	if err != nil {
		return nil, err
	}
	bodyIdx, bodyMeta, err := requireCol(colNameBody)
	if err != nil {
		return nil, err
	}

	var minTs, maxTs int64
	for i, bm := range tsMeta.Blocks {
		if i == 0 || bm.MinInt64 < minTs {
			minTs = bm.MinInt64
		}
		if i == 0 || bm.MaxInt64 > maxTs {
			maxTs = bm.MaxInt64
		}
	}

	services := make([]ServiceRange, 0, len(svcMeta.PartitionRanges))
	smap := make(map[string]ServiceRange, len(svcMeta.PartitionRanges))
	for _, pr := range svcMeta.PartitionRanges {
		sr := ServiceRange{
			Name:   pr.Value,
			MinDoc: pr.MinDoc,
			MaxDoc: pr.MaxDoc + 1, // ColumnSplitPartitionRange.MaxDoc is inclusive; ServiceRange.MaxDoc is exclusive.
			MinTs:  pr.MinKey,
			MaxTs:  pr.MaxKey,
		}
		if !pr.HasKeyBounds {
			sr.MinTs = minTs
			sr.MaxTs = maxTs
		}
		services = append(services, sr)
		smap[sr.Name] = sr
	}
	sort.Slice(services, func(i, j int) bool {
		if services[i].MinDoc != services[j].MinDoc {
			return services[i].MinDoc < services[j].MinDoc
		}
		return services[i].MaxDoc < services[j].MaxDoc
	})

	minRuns, minBuckets, baseMin, _ := cs.RLERuns(colNameTimestamp)
	sevRuns, _, _, _ := cs.RLERuns(colNameSeverityText)
	scopeRuns, _, _, _ := cs.RLERuns(colNameScopeName)

	return &ColsReader{
		ra:              ra,
		cs:              cs,
		tsColIdx:        tsIdx,
		sevTxtColIdx:    sevTxtIdx,
		sevNumColIdx:    sevNumIdx,
		svcColIdx:       svcIdx,
		scopeColIdx:     scopeIdx,
		bodyColIdx:      bodyIdx,
		rowCount:        cs.RowCount(),
		blockRows:       uint32(cs.BlockRows()),
		minTimestamp:    minTs,
		maxTimestamp:    maxTs,
		clustered:       true,
		services:        services,
		serviceMap:      smap,
		tsBlocks:        tsMeta.Blocks,
		sevNumBlocks:    sevNumMeta.Blocks,
		bodyBlocks:      bodyMeta.Blocks,
		sevTextDict:     sevTxtMeta.Dict,
		sevTextBounds:   sevTxtMeta.DictUint8Bounds,
		scopeNameDict:   scopeMeta.Dict,
		baseMinute:      baseMin,
		minuteDocRuns:   minRuns,
		minuteNumBucket: minBuckets,
		severityDocRuns: sevRuns,
		scopeDocRuns:    scopeRuns,
	}, nil
}

func (r *ColsReader) ServiceRange(name string) (ServiceRange, bool) {
	sr, ok := r.serviceMap[name]
	return sr, ok
}

func (r *ColsReader) ServiceName(docID uint32) string {
	svcs := r.services
	idx := sort.Search(len(svcs), func(i int) bool {
		return svcs[i].MaxDoc > docID
	})
	if idx < len(svcs) && docID >= svcs[idx].MinDoc && docID < svcs[idx].MaxDoc {
		return svcs[idx].Name
	}
	return ""
}

// tsBlockMatch classifies a Timestamp block against [minTs, maxTs] using only
// ColumnSplit footer zone maps (0 ReadAt calls):
//
//	-1: no doc in blkIdx can satisfy [minTs, maxTs]
//	+1: every doc in blkIdx satisfies [minTs, maxTs]
//	 0: blkIdx partially overlaps and per-doc Timestamp check is needed.
func (r *ColsReader) tsBlockMatch(blkIdx int, hasMinTs bool, minTs int64, hasMaxTs bool, maxTs int64) int {
	if !hasMinTs && !hasMaxTs {
		return 1
	}
	if blkIdx < 0 || blkIdx >= len(r.tsBlocks) {
		return 0
	}
	blk := r.tsBlocks[blkIdx]
	if (hasMinTs && blk.MaxInt64 < minTs) || (hasMaxTs && blk.MinInt64 > maxTs) {
		return -1
	}
	if (!hasMinTs || blk.MinInt64 >= minTs) && (!hasMaxTs || blk.MaxInt64 <= maxTs) {
		return 1
	}
	return 0
}

// tightenRangeByTsBlocks narrows [minDoc, maxDoc) to only Timestamp blocks
// overlapping [minTs, maxTs] using ColumnSplit footer zone maps (0 ReadAt calls).
func (r *ColsReader) tightenRangeByTsBlocks(minDoc, maxDoc uint32, hasMinTs bool, minTs int64, hasMaxTs bool, maxTs int64) (newMin, newMax uint32, firstBlkMaxTs int64, hasFirstMax bool, ok bool) {
	if maxDoc <= minDoc {
		return 0, 0, 0, false, false
	}
	if (!hasMinTs && !hasMaxTs) || len(r.tsBlocks) == 0 || r.blockRows == 0 {
		return minDoc, maxDoc, 0, false, true
	}
	if r.cs != nil {
		lo, hi, matched, err := r.cs.TightenDocRangeInt64(colNameTimestamp, minDoc, maxDoc, minTs, maxTs, hasMinTs, hasMaxTs)
		if err != nil || !matched || hi <= lo {
			return 0, 0, 0, false, false
		}
		ovFirst := int(lo / r.blockRows)
		if ovFirst >= len(r.tsBlocks) {
			return 0, 0, 0, false, false
		}
		return lo, hi, r.tsBlocks[ovFirst].MaxInt64, true, true
	}
	// Fallback for synthetic unit tests constructing ColsReader without a backing ColumnSplitReader.
	blkSize := r.blockRows
	firstBlk := int(minDoc / blkSize)
	lastDoc := maxDoc - 1
	if r.rowCount > 0 && lastDoc >= r.rowCount {
		lastDoc = r.rowCount - 1
	}
	lastBlk := int(lastDoc / blkSize)
	if firstBlk >= len(r.tsBlocks) {
		return 0, 0, 0, false, false
	}
	if lastBlk >= len(r.tsBlocks) {
		lastBlk = len(r.tsBlocks) - 1
	}
	ovFirst, ovLast := -1, -1
	for b := firstBlk; b <= lastBlk; b++ {
		if r.tsBlockMatch(b, hasMinTs, minTs, hasMaxTs, maxTs) >= 0 {
			if ovFirst == -1 {
				ovFirst = b
			}
			ovLast = b
		}
	}
	if ovFirst == -1 {
		return 0, 0, 0, false, false
	}
	newMin = minDoc
	if start := uint32(ovFirst) * blkSize; start > newMin {
		newMin = start
	}
	newMax = maxDoc
	if end := uint32(ovLast+1) * blkSize; end < newMax {
		newMax = end
	}
	if newMax <= newMin {
		return 0, 0, 0, false, false
	}
	return newMin, newMax, r.tsBlocks[ovFirst].MaxInt64, true, true
}

func (r *ColsReader) hasSevNumBounds() bool {
	return len(r.sevTextDict) > 0 && len(r.sevTextBounds) == len(r.sevTextDict)
}

// tightenRangeBySeverity narrows [minDoc, maxDoc) using ColumnSplit's footer
// SeverityText RLE runs and companion DictUint8Bounds (0 ReadAt calls).
func (r *ColsReader) tightenRangeBySeverity(minDoc, maxDoc uint32, minSev uint8) (newMin, newMax uint32, exactAll, needNumBlocks, ok bool) {
	if maxDoc <= minDoc {
		return 0, 0, true, false, false
	}
	if minSev == 0 {
		return minDoc, maxDoc, true, false, true
	}
	if !r.hasSevNumBounds() {
		return minDoc, maxDoc, false, true, true
	}
	bounds := r.sevTextBounds
	runs := r.severityDocRuns
	if len(runs) == 0 {
		anyPossible := false
		allExact := true
		for _, ub := range bounds {
			if !ub.Valid {
				anyPossible = true
				allExact = false
				continue
			}
			if ub.Max >= minSev {
				anyPossible = true
			}
			if ub.Min < minSev {
				allExact = false
			}
		}
		if !anyPossible {
			return 0, 0, true, false, false
		}
		if allExact {
			return minDoc, maxDoc, true, false, true
		}
		return minDoc, maxDoc, false, true, true
	}

	firstRun := 0
	if len(runs) > 1 && minDoc > 0 {
		firstRun = sort.Search(len(runs), func(i int) bool {
			return runs[i].EndDoc > minDoc
		})
	}
	foundMatch := false
	sawRejectedAfterMatch := false
	hasInteriorRejected := false
	for i := firstRun; i < len(runs); i++ {
		var rStart uint32
		if i > 0 {
			rStart = runs[i-1].EndDoc
		}
		if rStart >= maxDoc {
			break
		}
		if rStart < minDoc {
			rStart = minDoc
		}
		rEnd := runs[i].EndDoc
		if rEnd > maxDoc {
			rEnd = maxDoc
		}
		if rEnd <= rStart {
			continue
		}
		id := int(runs[i].Bucket)
		if id >= len(bounds) || !bounds[id].Valid {
			if !foundMatch {
				foundMatch = true
				newMin = rStart
			} else if sawRejectedAfterMatch {
				hasInteriorRejected = true
			}
			newMax = rEnd
			needNumBlocks = true
			continue
		}
		if bounds[id].Max < minSev {
			if foundMatch {
				sawRejectedAfterMatch = true
			}
			continue
		}
		if !foundMatch {
			foundMatch = true
			newMin = rStart
		} else if sawRejectedAfterMatch {
			hasInteriorRejected = true
		}
		newMax = rEnd
		if bounds[id].Min < minSev {
			needNumBlocks = true
		}
	}
	if !foundMatch {
		return 0, 0, true, false, false
	}
	exactAll = !hasInteriorRejected && !needNumBlocks
	return newMin, newMax, exactAll, needNumBlocks, true
}

// BuildMonotonicSlices constructs contiguous docID slices for Timestamp DESC
// top-K queries using only ColumnSplit footer metadata (0 ReadAt calls).
func (r *ColsReader) BuildMonotonicSlices(service string, hasMinTs bool, minTs int64, hasMaxTs bool, maxTs int64, minSeverity uint8) ([]collections.TextV3SortedSlice, bool, bool) {
	hasSevStats := minSeverity > 0 && r.hasSevNumBounds()
	bounds := r.sevTextBounds
	allSevExact := minSeverity == 0
	if hasSevStats {
		anySevPossible := false
		allSevExact = true
		for _, ub := range bounds {
			if !ub.Valid {
				anySevPossible = true
				allSevExact = false
				continue
			}
			if ub.Max >= minSeverity {
				anySevPossible = true
			}
			if ub.Min < minSeverity {
				allSevExact = false
			}
		}
		if !anySevPossible {
			return nil, true, true
		}
	}

	var candidates []ServiceRange
	if service != "" {
		sr, ok := r.ServiceRange(service)
		if !ok {
			return nil, true, true
		}
		candidates = []ServiceRange{sr}
	} else {
		candidates = r.services
	}

	if !r.clustered {
		slices := make([]collections.TextV3SortedSlice, 0, len(candidates))
		for _, sr := range candidates {
			if (hasMinTs && sr.MaxTs < minTs) || (hasMaxTs && sr.MinTs > maxTs) {
				continue
			}
			minDoc, maxDoc := sr.MinDoc, sr.MaxDoc
			maxScore := sr.MaxTs
			if hasMinTs || hasMaxTs {
				newMin, newMax, firstMaxTs, hasFirstMax, ok := r.tightenRangeByTsBlocks(minDoc, maxDoc, hasMinTs, minTs, hasMaxTs, maxTs)
				if !ok {
					continue
				}
				minDoc, maxDoc = newMin, newMax
				if hasFirstMax && firstMaxTs < maxScore {
					maxScore = firstMaxTs
				}
			}
			if hasMaxTs && maxScore > maxTs {
				maxScore = maxTs
			}
			slices = append(slices, collections.TextV3SortedSlice{
				MinDoc:      minDoc,
				MaxDoc:      maxDoc,
				MaxScore:    maxScore,
				HasMaxScore: true,
			})
		}
		return slices, true, allSevExact
	}

	minRuns := r.minuteDocRuns
	sevRuns := r.severityDocRuns
	scopeRuns := r.scopeDocRuns
	baseMin := r.baseMinute
	hasExactSubRuns := len(sevRuns) > 0 && len(scopeRuns) > 0
	canFilterSevRuns := hasSevStats && len(sevRuns) > 0
	blkRows := r.blockRows
	tsBlocks := r.tsBlocks
	sevExactSatisfied := allSevExact || (canFilterSevRuns && len(minRuns) > 0)

	slices := make([]collections.TextV3SortedSlice, 0, len(candidates)*4)
	for _, sr := range candidates {
		if (hasMinTs && sr.MaxTs < minTs) || (hasMaxTs && sr.MinTs > maxTs) {
			continue
		}
		if len(minRuns) == 0 {
			maxScore := sr.MaxTs
			if hasMaxTs && maxScore > maxTs {
				maxScore = maxTs
			}
			if !allSevExact {
				sevExactSatisfied = false
			}
			slices = append(slices, collections.TextV3SortedSlice{
				MinDoc:      sr.MinDoc,
				MaxDoc:      sr.MaxDoc,
				MaxScore:    maxScore,
				HasMaxScore: true,
			})
			continue
		}

		mi := sort.Search(len(minRuns), func(i int) bool {
			return minRuns[i].EndDoc > sr.MinDoc
		})
		var si, sci int
		if hasExactSubRuns || canFilterSevRuns {
			si = sort.Search(len(sevRuns), func(i int) bool {
				return sevRuns[i].EndDoc > sr.MinDoc
			})
		}
		if hasExactSubRuns {
			sci = sort.Search(len(scopeRuns), func(i int) bool {
				return scopeRuns[i].EndDoc > sr.MinDoc
			})
		}

		for ; mi < len(minRuns); mi++ {
			var mStart uint32
			if mi > 0 {
				mStart = minRuns[mi-1].EndDoc
			}
			if mStart >= sr.MaxDoc {
				break
			}
			if mStart < sr.MinDoc {
				mStart = sr.MinDoc
			}
			mEnd := minRuns[mi].EndDoc
			if mEnd > sr.MaxDoc {
				mEnd = sr.MaxDoc
			}
			if mEnd <= mStart {
				continue
			}

			mEpoch := baseMin + int64(minRuns[mi].Bucket)
			minuteMinTs := mEpoch * minuteBucketDiv
			minuteMaxTs := (mEpoch+1)*minuteBucketDiv - 1
			if (hasMinTs && minuteMaxTs < minTs) || (hasMaxTs && minuteMinTs > maxTs) {
				continue
			}

			mMaxScore := sr.MaxTs
			if minuteMaxTs < mMaxScore {
				mMaxScore = minuteMaxTs
			}
			if hasMaxTs && maxTs < mMaxScore {
				mMaxScore = maxTs
			}

			if !hasExactSubRuns {
				if canFilterSevRuns {
					for si < len(sevRuns) && sevRuns[si].EndDoc <= mStart {
						si++
					}
					cur := mStart
					for cur < mEnd && si < len(sevRuns) {
						nextEnd := min(mEnd, sevRuns[si].EndDoc)
						sevID := int(sevRuns[si].Bucket)
						if sevID < len(bounds) && bounds[sevID].Valid && bounds[sevID].Max < minSeverity {
							cur = nextEnd
							if sevRuns[si].EndDoc <= cur {
								si++
							}
							continue
						}
						if nextEnd > cur {
							if sevID >= len(bounds) || !bounds[sevID].Valid || bounds[sevID].Min < minSeverity {
								sevExactSatisfied = false
							}
							slices = append(slices, collections.TextV3SortedSlice{
								MinDoc:      cur,
								MaxDoc:      nextEnd,
								MaxScore:    mMaxScore,
								HasMaxScore: true,
							})
						}
						cur = nextEnd
						if sevRuns[si].EndDoc <= cur {
							si++
						}
					}
					continue
				}
				if !allSevExact {
					sevExactSatisfied = false
				}
				slices = append(slices, collections.TextV3SortedSlice{
					MinDoc:      mStart,
					MaxDoc:      mEnd,
					MaxScore:    mMaxScore,
					HasMaxScore: true,
				})
				continue
			}

			for si < len(sevRuns) && sevRuns[si].EndDoc <= mStart {
				si++
			}
			for sci < len(scopeRuns) && scopeRuns[sci].EndDoc <= mStart {
				sci++
			}

			cur := mStart
			for cur < mEnd && si < len(sevRuns) && sci < len(scopeRuns) {
				sevID := int(sevRuns[si].Bucket)
				if canFilterSevRuns && sevID < len(bounds) && bounds[sevID].Valid && bounds[sevID].Max < minSeverity {
					skipEnd := min(mEnd, sevRuns[si].EndDoc)
					cur = skipEnd
					if sevRuns[si].EndDoc <= cur {
						si++
					}
					for sci < len(scopeRuns) && scopeRuns[sci].EndDoc <= cur {
						sci++
					}
					continue
				}
				nextEnd := min(mEnd, min(sevRuns[si].EndDoc, scopeRuns[sci].EndDoc))
				if nextEnd > cur {
					if minSeverity > 0 && (!canFilterSevRuns || sevID >= len(bounds) || !bounds[sevID].Valid || bounds[sevID].Min < minSeverity) {
						sevExactSatisfied = false
					}
					sMax := mMaxScore
					if blkRows > 0 && len(tsBlocks) > 0 {
						blk := int(cur / blkRows)
						if blk < len(tsBlocks) && tsBlocks[blk].MaxInt64 < sMax {
							sMax = tsBlocks[blk].MaxInt64
						}
					}
					slices = append(slices, collections.TextV3SortedSlice{
						MinDoc:      cur,
						MaxDoc:      nextEnd,
						MaxScore:    sMax,
						HasMaxScore: true,
					})
				}
				cur = nextEnd
				if si < len(sevRuns) && sevRuns[si].EndDoc <= cur {
					si++
				}
				if sci < len(scopeRuns) && scopeRuns[sci].EndDoc <= cur {
					sci++
				}
			}
		}
	}
	return slices, hasExactSubRuns && len(minRuns) > 0, sevExactSatisfied
}

func resolveDocRun(runs []collections.TextV3DocRun, docID uint32, cursor *int) (uint32, bool) {
	if len(runs) == 1 {
		if docID >= runs[0].EndDoc {
			return 0, false
		}
		return runs[0].Bucket, true
	}
	cur := *cursor
	if cur < len(runs) && (cur == 0 || docID >= runs[cur-1].EndDoc) {
		for cur < len(runs) && docID >= runs[cur].EndDoc {
			cur++
		}
		if cur < len(runs) {
			*cursor = cur
			return runs[cur].Bucket, true
		}
		return 0, false
	}
	idx := sort.Search(len(runs), func(i int) bool {
		return runs[i].EndDoc > docID
	})
	if idx >= len(runs) {
		return 0, false
	}
	*cursor = idx
	return runs[idx].Bucket, true
}

// ColsQuerySession is a thin per-query wrapper around collections.ColumnSplitSession.
type ColsQuerySession struct {
	r               *ColsReader
	cs              *collections.ColumnSplitSession
	minuteRunCursor int
	sevRunCursor    int
	scopeRunCursor  int
	err             error
}

func (r *ColsReader) NewQuerySession() *ColsQuerySession {
	var cs *collections.ColumnSplitSession
	if r != nil && r.cs != nil {
		cs = r.cs.NewSession()
	}
	return &ColsQuerySession{r: r, cs: cs}
}

func (s *ColsQuerySession) Close() {
	if s != nil && s.cs != nil {
		s.cs.Reset()
	}
}

func (s *ColsQuerySession) Err() error { return s.err }

func (s *ColsQuerySession) Timestamp(docID uint32) (int64, bool) {
	if s.err != nil {
		return 0, false
	}
	v, err := s.cs.Int64At(s.r.tsColIdx, docID)
	if err != nil {
		s.err = err
		return 0, false
	}
	return v, true
}

func (s *ColsQuerySession) MinuteBucket(docID uint32) (uint32, bool) {
	if s.err != nil {
		return 0, false
	}
	if runs := s.r.minuteDocRuns; len(runs) > 0 {
		off, ok := resolveDocRun(runs, docID, &s.minuteRunCursor)
		if !ok {
			return 0, false
		}
		return uint32(s.r.baseMinute + int64(off)), true
	}
	ts, ok := s.Timestamp(docID)
	if !ok {
		return 0, false
	}
	return uint32(tsToMinute(ts)), true
}

func (s *ColsQuerySession) SeverityTextID(docID uint32) (uint32, bool) {
	if s.err != nil {
		return 0, false
	}
	if runs := s.r.severityDocRuns; len(runs) > 0 {
		return resolveDocRun(runs, docID, &s.sevRunCursor)
	}
	id, err := s.cs.DictIDAt(s.r.sevTxtColIdx, docID)
	if err != nil {
		s.err = err
		return 0, false
	}
	return id, true
}

func (s *ColsQuerySession) SeverityNumber(docID uint32) (uint8, bool) {
	if s.err != nil {
		return 0, false
	}
	v, err := s.cs.Uint8At(s.r.sevNumColIdx, docID)
	if err != nil {
		s.err = err
		return 0, false
	}
	return v, true
}

func (s *ColsQuerySession) ScopeNameID(docID uint32) (uint32, bool) {
	if s.err != nil {
		return 0, false
	}
	if runs := s.r.scopeDocRuns; len(runs) > 0 {
		return resolveDocRun(runs, docID, &s.scopeRunCursor)
	}
	id, err := s.cs.DictIDAt(s.r.scopeColIdx, docID)
	if err != nil {
		s.err = err
		return 0, false
	}
	return id, true
}

func (s *ColsQuerySession) Body(docID uint32) (string, error) {
	if s.err != nil {
		return "", s.err
	}
	v, err := s.cs.StringAt(s.r.bodyColIdx, docID)
	if err != nil {
		s.err = err
		return "", err
	}
	return v, nil
}
