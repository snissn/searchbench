package main

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/objstore"
)

type ExprSpec struct {
	Op       string      `json:"op"`
	Term     string      `json:"term,omitempty"`
	Terms    []string    `json:"terms,omitempty"`
	Slop     int         `json:"slop,omitempty"`
	MinMatch int         `json:"min_match,omitempty"`
	Pattern  string      `json:"pattern,omitempty"`
	Children []*ExprSpec `json:"children,omitempty"`
	Include  *ExprSpec   `json:"include,omitempty"`
	Exclude  *ExprSpec   `json:"exclude,omitempty"`
}

type QuerySpec struct {
	Task        string    `json:"task"` // "count", "group_by", "recent"
	Expr        *ExprSpec `json:"expr,omitempty"`
	Service     string    `json:"service,omitempty"`
	MinTs       string    `json:"min_ts,omitempty"`
	MaxTs       string    `json:"max_ts,omitempty"`
	MinSeverity int       `json:"min_severity,omitempty"`
	GroupBy     []string  `json:"group_by,omitempty"`
	OrderBy     string    `json:"order_by,omitempty"` // "cnt_desc", "key_asc", "ts_desc", ""
	Limit       int       `json:"limit,omitempty"`
}

type QueryResult struct {
	Task   string        `json:"task"`
	Count  uint64        `json:"count,omitempty"`
	Groups []GroupBucket `json:"groups,omitempty"`
	Rows   []RecentRow   `json:"rows,omitempty"`
	Stats  QueryIOStats  `json:"io_stats"`
}

type GroupBucket struct {
	Key   string `json:"key"`
	Count uint64 `json:"count"`
}

type RecentRow struct {
	Timestamp    string `json:"Timestamp"`
	ServiceName  string `json:"ServiceName"`
	SeverityText string `json:"SeverityText"`
	Body         string `json:"Body"`
}

type QueryIOStats struct {
	RangeCalls      int64 `json:"range_calls"`
	OriginBytesRead int64 `json:"origin_bytes_read"`
	SplitsScanned   int   `json:"splits_scanned"`
	SplitsTotal     int   `json:"splits_total"`
}

func compileExpr(spec *ExprSpec) (collections.TextV3Expr, error) {
	if spec == nil {
		return collections.TextV3MatchAll(), nil
	}
	switch strings.ToLower(spec.Op) {
	case "", "match_all":
		return collections.TextV3MatchAll(), nil
	case "term":
		return collections.TextV3Term(spec.Term), nil
	case "and":
		children, err := compileChildren(spec)
		if err != nil {
			return nil, err
		}
		return collections.TextV3And(children...), nil
	case "or":
		children, err := compileChildren(spec)
		if err != nil {
			return nil, err
		}
		return collections.TextV3Or(children...), nil
	case "not":
		inc, err := compileExpr(spec.Include)
		if err != nil {
			return nil, err
		}
		exc, err := compileExpr(spec.Exclude)
		if err != nil {
			return nil, err
		}
		return collections.TextV3Not(inc, exc), nil
	case "min_match":
		children, err := compileChildren(spec)
		if err != nil {
			return nil, err
		}
		return collections.TextV3MinMatch(spec.MinMatch, children...), nil
	case "phrase":
		return collections.TextV3Phrase(spec.Terms, spec.Slop), nil
	case "prefix":
		p := spec.Pattern
		if p == "" {
			p = spec.Term
		}
		return collections.TextV3Prefix(p), nil
	case "regexp":
		p := spec.Pattern
		if p == "" {
			p = spec.Term
		}
		return collections.TextV3Regexp(p), nil
	case "suffix":
		p := spec.Pattern
		if p == "" {
			p = spec.Term
		}
		return collections.TextV3Suffix(p), nil
	case "infix":
		p := spec.Pattern
		if p == "" {
			p = spec.Term
		}
		return collections.TextV3Infix(p), nil
	default:
		return nil, fmt.Errorf("unsupported expr op %q", spec.Op)
	}
}

func compileChildren(spec *ExprSpec) ([]collections.TextV3Expr, error) {
	if len(spec.Children) > 0 {
		out := make([]collections.TextV3Expr, len(spec.Children))
		for i, c := range spec.Children {
			e, err := compileExpr(c)
			if err != nil {
				return nil, err
			}
			out[i] = e
		}
		return out, nil
	}
	if len(spec.Terms) > 0 {
		out := make([]collections.TextV3Expr, len(spec.Terms))
		for i, t := range spec.Terms {
			out[i] = collections.TextV3Term(t)
		}
		return out, nil
	}
	return nil, fmt.Errorf("expr op %q requires children or terms", spec.Op)
}

func parseUTCTimeNano(s string) (int64, error) {
	s = strings.TrimSpace(s)
	for _, layout := range []string{
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
		time.RFC3339Nano,
		time.RFC3339,
	} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC().UnixNano(), nil
		}
	}
	return 0, fmt.Errorf("invalid timestamp %q", s)
}

func formatUTCTimeNano(ns int64) string {
	return time.Unix(0, ns).UTC().Format("2006-01-02 15:04:05.999999999")
}

func (s *Server) executeQuery(ctx context.Context, q *QuerySpec) (*QueryResult, error) {
	expr, err := compileExpr(q.Expr)
	if err != nil {
		return nil, err
	}

	var (
		hasMinTs bool
		minTs    int64
		hasMaxTs bool
		maxTs    int64
	)
	if q.MinTs != "" {
		minTs, err = parseUTCTimeNano(q.MinTs)
		if err != nil {
			return nil, err
		}
		hasMinTs = true
	}
	if q.MaxTs != "" {
		maxTs, err = parseUTCTimeNano(q.MaxTs)
		if err != nil {
			return nil, err
		}
		hasMaxTs = true
	}

	sf := objstore.SplitFilter{
		HasMinTimestamp: hasMinTs,
		MinTimestamp:    minTs,
		HasMaxTimestamp: hasMaxTs,
		MaxTimestamp:    maxTs,
	}
	if q.Service != "" {
		sf.Services = []string{q.Service}
	}

	beforeStats := s.splitSet.Stats()
	pruned := s.splitSet.PruneSplits(sf)

	res := &QueryResult{
		Task: q.Task,
	}

	if s.noIndex {
		err = s.execNoIndex(ctx, pruned, q, hasMinTs, minTs, hasMaxTs, maxTs, res)
	} else {
		switch q.Task {
		case "count":
			err = s.execCount(ctx, pruned, expr, q, hasMinTs, minTs, hasMaxTs, maxTs, res)
		case "group_by":
			err = s.execGroupBy(ctx, pruned, expr, q, hasMinTs, minTs, hasMaxTs, maxTs, res)
		case "recent":
			err = s.execRecent(ctx, pruned, expr, q, hasMinTs, minTs, hasMaxTs, maxTs, res)
		default:
			return nil, fmt.Errorf("unsupported task %q", q.Task)
		}
	}
	if err != nil {
		return nil, err
	}

	afterStats := s.splitSet.Stats()
	res.Stats = QueryIOStats{
		RangeCalls:      afterStats.RangeCalls - beforeStats.RangeCalls,
		OriginBytesRead: afterStats.OriginBytesRead - beforeStats.OriginBytesRead,
		SplitsScanned:   len(pruned),
		SplitsTotal:     len(s.splitSet.Splits()),
	}
	return res, nil
}

func buildSplitExecOpts(
	cols *ColsReader,
	sess *ColsQuerySession,
	q *QuerySpec,
	hasMinTs bool, minTs int64,
	hasMaxTs bool, maxTs int64,
) (collections.TextV3ExecOptions, bool) {
	var opts collections.TextV3ExecOptions
	rangeMinTs := cols.Footer.MinTimestamp
	rangeMaxTs := cols.Footer.MaxTimestamp

	if q.Service != "" {
		sr, ok := cols.ServiceRange(q.Service)
		if !ok {
			return opts, false
		}
		if hasMinTs && sr.MaxTs < minTs {
			return opts, false
		}
		if hasMaxTs && sr.MinTs > maxTs {
			return opts, false
		}
		opts.MinDoc = sr.MinDoc
		opts.MaxDoc = sr.MaxDoc
		opts.HasMaxDoc = true
		rangeMinTs = sr.MinTs
		rangeMaxTs = sr.MaxTs
	}

	if (hasMinTs || hasMaxTs) && cols.Footer.RowCount > 0 && len(cols.Footer.TsBlocks) > 0 {
		curMin := opts.MinDoc
		curMax := cols.Footer.RowCount
		if opts.HasMaxDoc {
			curMax = opts.MaxDoc
		}
		newMin, newMax, _, _, ok := cols.tightenRangeByTsBlocks(curMin, curMax, hasMinTs, minTs, hasMaxTs, maxTs)
		if !ok {
			return opts, false
		}
		if newMin > 0 || newMax < cols.Footer.RowCount || opts.HasMaxDoc {
			opts.MinDoc = newMin
			opts.MaxDoc = newMax
			opts.HasMaxDoc = true
		}
	}

	needTsCheck := (hasMinTs && rangeMinTs < minTs) || (hasMaxTs && rangeMaxTs > maxTs)
	needSevCheck := q.MinSeverity > 0
	if needSevCheck && cols.Footer.RowCount > 0 {
		curMin := opts.MinDoc
		curMax := cols.Footer.RowCount
		if opts.HasMaxDoc {
			curMax = opts.MaxDoc
		}
		newMin, newMax, exactAll, _, sevOK := cols.tightenRangeBySeverity(curMin, curMax, uint8(q.MinSeverity))
		if !sevOK {
			return opts, false
		}
		if newMin > 0 || newMax < cols.Footer.RowCount || opts.HasMaxDoc {
			opts.MinDoc = newMin
			opts.MaxDoc = newMax
			opts.HasMaxDoc = true
		}
		if exactAll {
			needSevCheck = false
		}
	}
	fastBlkRows := cols.Footer.FastBlockRows

	if needTsCheck || needSevCheck {
		minSev := uint8(q.MinSeverity)
		useSevRuns := needSevCheck && cols.hasSevNumBounds() && len(cols.Footer.SeverityRuns) > 0
		sevMinNum := cols.Footer.SevTextMinNum
		sevMaxNum := cols.Footer.SevTextMaxNum
		checkSev := func(docID uint32) bool {
			if useSevRuns {
				sevTextID, ok := sess.SeverityTextID(docID)
				if !ok {
					return false
				}
				if int(sevTextID) < len(sevMaxNum) {
					if sevMaxNum[sevTextID] < minSev {
						return false
					}
					if sevMinNum[sevTextID] >= minSev {
						return true
					}
				}
			}
			sev, ok := sess.SeverityNumber(docID)
			return ok && sev >= minSev
		}
		opts.Filter = func(docID uint32) bool {
			if needTsCheck && fastBlkRows > 0 && len(cols.Footer.TsBlocks) > 0 {
				m := cols.tsBlockMatch(int(docID/fastBlkRows), hasMinTs, minTs, hasMaxTs, maxTs)
				if m < 0 {
					return false
				}
				if needSevCheck && !checkSev(docID) {
					return false
				}
				if m == 0 {
					ts, ok := sess.Timestamp(docID)
					if !ok {
						return false
					}
					if hasMinTs && ts < minTs {
						return false
					}
					if hasMaxTs && ts > maxTs {
						return false
					}
				}
				return true
			}
			if needSevCheck && !checkSev(docID) {
				return false
			}
			if needTsCheck {
				ts, ok := sess.Timestamp(docID)
				if !ok {
					return false
				}
				if hasMinTs && ts < minTs {
					return false
				}
				if hasMaxTs && ts > maxTs {
					return false
				}
			}
			return true
		}
	}
	return opts, true
}

func (s *Server) execCount(
	ctx context.Context,
	splits []*objstore.SplitEntry,
	expr collections.TextV3Expr,
	q *QuerySpec,
	hasMinTs bool, minTs int64,
	hasMaxTs bool, maxTs int64,
	res *QueryResult,
) error {
	var mu sync.Mutex
	var total uint64

	err := s.splitSet.ForEachSplitParallel(ctx, splits, s.concurrency, func(_ context.Context, e *objstore.SplitEntry) error {
		sp := s.opened[e.Descriptor.SplitID]
		sess := sp.cols.NewQuerySession()
		defer sess.Close()
		opts, ok := buildSplitExecOpts(sp.cols, sess, q, hasMinTs, minTs, hasMaxTs, maxTs)
		if !ok {
			return nil
		}
		var c uint64
		var cerr error
		if !opts.HasMaxDoc && opts.MinDoc == 0 && opts.Filter == nil {
			c, cerr = sp.text.Count(expr)
		} else {
			c, cerr = sp.text.CountWithOptions(expr, opts)
		}
		if cerr != nil {
			return cerr
		}
		if err := sess.Err(); err != nil {
			return err
		}
		mu.Lock()
		total += c
		mu.Unlock()
		return nil
	})
	if err != nil {
		return err
	}
	res.Count = total
	return nil
}

// execGroupByMinuteSplit executes GROUP BY minute on a single split.
// When footer MinuteRuns are present (0 S3 GETs):
//   - If the active doc range falls inside a single MinuteRun, it uses Count /
//     CountWithOptions directly (zero per-doc callback).
//   - Otherwise it scans MinuteRuns via a monotonic cursor (ready to swap to
//     TextV3Reader.GroupByCountRLE once gomap Perf5 lands).
// Older splits without MinuteRuns fall back to PrefetchMinute + MinuteBucket.
func execGroupByMinuteSplit(
	sp *openedSplit,
	sess *ColsQuerySession,
	expr collections.TextV3Expr,
	opts collections.TextV3ExecOptions,
) (map[uint32]uint64, error) {
	if runs := sp.cols.Footer.MinuteRuns; len(runs) > 0 {
		baseMin := sp.cols.Footer.BaseMinute
		minDoc := opts.MinDoc
		maxDoc := sp.cols.Footer.RowCount
		if opts.HasMaxDoc && opts.MaxDoc < maxDoc {
			maxDoc = opts.MaxDoc
		}
		if maxDoc <= minDoc {
			return nil, nil
		}
		// Check if [minDoc, maxDoc) lies within a single MinuteRun.
		firstRun := 0
		if len(runs) > 1 && minDoc > 0 {
			firstRun = sort.Search(len(runs), func(i int) bool {
				return runs[i].EndDoc > minDoc
			})
		}
		if firstRun >= len(runs) {
			return nil, nil
		}
		if maxDoc <= runs[firstRun].EndDoc {
			var c uint64
			var cerr error
			if !opts.HasMaxDoc && opts.MinDoc == 0 && opts.Filter == nil {
				c, cerr = sp.text.Count(expr)
			} else {
				c, cerr = sp.text.CountWithOptions(expr, opts)
			}
			if cerr != nil {
				return nil, cerr
			}
			if err := sess.Err(); err != nil {
				return nil, err
			}
			if c == 0 {
				return nil, nil
			}
			return map[uint32]uint64{
				uint32(baseMin + int64(runs[firstRun].MinOffset)): c,
			}, nil
		}

		// Multi-run split: zero-closure RLE aggregation via GroupByCountRLE (0 S3 GETs).
		counts, gerr := sp.text.GroupByCountRLE(expr, opts, sp.cols.minuteNumBucket, sp.cols.minuteDocRuns)
		if gerr != nil {
			return nil, gerr
		}
		if err := sess.Err(); err != nil {
			return nil, err
		}
		m := make(map[uint32]uint64, len(counts))
		for off, cnt := range counts {
			if cnt > 0 {
				m[uint32(baseMin+int64(off))] = cnt
			}
		}
		return m, nil
	}

	// Backward-compatible fallback for older splits without MinuteRuns.
	wait := startAsyncPrefetch(func() error {
		return sess.PrefetchMinute(opts.MinDoc, opts.MaxDoc, opts.HasMaxDoc)
	})
	defer wait()
	m, gerr := sp.text.GroupByCount(expr, opts, func(docID uint32) (uint32, bool) {
		if perr := wait(); perr != nil {
			sess.err = perr
			return 0, false
		}
		return sess.MinuteBucket(docID)
	})
	if perr := wait(); perr != nil && gerr == nil {
		gerr = perr
	}
	if gerr != nil {
		return nil, gerr
	}
	if err := sess.Err(); err != nil {
		return nil, err
	}
	return m, nil
}

func execGroupByDictRLESplit(
	sp *openedSplit,
	sess *ColsQuerySession,
	expr collections.TextV3Expr,
	opts collections.TextV3ExecOptions,
	numBuckets int,
	runs []collections.TextV3DocRun,
) ([]uint64, error) {
	minDoc := opts.MinDoc
	maxDoc := sp.cols.Footer.RowCount
	if opts.HasMaxDoc && opts.MaxDoc < maxDoc {
		maxDoc = opts.MaxDoc
	}
	if maxDoc <= minDoc {
		return nil, nil
	}
	firstRun := 0
	if len(runs) > 1 && minDoc > 0 {
		firstRun = sort.Search(len(runs), func(i int) bool {
			return runs[i].EndDoc > minDoc
		})
	}
	if firstRun >= len(runs) {
		return nil, nil
	}
	if maxDoc <= runs[firstRun].EndDoc {
		var c uint64
		var cerr error
		if !opts.HasMaxDoc && opts.MinDoc == 0 && opts.Filter == nil {
			c, cerr = sp.text.Count(expr)
		} else {
			c, cerr = sp.text.CountWithOptions(expr, opts)
		}
		if cerr != nil {
			return nil, cerr
		}
		if err := sess.Err(); err != nil {
			return nil, err
		}
		if c == 0 {
			return nil, nil
		}
		counts := make([]uint64, numBuckets)
		counts[runs[firstRun].Bucket] = c
		return counts, nil
	}
	counts, gerr := sp.text.GroupByCountRLE(expr, opts, numBuckets, runs)
	if gerr != nil {
		return nil, gerr
	}
	if err := sess.Err(); err != nil {
		return nil, err
	}
	return counts, nil
}

func (s *Server) execGroupBy(
	ctx context.Context,
	splits []*objstore.SplitEntry,
	expr collections.TextV3Expr,
	q *QuerySpec,
	hasMinTs bool, minTs int64,
	hasMaxTs bool, maxTs int64,
	res *QueryResult,
) error {
	if len(q.GroupBy) == 0 {
		return fmt.Errorf("group_by requires at least one key")
	}

	var mu sync.Mutex
	merged := make(map[string]uint64, 64)
	isMinute := len(q.GroupBy) == 1 && q.GroupBy[0] == "minute"
	mergedMin := make(map[uint32]uint64, 256)

	err := s.splitSet.ForEachSplitParallel(ctx, splits, s.concurrency, func(_ context.Context, e *objstore.SplitEntry) error {
		sp := s.opened[e.Descriptor.SplitID]
		sess := sp.cols.NewQuerySession()
		defer sess.Close()
		opts, ok := buildSplitExecOpts(sp.cols, sess, q, hasMinTs, minTs, hasMaxTs, maxTs)
		if !ok {
			return nil
		}

		if len(q.GroupBy) == 1 {
			switch q.GroupBy[0] {
			case "SeverityText":
				dict := sp.cols.Footer.SeverityTextDict
				var counts []uint64
				var gerr error
				if len(sp.cols.severityDocRuns) > 0 {
					// 0 S3 GETs on cols.tca via footer SeverityRuns RLE!
					counts, gerr = execGroupByDictRLESplit(sp, sess, expr, opts, len(dict), sp.cols.severityDocRuns)
				} else {
					wait := startAsyncPrefetch(func() error {
						return sess.PrefetchSeverityText(opts.MinDoc, opts.MaxDoc, opts.HasMaxDoc)
					})
					defer wait()
					if perr := wait(); perr != nil {
						return perr
					}
					if sess.sevTxtFlatU8 != nil && len(dict) <= 256 {
						counts, gerr = sp.text.GroupByCountDenseU8(expr, opts, len(dict), sess.sevTxtFlatU8, sess.sevTxtFlatBase)
					} else {
						base := sess.sevTxtFlatBase
						flat16 := sess.sevTxtFlatU16
						counts, gerr = sp.text.GroupByCountDense(expr, opts, len(dict), func(docID uint32) (uint32, bool) {
							if flat16 != nil {
								idx := docID - base
								if idx < uint32(len(flat16)) {
									return uint32(flat16[idx]), true
								}
							}
							return sess.SeverityTextID(docID)
						})
					}
				}
				if gerr != nil {
					return gerr
				}
				if err := sess.Err(); err != nil {
					return err
				}
				mu.Lock()
				for id, cnt := range counts {
					if cnt > 0 {
						merged[dict[id]] += cnt
					}
				}
				mu.Unlock()
				return nil

			case "ScopeName":
				dict := sp.cols.Footer.ScopeNameDict
				var counts []uint64
				var gerr error
				if len(sp.cols.scopeDocRuns) > 0 {
					// 0 S3 GETs on cols.tca via footer ScopeRuns RLE!
					counts, gerr = execGroupByDictRLESplit(sp, sess, expr, opts, len(dict), sp.cols.scopeDocRuns)
				} else {
					wait := startAsyncPrefetch(func() error {
						return sess.PrefetchScopeName(opts.MinDoc, opts.MaxDoc, opts.HasMaxDoc)
					})
					defer wait()
					if perr := wait(); perr != nil {
						return perr
					}
					if sess.scopeFlatU8 != nil && len(dict) <= 256 {
						counts, gerr = sp.text.GroupByCountDenseU8(expr, opts, len(dict), sess.scopeFlatU8, sess.scopeFlatBase)
					} else {
						base := sess.scopeFlatBase
						flat16 := sess.scopeFlatU16
						counts, gerr = sp.text.GroupByCountDense(expr, opts, len(dict), func(docID uint32) (uint32, bool) {
							if flat16 != nil {
								idx := docID - base
								if idx < uint32(len(flat16)) {
									return uint32(flat16[idx]), true
								}
							}
							return sess.ScopeNameID(docID)
						})
					}
				}
				if gerr != nil {
					return gerr
				}
				if err := sess.Err(); err != nil {
					return err
				}
				mu.Lock()
				for id, cnt := range counts {
					if cnt > 0 {
						merged[dict[id]] += cnt
					}
				}
				mu.Unlock()
				return nil

			case "minute":
				m, gerr := execGroupByMinuteSplit(sp, sess, expr, opts)
				if gerr != nil {
					return gerr
				}
				mu.Lock()
				for k, cnt := range m {
					mergedMin[k] += cnt
				}
				mu.Unlock()
				return nil
			default:
				return fmt.Errorf("unsupported group_by key %q", q.GroupBy[0])
			}
		}

		if len(q.GroupBy) == 2 && q.GroupBy[0] == "SeverityText" && q.GroupBy[1] == "ScopeName" {
			sevDict := sp.cols.Footer.SeverityTextDict
			scopeDict := sp.cols.Footer.ScopeNameDict
			scopeLen := uint32(len(scopeDict))
			denseSize := len(sevDict) * len(scopeDict)
			if len(sp.cols.severityDocRuns) > 0 && len(sp.cols.scopeDocRuns) > 0 && denseSize > 0 && denseSize <= 65536 {
				counts, gerr := sp.text.GroupByCountRLEPair(
					expr, opts,
					len(sevDict), len(scopeDict),
					sp.cols.severityDocRuns, sp.cols.scopeDocRuns,
				)
				if gerr != nil {
					return gerr
				}
				if err := sess.Err(); err != nil {
					return err
				}
				mu.Lock()
				for k, cnt := range counts {
					if cnt > 0 {
						sevID := uint32(k) / scopeLen
						scID := uint32(k) % scopeLen
						key := sevDict[sevID] + "\t" + scopeDict[scID]
						merged[key] += cnt
					}
				}
				mu.Unlock()
				return nil
			}
			wait := startAsyncPrefetch(
				func() error { return sess.PrefetchSeverityText(opts.MinDoc, opts.MaxDoc, opts.HasMaxDoc) },
				func() error { return sess.PrefetchScopeName(opts.MinDoc, opts.MaxDoc, opts.HasMaxDoc) },
			)
			defer wait()
			var ready bool
			initFlat := func() bool {
				if perr := wait(); perr != nil {
					sess.err = perr
					return false
				}
				ready = true
				return true
			}
			if denseSize > 0 && denseSize <= 65536 {
				if perr := wait(); perr != nil {
					return perr
				}
				var counts []uint64
				var gerr error
				if sess.sevTxtFlatU8 != nil && sess.scopeFlatU8 != nil && len(sevDict) <= 256 && len(scopeDict) <= 256 {
					counts, gerr = sp.text.GroupByCountDenseU8Pair(
						expr, opts,
						len(sevDict), len(scopeDict),
						sess.sevTxtFlatU8, sess.sevTxtFlatBase,
						sess.scopeFlatU8, sess.scopeFlatBase,
					)
				} else {
					counts, gerr = sp.text.GroupByCountDense(expr, opts, denseSize, func(docID uint32) (uint32, bool) {
						sevID, ok := sess.SeverityTextID(docID)
						if !ok {
							return 0, false
						}
						scID, ok := sess.ScopeNameID(docID)
						if !ok {
							return 0, false
						}
						return sevID*scopeLen + scID, true
					})
				}
				if gerr != nil {
					return gerr
				}
				if err := sess.Err(); err != nil {
					return err
				}
				mu.Lock()
				for k, cnt := range counts {
					if cnt > 0 {
						sevID := uint32(k) / scopeLen
						scID := uint32(k) % scopeLen
						key := sevDict[sevID] + "\t" + scopeDict[scID]
						merged[key] += cnt
					}
				}
				mu.Unlock()
				return nil
			}
			m, gerr := sp.text.GroupByCount(expr, opts, func(docID uint32) (uint32, bool) {
				if !ready {
					if !initFlat() {
						return 0, false
					}
				}
				sevID, ok := sess.SeverityTextID(docID)
				if !ok {
					return 0, false
				}
				scID, ok := sess.ScopeNameID(docID)
				if !ok {
					return 0, false
				}
				return (sevID << 16) | (scID & 0xFFFF), true
			})
			if perr := wait(); perr != nil && gerr == nil {
				gerr = perr
			}
			if gerr != nil {
				return gerr
			}
			if err := sess.Err(); err != nil {
				return err
			}
			mu.Lock()
			for k, cnt := range m {
				sevID := k >> 16
				scID := k & 0xFFFF
				key := sevDict[sevID] + "\t" + scopeDict[scID]
				merged[key] += cnt
			}
			mu.Unlock()
			return nil
		}

		return fmt.Errorf("unsupported group_by keys %v", q.GroupBy)
	})
	if err != nil {
		return err
	}

	var buckets []GroupBucket
	if isMinute {
		buckets = make([]GroupBucket, 0, len(mergedMin))
		for minEpoch, cnt := range mergedMin {
			k := time.Unix(int64(minEpoch)*60, 0).UTC().Format("2006-01-02 15:04:00")
			buckets = append(buckets, GroupBucket{Key: k, Count: cnt})
		}
	} else {
		buckets = make([]GroupBucket, 0, len(merged))
		for k, cnt := range merged {
			buckets = append(buckets, GroupBucket{Key: k, Count: cnt})
		}
	}

	switch q.OrderBy {
	case "cnt_desc":
		sort.Slice(buckets, func(i, j int) bool {
			if buckets[i].Count != buckets[j].Count {
				return buckets[i].Count > buckets[j].Count
			}
			return buckets[i].Key < buckets[j].Key
		})
	case "key_asc":
		sort.Slice(buckets, func(i, j int) bool {
			return buckets[i].Key < buckets[j].Key
		})
	}
	if q.Limit > 0 && len(buckets) > q.Limit {
		buckets = buckets[:q.Limit]
	}
	res.Groups = buckets
	return nil
}

type recentCandidate struct {
	splitID string
	docID   uint32
	ts      int64
	hasTs   bool
	body    string
	hasBody bool
}

// materializeRecentRows fetches all winning Body (and SeverityText, plus
// Timestamp when not already known) blocks across winning splits in parallel,
// coalescing adjacent/nearby blocks into single Range GETs.
func (s *Server) materializeRecentRows(winners []recentCandidate) ([]RecentRow, error) {
	if len(winners) == 0 {
		return nil, nil
	}

	type splitBatch struct {
		splitID     string
		cols        *ColsReader
		sess        *ColsQuerySession
		bodyBlks    []int
		sevTxtBlks  []int
		tsBlks      []int
		bodySpans   []colPrefetchSpan
		sevTxtSpans []colPrefetchSpan
		tsSpans     []colPrefetchSpan
	}

	batches := make(map[string]*splitBatch, 8)
	batchList := make([]*splitBatch, 0, 8)
	defer func() {
		for _, b := range batchList {
			b.sess.Close()
		}
	}()
	for _, w := range winners {
		b := batches[w.splitID]
		if b == nil {
			sp := s.opened[w.splitID]
			b = &splitBatch{
				splitID: w.splitID,
				cols:    sp.cols,
				sess:    sp.cols.NewQuerySession(),
			}
			batches[w.splitID] = b
			batchList = append(batchList, b)
		}
		if !w.hasBody {
			b.bodyBlks = append(b.bodyBlks, int(w.docID/b.cols.Footer.BodyBlockRows))
		}
		if len(b.cols.Footer.SeverityRuns) == 0 {
			b.sevTxtBlks = append(b.sevTxtBlks, int(w.docID/b.cols.dictBlockRows()))
		}
		if !w.hasTs {
			b.tsBlks = append(b.tsBlks, int(w.docID/b.cols.Footer.FastBlockRows))
		}
	}

	type fetchJob struct {
		cols *ColsReader
		span *colPrefetchSpan
	}
	var jobs []fetchJob
	for _, b := range batchList {
		b.bodySpans = buildCoalescedSpans(b.cols.Footer.BodyBlocks, b.bodyBlks, 32<<10)
		for i := range b.bodySpans {
			jobs = append(jobs, fetchJob{cols: b.cols, span: &b.bodySpans[i]})
		}
		b.sevTxtSpans = buildCoalescedSpans(b.cols.Footer.SevTextBlocks, b.sevTxtBlks, 64<<10)
		for i := range b.sevTxtSpans {
			jobs = append(jobs, fetchJob{cols: b.cols, span: &b.sevTxtSpans[i]})
		}
		if len(b.tsBlks) > 0 {
			b.tsSpans = buildCoalescedSpans(b.cols.Footer.TsBlocks, b.tsBlks, 160<<10)
			for i := range b.tsSpans {
				jobs = append(jobs, fetchJob{cols: b.cols, span: &b.tsSpans[i]})
			}
		}
	}

	if len(jobs) == 1 {
		j := jobs[0]
		if _, err := j.cols.ra.ReadAt(j.span.data, j.span.baseOff); err != nil {
			return nil, err
		}
	} else if len(jobs) > 1 {
		maxPar := s.concurrency
		if maxPar < 32 {
			maxPar = 32
		}
		sem := make(chan struct{}, maxPar)
		var wg sync.WaitGroup
		errs := make([]error, len(jobs))
		for i := range jobs {
			wg.Add(1)
			sem <- struct{}{}
			go func(idx int) {
				defer wg.Done()
				defer func() { <-sem }()
				j := jobs[idx]
				if _, err := j.cols.ra.ReadAt(j.span.data, j.span.baseOff); err != nil {
					errs[idx] = err
				}
			}(i)
		}
		wg.Wait()
		for _, err := range errs {
			if err != nil {
				return nil, err
			}
		}
	}

	for _, b := range batchList {
		if len(b.bodySpans) > 0 {
			b.sess.bodyPrefetch = &colPrefetchBuf{spans: b.bodySpans}
		}
		if len(b.sevTxtSpans) > 0 {
			b.sess.sevTxtPrefetch = &colPrefetchBuf{spans: b.sevTxtSpans}
		}
		if len(b.tsSpans) > 0 {
			b.sess.tsPrefetch = &colPrefetchBuf{spans: b.tsSpans}
		}
	}

	rows := make([]RecentRow, 0, len(winners))
	for _, w := range winners {
		b := batches[w.splitID]
		ts := w.ts
		if !w.hasTs {
			var ok bool
			ts, ok = b.sess.Timestamp(w.docID)
			if !ok {
				return nil, b.sess.Err()
			}
		}
		sevID, ok := b.sess.SeverityTextID(w.docID)
		if !ok {
			return nil, b.sess.Err()
		}
		body := w.body
		if !w.hasBody {
			var err error
			body, err = b.sess.Body(w.docID)
			if err != nil {
				return nil, err
			}
		}
		rows = append(rows, RecentRow{
			Timestamp:    formatUTCTimeNano(ts),
			ServiceName:  b.cols.ServiceName(w.docID),
			SeverityText: b.cols.Footer.SeverityTextDict[sevID],
			Body:         body,
		})
	}
	return rows, nil
}

// buildRecentSlices builds per-service sorted slices for ts_desc top-K queries,
// tightening every slice to only the TsBlocks overlapping [minTs, maxTs] and
// tightening MaxScore using footer TsBlocks[firstOverlapping].MaxTs (0 S3 GETs).
func buildRecentSlices(cols *ColsReader, service string, hasMinTs bool, minTs int64, hasMaxTs bool, maxTs int64) []collections.TextV3SortedSlice {
	var candidates []ServiceRange
	if service != "" {
		sr, ok := cols.ServiceRange(service)
		if !ok {
			return nil
		}
		candidates = []ServiceRange{sr}
	} else {
		candidates = cols.Footer.Services
	}
	slices := make([]collections.TextV3SortedSlice, 0, len(candidates))
	for _, sr := range candidates {
		if (hasMinTs && sr.MaxTs < minTs) || (hasMaxTs && sr.MinTs > maxTs) {
			continue
		}
		minDoc, maxDoc := sr.MinDoc, sr.MaxDoc
		maxScore := sr.MaxTs
		if hasMinTs || hasMaxTs {
			newMin, newMax, firstMaxTs, hasFirstMax, ok := cols.tightenRangeByTsBlocks(minDoc, maxDoc, hasMinTs, minTs, hasMaxTs, maxTs)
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
	return slices
}

func (s *Server) execRecent(
	ctx context.Context,
	splits []*objstore.SplitEntry,
	expr collections.TextV3Expr,
	q *QuerySpec,
	hasMinTs bool, minTs int64,
	hasMaxTs bool, maxTs int64,
	res *QueryResult,
) error {
	limit := q.Limit
	if limit <= 0 {
		limit = 100
	}

	if q.OrderBy == "ts_desc" {
		orderedSplits := make([]*objstore.SplitEntry, len(splits))
		copy(orderedSplits, splits)
		sort.Slice(orderedSplits, func(i, j int) bool {
			if orderedSplits[i].Descriptor.MaxTimestamp != orderedSplits[j].Descriptor.MaxTimestamp {
				return orderedSplits[i].Descriptor.MaxTimestamp > orderedSplits[j].Descriptor.MaxTimestamp
			}
			return orderedSplits[i].Descriptor.SplitID < orderedSplits[j].Descriptor.SplitID
		})

		var mu sync.Mutex
		var all []recentCandidate
		var hasGlobalFloor bool
		var globalFloorTs int64

		runSplit := func(_ context.Context, e *objstore.SplitEntry) error {
			mu.Lock()
			floorSet := hasGlobalFloor
			floorTs := globalFloorTs
			mu.Unlock()
			if floorSet && e.Descriptor.MaxTimestamp < floorTs {
				return nil
			}
			effHasMinTs := hasMinTs
			effMinTs := minTs
			if floorSet && (!effHasMinTs || floorTs > effMinTs) {
				effHasMinTs = true
				effMinTs = floorTs
			}
			sp := s.opened[e.Descriptor.SplitID]
			sess := sp.cols.NewQuerySession()
			defer sess.Close()

			slices, monotonic, sevExactSatisfied := sp.cols.BuildMonotonicSlices(q.Service, effHasMinTs, effMinTs, hasMaxTs, maxTs, uint8(q.MinSeverity))
			if len(slices) == 0 {
				return nil
			}

			needSev := q.MinSeverity > 0 && !sevExactSatisfied
			prefetchFns := []func() error{
				func() error { return sess.PrefetchTimestampForSlices(slices) },
			}
			if needSev {
				prefetchFns = append(prefetchFns, func() error {
					return sess.PrefetchSeverityNumberForSlices(slices)
				})
			}
			wait := startAsyncPrefetch(prefetchFns...)
			defer wait()

			minSev := uint8(q.MinSeverity)
			fastBlkRows := sp.cols.Footer.FastBlockRows
			var filter collections.TextV3DocFilter
			if hasMinTs || hasMaxTs || needSev {
				filter = func(docID uint32) bool {
					if (hasMinTs || hasMaxTs) && fastBlkRows > 0 && len(sp.cols.Footer.TsBlocks) > 0 {
						m := sp.cols.tsBlockMatch(int(docID/fastBlkRows), hasMinTs, minTs, hasMaxTs, maxTs)
						if m < 0 {
							return false
						}
						if perr := wait(); perr != nil {
							sess.err = perr
							return false
						}
						if needSev {
							sev, ok := sess.SeverityNumber(docID)
							if !ok || sev < minSev {
								return false
							}
						}
						if m == 0 {
							ts, ok := sess.Timestamp(docID)
							if !ok {
								return false
							}
							if hasMinTs && ts < minTs {
								return false
							}
							if hasMaxTs && ts > maxTs {
								return false
							}
						}
						return true
					}
					if perr := wait(); perr != nil {
						sess.err = perr
						return false
					}
					if needSev {
						sev, ok := sess.SeverityNumber(docID)
						if !ok || sev < minSev {
							return false
						}
					}
					if hasMinTs || hasMaxTs {
						ts, ok := sess.Timestamp(docID)
						if !ok {
							return false
						}
						if hasMinTs && ts < minTs {
							return false
						}
						if hasMaxTs && ts > maxTs {
							return false
						}
					}
					return true
				}
			}

			scoreFn := func(docID uint32) int64 {
				if perr := wait(); perr != nil {
					sess.err = perr
					return 0
				}
				ts, _ := sess.Timestamp(docID)
				return ts
			}
			var topDocs []collections.TextV3ScoredDoc
			var terr error
			if monotonic {
				topDocs, terr = sp.text.CollectTopKSortedSlices(expr, slices, filter, limit, scoreFn)
			} else {
				// Non-monotonic minute slices (when ScopeRuns omitted): visit in
				// MaxScore DESC order, never early-exiting mid-minute.
				sort.Slice(slices, func(i, j int) bool {
					return slices[i].MaxScore > slices[j].MaxScore
				})
				var mergedTop []collections.TextV3ScoredDoc
				for _, sl := range slices {
					if len(mergedTop) >= limit && sl.HasMaxScore && sl.MaxScore < mergedTop[len(mergedTop)-1].Score {
						break
					}
					sliceDocs, serr := sp.text.CollectTopK(expr, collections.TextV3ExecOptions{
						MinDoc:    sl.MinDoc,
						MaxDoc:    sl.MaxDoc,
						HasMaxDoc: true,
						Filter:    filter,
					}, limit, scoreFn)
					if serr != nil {
						terr = serr
						break
					}
					if len(sliceDocs) == 0 {
						continue
					}
					mergedTop = append(mergedTop, sliceDocs...)
					sort.Slice(mergedTop, func(i, j int) bool {
						if mergedTop[i].Score != mergedTop[j].Score {
							return mergedTop[i].Score > mergedTop[j].Score
						}
						return mergedTop[i].DocID < mergedTop[j].DocID
					})
					if len(mergedTop) > limit {
						mergedTop = mergedTop[:limit]
					}
				}
				topDocs = mergedTop
			}
			if perr := wait(); perr != nil && terr == nil {
				terr = perr
			}
			if terr != nil {
				return terr
			}
			if err := sess.Err(); err != nil {
				return err
			}
			if len(topDocs) == 0 {
				return nil
			}
			mu.Lock()
			for _, td := range topDocs {
				all = append(all, recentCandidate{
					splitID: e.Descriptor.SplitID,
					docID:   td.DocID,
					ts:      td.Score,
					hasTs:   true,
				})
			}
			mu.Unlock()
			return nil
		}

		// Wave 1: for small time windows (<=8 splits), scan all matching splits
		// in a single parallel wave to avoid a 2nd sequential S3 RTT (e.g. Q75).
		// For larger windows, run top 4 newest splits first to establish a tight globalFloorTs.
		wave1 := len(orderedSplits)
		if wave1 > 8 {
			wave1 = 4
		}
		if err := s.splitSet.ForEachSplitParallel(ctx, orderedSplits[:wave1], s.concurrency, runSplit); err != nil {
			return err
		}
		if len(orderedSplits) > wave1 {
			if len(all) >= limit {
				sort.Slice(all, func(i, j int) bool {
					if all[i].ts != all[j].ts {
						return all[i].ts > all[j].ts
					}
					if all[i].splitID != all[j].splitID {
						return all[i].splitID < all[j].splitID
					}
					return all[i].docID < all[j].docID
				})
				all = all[:limit]
				hasGlobalFloor = true
				globalFloorTs = all[limit-1].ts
			}
			var wave2 []*objstore.SplitEntry
			for _, e := range orderedSplits[wave1:] {
				if hasGlobalFloor && e.Descriptor.MaxTimestamp < globalFloorTs {
					continue
				}
				wave2 = append(wave2, e)
			}
			if len(wave2) > 0 {
				if err := s.splitSet.ForEachSplitParallel(ctx, wave2, s.concurrency, runSplit); err != nil {
					return err
				}
			}
		}

		sort.Slice(all, func(i, j int) bool {
			if all[i].ts != all[j].ts {
				return all[i].ts > all[j].ts
			}
			if all[i].splitID != all[j].splitID {
				return all[i].splitID < all[j].splitID
			}
			return all[i].docID < all[j].docID
		})
		if len(all) > limit {
			all = all[:limit]
		}

		rows, err := s.materializeRecentRows(all)
		if err != nil {
			return err
		}
		res.Rows = rows
		return nil
	}

	// Unordered LIMIT: scan splits sequentially and stop as soon as limit is reached.
	winners := make([]recentCandidate, 0, limit)
	for _, e := range splits {
		rem := limit - len(winners)
		if rem <= 0 {
			break
		}
		sp := s.opened[e.Descriptor.SplitID]
		sess := sp.cols.NewQuerySession()
		opts, ok := buildSplitExecOpts(sp.cols, sess, q, hasMinTs, minTs, hasMaxTs, maxTs)
		if !ok {
			sess.Close()
			continue
		}
		var wait func() error
		if opts.Filter != nil && q.MinSeverity > 0 {
			maxDoc := sp.cols.Footer.RowCount
			if opts.HasMaxDoc && opts.MaxDoc < maxDoc {
				maxDoc = opts.MaxDoc
			}
			if _, _, _, needNumBlocks, _ := sp.cols.tightenRangeBySeverity(opts.MinDoc, maxDoc, uint8(q.MinSeverity)); needNumBlocks {
				wait = startAsyncPrefetch(func() error {
					return sess.PrefetchSeverityNumber(opts.MinDoc, opts.MaxDoc, opts.HasMaxDoc)
				})
				origFilter := opts.Filter
				opts.Filter = func(docID uint32) bool {
					if perr := wait(); perr != nil {
						sess.err = perr
						return false
					}
					return origFilter(docID)
				}
			}
		}
		docIDs, lerr := sp.text.CollectLimit(expr, opts, rem)
		if wait != nil {
			if perr := wait(); perr != nil && lerr == nil {
				lerr = perr
			}
		}
		serr := sess.Err()
		sess.Close()
		if lerr != nil {
			return lerr
		}
		if serr != nil {
			return serr
		}
		for _, docID := range docIDs {
			winners = append(winners, recentCandidate{
				splitID: e.Descriptor.SplitID,
				docID:   docID,
			})
		}
	}
	rows, err := s.materializeRecentRows(winners)
	if err != nil {
		return err
	}
	res.Rows = rows
	return nil
}

func formatResultText(res *QueryResult) (string, error) {
	var sb strings.Builder
	switch res.Task {
	case "count":
		fmt.Fprintf(&sb, "%d\n", res.Count)
	case "group_by":
		for _, b := range res.Groups {
			fmt.Fprintf(&sb, "%s\t%d\n", b.Key, b.Count)
		}
	case "recent":
		for _, r := range res.Rows {
			raw, err := json.Marshal(r)
			if err != nil {
				return "", err
			}
			sb.Write(raw)
			sb.WriteByte('\n')
		}
	}
	return sb.String(), nil
}
