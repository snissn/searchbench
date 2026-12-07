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

	needTsCheck := (hasMinTs && rangeMinTs < minTs) || (hasMaxTs && rangeMaxTs > maxTs)
	needSevCheck := q.MinSeverity > 0

	if needTsCheck || needSevCheck {
		minSev := uint8(q.MinSeverity)
		opts.Filter = func(docID uint32) bool {
			if needSevCheck {
				sev, ok := sess.SeverityNumber(docID)
				if !ok || sev < minSev {
					return false
				}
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
		opts, ok := buildSplitExecOpts(sp.cols, sess, q, hasMinTs, minTs, hasMaxTs, maxTs)
		if !ok {
			return nil
		}

		if len(q.GroupBy) == 1 {
			switch q.GroupBy[0] {
			case "SeverityText":
				if err := sess.PrefetchSeverityText(opts.MinDoc, opts.MaxDoc, opts.HasMaxDoc); err != nil {
					return err
				}
				dict := sp.cols.Footer.SeverityTextDict
				counts, gerr := sp.text.GroupByCountDense(expr, opts, len(dict), func(docID uint32) (uint32, bool) {
					return sess.SeverityTextID(docID)
				})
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
				if err := sess.PrefetchScopeName(opts.MinDoc, opts.MaxDoc, opts.HasMaxDoc); err != nil {
					return err
				}
				dict := sp.cols.Footer.ScopeNameDict
				counts, gerr := sp.text.GroupByCountDense(expr, opts, len(dict), func(docID uint32) (uint32, bool) {
					return sess.ScopeNameID(docID)
				})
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
				if err := sess.PrefetchTimestamp(opts.MinDoc, opts.MaxDoc, opts.HasMaxDoc); err != nil {
					return err
				}
				m, gerr := sp.text.GroupByCount(expr, opts, func(docID uint32) (uint32, bool) {
					ts, ok := sess.Timestamp(docID)
					if !ok {
						return 0, false
					}
					return uint32((ts / 1_000_000_000) / 60), true
				})
				if gerr != nil {
					return gerr
				}
				if err := sess.Err(); err != nil {
					return err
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
			if err := sess.PrefetchSeverityText(opts.MinDoc, opts.MaxDoc, opts.HasMaxDoc); err != nil {
				return err
			}
			if err := sess.PrefetchScopeName(opts.MinDoc, opts.MaxDoc, opts.HasMaxDoc); err != nil {
				return err
			}
			sevDict := sp.cols.Footer.SeverityTextDict
			scopeDict := sp.cols.Footer.ScopeNameDict
			m, gerr := sp.text.GroupByCount(expr, opts, func(docID uint32) (uint32, bool) {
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
		type candidate struct {
			splitID string
			docID   uint32
			ts      int64
		}
		var mu sync.Mutex
		var all []candidate

		err := s.splitSet.ForEachSplitParallel(ctx, splits, s.concurrency, func(_ context.Context, e *objstore.SplitEntry) error {
			sp := s.opened[e.Descriptor.SplitID]
			sess := sp.cols.NewQuerySession()

			var slices []collections.TextV3SortedSlice
			if q.Service != "" {
				sr, ok := sp.cols.ServiceRange(q.Service)
				if !ok {
					return nil
				}
				if (hasMinTs && sr.MaxTs < minTs) || (hasMaxTs && sr.MinTs > maxTs) {
					return nil
				}
				maxScore := sr.MaxTs
				if hasMaxTs && maxScore > maxTs {
					maxScore = maxTs
				}
				slices = append(slices, collections.TextV3SortedSlice{
					MinDoc:      sr.MinDoc,
					MaxDoc:      sr.MaxDoc,
					MaxScore:    maxScore,
					HasMaxScore: true,
				})
			} else {
				for _, sr := range sp.cols.Footer.Services {
					if (hasMinTs && sr.MaxTs < minTs) || (hasMaxTs && sr.MinTs > maxTs) {
						continue
					}
					maxScore := sr.MaxTs
					if hasMaxTs && maxScore > maxTs {
						maxScore = maxTs
					}
					slices = append(slices, collections.TextV3SortedSlice{
						MinDoc:      sr.MinDoc,
						MaxDoc:      sr.MaxDoc,
						MaxScore:    maxScore,
						HasMaxScore: true,
					})
				}
			}
			if len(slices) == 0 {
				return nil
			}

			needSev := q.MinSeverity > 0
			minSev := uint8(q.MinSeverity)
			var filter collections.TextV3DocFilter
			if hasMinTs || hasMaxTs || needSev {
				filter = func(docID uint32) bool {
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

			topDocs, terr := sp.text.CollectTopKSortedSlices(expr, slices, filter, limit, func(docID uint32) int64 {
				ts, _ := sess.Timestamp(docID)
				return ts
			})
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
				all = append(all, candidate{splitID: e.Descriptor.SplitID, docID: td.DocID, ts: td.Score})
			}
			mu.Unlock()
			return nil
		})
		if err != nil {
			return err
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

		// Materialize only the winning <= limit rows.
		sessions := make(map[string]*ColsQuerySession, len(splits))
		rows := make([]RecentRow, 0, len(all))
		for _, c := range all {
			sp := s.opened[c.splitID]
			sess := sessions[c.splitID]
			if sess == nil {
				sess = sp.cols.NewQuerySession()
				sessions[c.splitID] = sess
			}
			sevID, ok := sess.SeverityTextID(c.docID)
			if !ok {
				return sess.Err()
			}
			body, err := sess.Body(c.docID)
			if err != nil {
				return err
			}
			rows = append(rows, RecentRow{
				Timestamp:    formatUTCTimeNano(c.ts),
				ServiceName:  sp.cols.ServiceName(c.docID),
				SeverityText: sp.cols.Footer.SeverityTextDict[sevID],
				Body:         body,
			})
		}
		res.Rows = rows
		return nil
	}

	// Unordered LIMIT: scan splits sequentially and stop as soon as limit is reached.
	rows := make([]RecentRow, 0, limit)
	for _, e := range splits {
		rem := limit - len(rows)
		if rem <= 0 {
			break
		}
		sp := s.opened[e.Descriptor.SplitID]
		sess := sp.cols.NewQuerySession()
		opts, ok := buildSplitExecOpts(sp.cols, sess, q, hasMinTs, minTs, hasMaxTs, maxTs)
		if !ok {
			continue
		}
		docIDs, lerr := sp.text.CollectLimit(expr, opts, rem)
		if lerr != nil {
			return lerr
		}
		if err := sess.Err(); err != nil {
			return err
		}
		for _, docID := range docIDs {
			ts, ok := sess.Timestamp(docID)
			if !ok {
				return sess.Err()
			}
			sevID, ok := sess.SeverityTextID(docID)
			if !ok {
				return sess.Err()
			}
			body, err := sess.Body(docID)
			if err != nil {
				return err
			}
			rows = append(rows, RecentRow{
				Timestamp:    formatUTCTimeNano(ts),
				ServiceName:  sp.cols.ServiceName(docID),
				SeverityText: sp.cols.Footer.SeverityTextDict[sevID],
				Body:         body,
			})
		}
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
