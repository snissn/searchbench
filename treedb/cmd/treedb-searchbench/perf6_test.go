package main

import (
	"bytes"
	"sort"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
)

func TestClusteredRunsAndMonotonicSlices(t *testing.T) {
	sb := newSplitBuffer(64)
	// Two services, two minutes, multiple severities & scopes, unsorted timestamps inside same minute.
	base := int64(1758585600_000000000) // minute M
	nextMin := base + 60_000_000_000    // minute M+1
	input := []OTelRow{
		{Timestamp: base + 5_000_000_000, ServiceName: "checkout", SeverityText: "ERROR", ScopeName: "s2", Body: "err1"},
		{Timestamp: base + 55_000_000_000, ServiceName: "checkout", SeverityText: "INFO", ScopeName: "s1", Body: "info1"},
		{Timestamp: base + 10_000_000_000, ServiceName: "checkout", SeverityText: "ERROR", ScopeName: "s2", Body: "err2"},
		{Timestamp: nextMin + 1_000_000_000, ServiceName: "checkout", SeverityText: "WARN", ScopeName: "s1", Body: "warn1"},
		{Timestamp: nextMin + 50_000_000_000, ServiceName: "checkout", SeverityText: "DEBUG", ScopeName: "s1", Body: "dbg1"},
		{Timestamp: nextMin + 30_000_000_000, ServiceName: "frontend", SeverityText: "ERROR", ScopeName: "s1", Body: "fe1"},
		{Timestamp: base + 40_000_000_000, ServiceName: "frontend", SeverityText: "INFO", ScopeName: "s2", Body: "fe2"},
	}
	var keyBuf []string
	for i := range input {
		keyBuf = sb.addRow(&input[i], keyBuf)
	}

	// Sort with clustered order (ServiceName, minute DESC, SeverityText, ScopeName, Timestamp DESC).
	svcRank := buildLexRank(sb.services)
	sevRank := buildLexRank(sb.sevTexts)
	scopeRank := buildLexRank(sb.scopes)
	rows := sb.rows
	sort.Slice(rows, func(i, j int) bool {
		ri, rj := svcRank[rows[i].ServiceID], svcRank[rows[j].ServiceID]
		if ri != rj {
			return ri < rj
		}
		mi, mj := tsToMinute(rows[i].Timestamp), tsToMinute(rows[j].Timestamp)
		if mi != mj {
			return mi > mj
		}
		si, sj := sevRank[rows[i].SevTextID], sevRank[rows[j].SevTextID]
		if si != sj {
			return si < sj
		}
		sci, scj := scopeRank[rows[i].ScopeID], scopeRank[rows[j].ScopeID]
		if sci != scj {
			return sci < scj
		}
		return rows[i].Timestamp > rows[j].Timestamp
	})

	colsBytes, _, _, _, _, err := writeColsAndExtra(sb)
	if err != nil {
		t.Fatalf("writeColsAndExtra: %v", err)
	}
	cr, err := OpenColsReader(bytes.NewReader(colsBytes), int64(len(colsBytes)))
	if err != nil {
		t.Fatalf("OpenColsReader: %v", err)
	}
	if cr.Footer.SortMode != colsSortModeClustered {
		t.Fatalf("SortMode=%q want %q", cr.Footer.SortMode, colsSortModeClustered)
	}
	if len(cr.Footer.SeverityRuns) == 0 || len(cr.Footer.ScopeRuns) == 0 {
		t.Fatalf("expected non-empty SeverityRuns (%d) and ScopeRuns (%d)", len(cr.Footer.SeverityRuns), len(cr.Footer.ScopeRuns))
	}

	// Verify every monotonic slice has strictly non-increasing Timestamp and sound MaxScore.
	slices, monotonic, sevExact := cr.BuildMonotonicSlices("", false, 0, false, 0, 0)
	if !monotonic || !sevExact {
		t.Fatalf("expected monotonic=true sevExact=true when ScopeRuns present and minSeverity=0 (got monotonic=%v sevExact=%v)", monotonic, sevExact)
	}
	sess := cr.NewQuerySession()
	defer sess.Close()
	covered := make([]bool, len(rows))
	for _, sl := range slices {
		var prevTs int64 = 1<<62 - 1
		for docID := sl.MinDoc; docID < sl.MaxDoc; docID++ {
			if covered[docID] {
				t.Fatalf("docID %d covered twice", docID)
			}
			covered[docID] = true
			ts, ok := sess.Timestamp(docID)
			if !ok {
				t.Fatalf("Timestamp(%d) failed: %v", docID, sess.Err())
			}
			if ts > prevTs {
				t.Fatalf("slice [%d,%d) not monotonic at doc %d: %d > %d", sl.MinDoc, sl.MaxDoc, docID, ts, prevTs)
			}
			if sl.HasMaxScore && ts > sl.MaxScore {
				t.Fatalf("slice [%d,%d) doc %d ts=%d > MaxScore=%d", sl.MinDoc, sl.MaxDoc, docID, ts, sl.MaxScore)
			}
			prevTs = ts
		}
	}
	for i, c := range covered {
		if !c {
			t.Fatalf("docID %d not covered by BuildMonotonicSlices", i)
		}
	}

	// Verify fallback when ScopeRuns is omitted returns monotonic=false and covers all docs.
	cr.Footer.ScopeRuns = nil
	slices2, monotonic2, _ := cr.BuildMonotonicSlices("", false, 0, false, 0, 0)
	if monotonic2 {
		t.Fatalf("expected monotonic=false when ScopeRuns omitted")
	}
	if len(slices2) == 0 {
		t.Fatalf("expected non-empty minute slices on fallback")
	}
}

func TestNoIndexMatcherParityWithTextV3(t *testing.T) {
	docs := []string{
		"Failed to place order: card charge declined in cache",
		"Connection refused while sending order confirmation email",
		"POST to email service expected 200 got 500",
		"ERROR_CODE=500 failed_order cache_miss",
		"charging customer card for order 12345",
		"café résumé connection_timeout",
		"",
		"a a a b c",
	}

	tw := collections.NewTextV3Writer(collections.TextV3WriterOptions{
		Analyzer:             collections.TextAnalyzerSplitByNonAlpha,
		StorePositions:       true,
		CompressLexiconMinLZ: true,
		CompressPositions:    true,
	})
	for i, d := range docs {
		if err := tw.AddDocument(uint32(i), d); err != nil {
			t.Fatalf("AddDocument(%d): %v", i, err)
		}
	}
	var buf bytes.Buffer
	if _, err := tw.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}
	tr, err := collections.OpenTextV3Reader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("OpenTextV3Reader: %v", err)
	}

	specs := []*ExprSpec{
		{Op: "match_all"},
		{Op: "term", Term: "error"},
		{Op: "term", Term: "cache"},
		{Op: "and", Terms: []string{"failed", "order"}},
		{Op: "or", Terms: []string{"error", "failed", "charging"}},
		{Op: "min_match", MinMatch: 2, Terms: []string{"failed", "order", "cache", "email"}},
		{Op: "not", Include: &ExprSpec{Op: "or", Terms: []string{"error", "failed"}}, Exclude: &ExprSpec{Op: "term", Term: "cache"}},
		{Op: "phrase", Terms: []string{"failed", "to", "place", "order"}, Slop: 0},
		{Op: "phrase", Terms: []string{"a", "a", "b"}, Slop: 0},
		{Op: "phrase", Terms: []string{"post", "to", "email", "service", "expected", "200", "got", "500"}, Slop: 0},
		{Op: "prefix", Pattern: "conn"},
		{Op: "suffix", Pattern: "tion"},
		{Op: "infix", Pattern: "nnec"},
		{Op: "regexp", Pattern: "charg.*"},
		{Op: "regexp", Pattern: "c.che"},
		{Op: "regexp", Pattern: "ord(er|ers)?"},
		{Op: "term", Term: "café"},
	}

	for idx, sp := range specs {
		v3Expr, err := compileExpr(sp)
		if err != nil {
			t.Fatalf("spec %d compileExpr: %v", idx, err)
		}
		wantCount, err := tr.Count(v3Expr)
		if err != nil {
			t.Fatalf("spec %d TextV3 Count: %v", idx, err)
		}

		matcher, err := compileNoIndexMatcher(sp)
		if err != nil {
			t.Fatalf("spec %d compileNoIndexMatcher: %v", idx, err)
		}
		var st noIndexScanState
		matcher.initState(&st)
		var gotCount uint64
		for _, d := range docs {
			if matcher.Match([]byte(d), &st) {
				gotCount++
			}
		}
		if gotCount != wantCount {
			t.Errorf("spec %d (%+v): noIndex count=%d want TextV3 count=%d", idx, sp, gotCount, wantCount)
		}
	}
}
