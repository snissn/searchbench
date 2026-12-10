package main

import (
	"bytes"
	"io"
	"sync/atomic"
	"testing"
)

type countingReaderAt struct {
	ra    io.ReaderAt
	calls atomic.Int64
}

func (c *countingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.calls.Add(1)
	return c.ra.ReadAt(p, off)
}

func buildTestClusteredCols(t *testing.T, input []OTelRow) (*ColsReader, []OTelRow, *countingReaderAt) {
	t.Helper()
	rows := make([]OTelRow, len(input))
	copy(rows, input)
	sortOTelRowsClustered(rows)
	colsBytes, _, _, _, _, err := writeColsAndExtra(rows)
	if err != nil {
		t.Fatalf("writeColsAndExtra: %v", err)
	}
	cra := &countingReaderAt{ra: bytes.NewReader(colsBytes)}
	cr, err := OpenColsReader(cra, int64(len(colsBytes)))
	if err != nil {
		t.Fatalf("OpenColsReader: %v", err)
	}
	cra.calls.Store(0)
	return cr, rows, cra
}

func TestSevTextBoundsAndMonotonicSlicePruning(t *testing.T) {
	base := int64(1758585600_000000000) // minute M
	nextMin := base + 60_000_000_000    // minute M+1

	// Case 1: Clean OTel severity labels (1-to-1 SeverityText -> SeverityNumber).
	cleanInput := []OTelRow{
		{Timestamp: base + 10_000_000_000, ServiceName: "checkout", SeverityText: "TRACE", SeverityNumber: 1, ScopeName: "s1", Body: "t1"},
		{Timestamp: base + 20_000_000_000, ServiceName: "checkout", SeverityText: "INFO", SeverityNumber: 9, ScopeName: "s1", Body: "i1"},
		{Timestamp: base + 30_000_000_000, ServiceName: "checkout", SeverityText: "INFO", SeverityNumber: 9, ScopeName: "s2", Body: "i2"},
		{Timestamp: base + 40_000_000_000, ServiceName: "checkout", SeverityText: "WARN", SeverityNumber: 13, ScopeName: "s1", Body: "w1"},
		{Timestamp: base + 50_000_000_000, ServiceName: "checkout", SeverityText: "ERROR", SeverityNumber: 17, ScopeName: "s1", Body: "e1"},
		{Timestamp: nextMin + 5_000_000_000, ServiceName: "checkout", SeverityText: "INFO", SeverityNumber: 9, ScopeName: "s1", Body: "i3"},
		{Timestamp: nextMin + 15_000_000_000, ServiceName: "checkout", SeverityText: "FATAL", SeverityNumber: 21, ScopeName: "s2", Body: "f1"},
		{Timestamp: nextMin + 25_000_000_000, ServiceName: "frontend", SeverityText: "INFO", SeverityNumber: 9, ScopeName: "s1", Body: "fi1"},
		{Timestamp: nextMin + 35_000_000_000, ServiceName: "frontend", SeverityText: "DEBUG", SeverityNumber: 5, ScopeName: "s1", Body: "fd1"},
	}
	cr, rows, cra := buildTestClusteredCols(t, cleanInput)

	// Verify DictUint8Bounds round-trip.
	if len(cr.sevTextBounds) != len(cr.sevTextDict) {
		t.Fatalf("sevTextBounds length mismatch: bounds=%d dict=%d", len(cr.sevTextBounds), len(cr.sevTextDict))
	}
	wantBounds := map[string][2]uint8{
		"TRACE": {1, 1},
		"DEBUG": {5, 5},
		"INFO":  {9, 9},
		"WARN":  {13, 13},
		"ERROR": {17, 17},
		"FATAL": {21, 21},
	}
	for id, lbl := range cr.sevTextDict {
		wb, ok := wantBounds[lbl]
		if !ok {
			t.Fatalf("unexpected severity label %q", lbl)
		}
		ub := cr.sevTextBounds[id]
		if !ub.Valid || ub.Min != wb[0] || ub.Max != wb[1] {
			t.Fatalf("label %q bounds=%+v want [%d,%d]", lbl, ub, wb[0], wb[1])
		}
	}

	// BuildMonotonicSlices with minSeverity=13 should skip TRACE/DEBUG/INFO and return sevExactSatisfied=true.
	slices, monotonic, sevExact := cr.BuildMonotonicSlices("", false, 0, false, 0, 13)
	if !monotonic {
		t.Fatalf("expected monotonic=true")
	}
	if !sevExact {
		t.Fatalf("expected sevExactSatisfied=true for clean labels at minSeverity=13")
	}
	var covered int
	for _, sl := range slices {
		for docID := sl.MinDoc; docID < sl.MaxDoc; docID++ {
			if rows[docID].SeverityNumber < 13 {
				t.Fatalf("emitted doc %d with SeverityNumber=%d < 13", docID, rows[docID].SeverityNumber)
			}
			covered++
		}
	}
	wantEligible := 0
	for _, r := range rows {
		if r.SeverityNumber >= 13 {
			wantEligible++
		}
	}
	if covered != wantEligible {
		t.Fatalf("covered=%d want %d eligible docs", covered, wantEligible)
	}

	// Service with only INFO/DEBUG ("frontend") should emit 0 slices at minSeverity=13.
	feSlices, _, _ := cr.BuildMonotonicSlices("frontend", false, 0, false, 0, 13)
	if len(feSlices) != 0 {
		t.Fatalf("expected 0 slices for frontend at minSeverity=13, got %d", len(feSlices))
	}

	// Threshold above all severities should emit 0 slices.
	highSlices, _, _ := cr.BuildMonotonicSlices("", false, 0, false, 0, 25)
	if len(highSlices) != 0 {
		t.Fatalf("expected 0 slices at minSeverity=25, got %d", len(highSlices))
	}

	// Fallback when ScopeRuns is omitted still prunes < minSeverity and sets sevExactSatisfied=true.
	crNoScope := *cr
	crNoScope.scopeDocRuns = nil
	slicesNoScope, monoNoScope, exactNoScope := crNoScope.BuildMonotonicSlices("", false, 0, false, 0, 13)
	if monoNoScope {
		t.Fatalf("expected monotonic=false when ScopeRuns omitted")
	}
	if !exactNoScope {
		t.Fatalf("expected sevExactSatisfied=true when ScopeRuns omitted on clean labels")
	}
	coveredNoScope := 0
	for _, sl := range slicesNoScope {
		for docID := sl.MinDoc; docID < sl.MaxDoc; docID++ {
			if rows[docID].SeverityNumber < 13 {
				t.Fatalf("no-scope fallback emitted doc %d with SeverityNumber=%d < 13", docID, rows[docID].SeverityNumber)
			}
			coveredNoScope++
		}
	}
	if coveredNoScope != wantEligible {
		t.Fatalf("no-scope fallback covered=%d want %d", coveredNoScope, wantEligible)
	}

	// Case 2: Mixed SeverityNumbers under a single SeverityText label ("CUSTOM": 9 and 17).
	mixedInput := []OTelRow{
		{Timestamp: base + 10_000_000_000, ServiceName: "checkout", SeverityText: "INFO", SeverityNumber: 9, ScopeName: "s1", Body: "i1"},
		{Timestamp: base + 20_000_000_000, ServiceName: "checkout", SeverityText: "CUSTOM", SeverityNumber: 9, ScopeName: "s1", Body: "c1"},
		{Timestamp: base + 30_000_000_000, ServiceName: "checkout", SeverityText: "CUSTOM", SeverityNumber: 17, ScopeName: "s1", Body: "c2"},
		{Timestamp: base + 40_000_000_000, ServiceName: "checkout", SeverityText: "ERROR", SeverityNumber: 17, ScopeName: "s1", Body: "e1"},
	}
	crMix, mixRows, _ := buildTestClusteredCols(t, mixedInput)
	for id, lbl := range crMix.sevTextDict {
		if lbl == "CUSTOM" {
			ub := crMix.sevTextBounds[id]
			if !ub.Valid || ub.Min != 9 || ub.Max != 17 {
				t.Fatalf("CUSTOM bounds=%+v want [9,17]", ub)
			}
		}
	}

	// At minSeverity=13: INFO is skipped, CUSTOM spans [9,17] so it MUST be emitted with sevExactSatisfied=false.
	mixSlices, mixMono, mixExact := crMix.BuildMonotonicSlices("", false, 0, false, 0, 13)
	if !mixMono {
		t.Fatalf("expected monotonic=true for mixedInput")
	}
	if mixExact {
		t.Fatalf("expected sevExactSatisfied=false when CUSTOM spans [9,17] across minSeverity=13")
	}
	mixCovered := 0
	for _, sl := range mixSlices {
		for docID := sl.MinDoc; docID < sl.MaxDoc; docID++ {
			sevID, ok := crMix.NewQuerySession().SeverityTextID(docID)
			if !ok {
				t.Fatalf("SeverityTextID(%d) failed", docID)
			}
			if crMix.sevTextDict[sevID] == "INFO" {
				t.Fatalf("INFO doc %d should have been skipped", docID)
			}
			mixCovered++
		}
	}
	if mixCovered != 3 {
		t.Fatalf("mixCovered=%d want 3 (2 CUSTOM + 1 ERROR)", mixCovered)
	}

	// At minSeverity=9: INFO=[9,9], CUSTOM=[9,17], ERROR=[17,17] -> all min >= 9 -> sevExactSatisfied=true!
	_, _, mixExact9 := crMix.BuildMonotonicSlices("", false, 0, false, 0, 9)
	if !mixExact9 {
		t.Fatalf("expected sevExactSatisfied=true at minSeverity=9 when all Min >= 9")
	}

	// Verify buildSplitExecOpts skips frontend (all < 13) and executes with 0 ReadAt calls on clean labels.
	{
		sess := cr.NewQuerySession()
		defer sess.Close()
		_, ok := buildSplitExecOpts(cr, sess, &QuerySpec{Service: "frontend", MinSeverity: 13}, false, 0, false, 0)
		if ok {
			t.Fatalf("expected buildSplitExecOpts to skip frontend at minSeverity=13")
		}
	}
	{
		cra.calls.Store(0)
		sess := cr.NewQuerySession()
		defer sess.Close()
		opts, ok := buildSplitExecOpts(cr, sess, &QuerySpec{MinSeverity: 13}, false, 0, false, 0)
		if !ok {
			t.Fatalf("expected buildSplitExecOpts ok=true for cleanInput at minSeverity=13")
		}
		matched := 0
		maxDoc := cr.rowCount
		if opts.HasMaxDoc && opts.MaxDoc < maxDoc {
			maxDoc = opts.MaxDoc
		}
		for docID := opts.MinDoc; docID < maxDoc; docID++ {
			if opts.Filter == nil || opts.Filter(docID) {
				matched++
			}
		}
		if matched != wantEligible {
			t.Fatalf("buildSplitExecOpts clean matched=%d want %d", matched, wantEligible)
		}
		if gotReads := cra.calls.Load(); gotReads != 0 {
			t.Fatalf("expected 0 ReadAt calls on clean labels, got %d", gotReads)
		}
	}
	// Verify buildSplitExecOpts falls back to SeverityNumber blocks on mixed CUSTOM label and matches exact docs.
	{
		sess := crMix.NewQuerySession()
		defer sess.Close()
		opts, ok := buildSplitExecOpts(crMix, sess, &QuerySpec{MinSeverity: 13}, false, 0, false, 0)
		if !ok {
			t.Fatalf("expected buildSplitExecOpts ok=true for mixedInput at minSeverity=13")
		}
		matched := 0
		maxDoc := crMix.rowCount
		if opts.HasMaxDoc && opts.MaxDoc < maxDoc {
			maxDoc = opts.MaxDoc
		}
		for docID := opts.MinDoc; docID < maxDoc; docID++ {
			if opts.Filter == nil || opts.Filter(docID) {
				if mixRows[docID].SeverityNumber < 13 {
					t.Fatalf("buildSplitExecOpts matched doc %d with SeverityNumber=%d < 13", docID, mixRows[docID].SeverityNumber)
				}
				matched++
			}
		}
		if matched != 2 {
			t.Fatalf("buildSplitExecOpts mixed matched=%d want 2", matched)
		}
	}
}
