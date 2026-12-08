package main

import (
	"bytes"
	"fmt"
	"reflect"
	"sync"
	"testing"
)

func TestColsAndExtraLosslessRoundTrip(t *testing.T) {
	sb := newSplitBuffer(64)
	input := []OTelRow{
		{
			Timestamp:          1758585600_000000000,
			TimestampTime:      1758585600_000,
			TraceId:            "0ce994d55ca67ef4890f49805d0f379a",
			SpanId:             "63cdb589056ff454",
			TraceFlags:         1,
			SeverityText:       "error",
			SeverityNumber:     17,
			ServiceName:        "frontend",
			Body:               "Failed to place order",
			ResourceSchemaUrl:  "https://opentelemetry.io/schemas/1.21.0",
			ResourceAttributes: map[string]string{"host.arch": "amd64", "host.name": "fe-1"},
			ScopeSchemaUrl:     "",
			ScopeName:          "node-logger",
			ScopeVersion:       "1.19.0",
			ScopeAttributes:    map[string]string{},
			LogAttributes:      map[string]string{"email": "a@example.com", "error.code": "13"},
		},
		{
			Timestamp:          1758585600_500000000,
			TimestampTime:      1758585600_000,
			TraceId:            "0ce994d55ca67ef4890f49805d0f379a", // repeated
			SpanId:             "63cdb589056ff454",                 // repeated
			TraceFlags:         0,
			SeverityText:       "info",
			SeverityNumber:     9,
			ServiceName:        "frontend",
			Body:               "Retrying order",
			ResourceSchemaUrl:  "https://opentelemetry.io/schemas/1.21.0",
			ResourceAttributes: map[string]string{"host.arch": "amd64", "host.name": "fe-1"},
			ScopeSchemaUrl:     "https://scope/1",
			ScopeName:          "go-logger",
			ScopeVersion:       "",
			ScopeAttributes:    map[string]string{"scope.k": "scope.v"},
			LogAttributes:      map[string]string{"email": "a@example.com", "error.code": "13"},
		},
		{
			Timestamp:          1758585660_000000000,
			TimestampTime:      1758585660_000,
			TraceId:            "NOT-HEX-UPPER-OR-CUSTOM-TRACE", // raw fallback
			SpanId:             "",                              // empty
			TraceFlags:         2,
			SeverityText:       "warn",
			SeverityNumber:     13,
			ServiceName:        "checkout",
			Body:               "",
			ResourceSchemaUrl:  "",
			ResourceAttributes: map[string]string{},
			ScopeSchemaUrl:     "",
			ScopeName:          "",
			ScopeVersion:       "2.0.0",
			ScopeAttributes:    nil,
			LogAttributes:      map[string]string{"custom": "val", "z": "1"},
		},
	}

	var keyBuf []string
	for i := range input {
		keyBuf = sb.addRow(&input[i], keyBuf)
	}

	colsBytes, extraBytes, _, _, _, err := writeColsAndExtra(sb)
	if err != nil {
		t.Fatalf("writeColsAndExtra: %v", err)
	}

	cr, err := OpenColsReader(bytes.NewReader(colsBytes), int64(len(colsBytes)))
	if err != nil {
		t.Fatalf("OpenColsReader: %v", err)
	}
	if cr.Footer.DictBlockRows != dictBlockRows {
		t.Fatalf("DictBlockRows=%d want %d", cr.Footer.DictBlockRows, dictBlockRows)
	}
	if cr.Footer.ScopeWidth != 1 {
		t.Fatalf("ScopeWidth=%d want 1", cr.Footer.ScopeWidth)
	}

	er, err := OpenExtraReader(bytes.NewReader(extraBytes), int64(len(extraBytes)))
	if err != nil {
		t.Fatalf("OpenExtraReader: %v", err)
	}

	// Verify cols with both flat prefetch and lazy fallback, concurrently for -race.
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(usePrefetch bool) {
			defer wg.Done()
			sess := cr.NewQuerySession()
			if usePrefetch {
				if err := sess.PrefetchSeverityText(0, uint32(len(input)), true); err != nil {
					t.Errorf("PrefetchSeverityText: %v", err)
					return
				}
				if err := sess.PrefetchScopeName(0, uint32(len(input)), true); err != nil {
					t.Errorf("PrefetchScopeName: %v", err)
					return
				}
			}
			for i, want := range input {
				docID := uint32(i)
				ts, ok := sess.Timestamp(docID)
				if !ok || ts != want.Timestamp {
					t.Errorf("row %d ts=%d ok=%v want %d", i, ts, ok, want.Timestamp)
				}
				sevID, ok := sess.SeverityTextID(docID)
				if !ok || cr.Footer.SeverityTextDict[sevID] != want.SeverityText {
					t.Errorf("row %d sev=%q want %q", i, cr.Footer.SeverityTextDict[sevID], want.SeverityText)
				}
				scID, ok := sess.ScopeNameID(docID)
				if !ok || cr.Footer.ScopeNameDict[scID] != want.ScopeName {
					t.Errorf("row %d scope=%q want %q", i, cr.Footer.ScopeNameDict[scID], want.ScopeName)
				}
				sevNum, ok := sess.SeverityNumber(docID)
				if !ok || sevNum != want.SeverityNumber {
					t.Errorf("row %d sevNum=%d want %d", i, sevNum, want.SeverityNumber)
				}
				body, err := sess.Body(docID)
				if err != nil || body != want.Body {
					t.Errorf("row %d body=%q err=%v want %q", i, body, err, want.Body)
				}
			}
		}(g%2 == 0)
	}
	wg.Wait()

	// Verify all 10 extra columns round-trip losslessly.
	for i, want := range input {
		got, err := er.ReadRow(uint32(i))
		if err != nil {
			t.Fatalf("ReadRow(%d): %v", i, err)
		}
		if got.TimestampTime != want.TimestampTime {
			t.Fatalf("row %d TimestampTime=%d want %d", i, got.TimestampTime, want.TimestampTime)
		}
		if got.TraceId != want.TraceId {
			t.Fatalf("row %d TraceId=%q want %q", i, got.TraceId, want.TraceId)
		}
		if got.SpanId != want.SpanId {
			t.Fatalf("row %d SpanId=%q want %q", i, got.SpanId, want.SpanId)
		}
		if got.TraceFlags != want.TraceFlags {
			t.Fatalf("row %d TraceFlags=%d want %d", i, got.TraceFlags, want.TraceFlags)
		}
		if got.ResourceSchemaUrl != want.ResourceSchemaUrl {
			t.Fatalf("row %d ResourceSchemaUrl=%q want %q", i, got.ResourceSchemaUrl, want.ResourceSchemaUrl)
		}
		if got.ScopeSchemaUrl != want.ScopeSchemaUrl {
			t.Fatalf("row %d ScopeSchemaUrl=%q want %q", i, got.ScopeSchemaUrl, want.ScopeSchemaUrl)
		}
		if got.ScopeVersion != want.ScopeVersion {
			t.Fatalf("row %d ScopeVersion=%q want %q", i, got.ScopeVersion, want.ScopeVersion)
		}
		wantRA := want.ResourceAttributes
		if wantRA == nil {
			wantRA = map[string]string{}
		}
		if !reflect.DeepEqual(got.ResourceAttributes, wantRA) {
			t.Fatalf("row %d ResourceAttributes=%v want %v", i, got.ResourceAttributes, wantRA)
		}
		wantSA := want.ScopeAttributes
		if wantSA == nil {
			wantSA = map[string]string{}
		}
		if !reflect.DeepEqual(got.ScopeAttributes, wantSA) {
			t.Fatalf("row %d ScopeAttributes=%v want %v", i, got.ScopeAttributes, wantSA)
		}
		wantLA := want.LogAttributes
		if wantLA == nil {
			wantLA = map[string]string{}
		}
		if !reflect.DeepEqual(got.LogAttributes, wantLA) {
			t.Fatalf("row %d LogAttributes=%v want %v", i, got.LogAttributes, wantLA)
		}
	}
}

func TestWideDictWidth16RoundTrip(t *testing.T) {
	sb := newSplitBuffer(300)
	var keyBuf []string
	for i := 0; i < 300; i++ {
		r := OTelRow{
			Timestamp:    int64(1758585600_000000000 + i),
			ServiceName:  "svc",
			SeverityText: fmt.Sprintf("sev-%03d", i),
			ScopeName:    fmt.Sprintf("scope-%03d", i),
			TraceId:      fmt.Sprintf("%032x", i),
			SpanId:       fmt.Sprintf("%016x", i),
			LogAttributes: map[string]string{
				"k": fmt.Sprintf("unique-val-%d", i),
			},
		}
		keyBuf = sb.addRow(&r, keyBuf)
	}
	colsBytes, extraBytes, _, _, _, err := writeColsAndExtra(sb)
	if err != nil {
		t.Fatalf("writeColsAndExtra: %v", err)
	}
	cr, err := OpenColsReader(bytes.NewReader(colsBytes), int64(len(colsBytes)))
	if err != nil {
		t.Fatalf("OpenColsReader: %v", err)
	}
	if cr.Footer.SevTextWidth != 2 || cr.Footer.ScopeWidth != 2 {
		t.Fatalf("expected width=2 for 300 unique values, got sev=%d scope=%d", cr.Footer.SevTextWidth, cr.Footer.ScopeWidth)
	}
	sess := cr.NewQuerySession()
	if err := sess.PrefetchSeverityText(0, 300, true); err != nil {
		t.Fatalf("PrefetchSeverityText: %v", err)
	}
	if err := sess.PrefetchScopeName(0, 300, true); err != nil {
		t.Fatalf("PrefetchScopeName: %v", err)
	}
	er, err := OpenExtraReader(bytes.NewReader(extraBytes), int64(len(extraBytes)))
	if err != nil {
		t.Fatalf("OpenExtraReader: %v", err)
	}
	for i := 0; i < 300; i++ {
		sevID, ok := sess.SeverityTextID(uint32(i))
		if !ok || cr.Footer.SeverityTextDict[sevID] != fmt.Sprintf("sev-%03d", i) {
			t.Fatalf("row %d sev mismatch", i)
		}
		scID, ok := sess.ScopeNameID(uint32(i))
		if !ok || cr.Footer.ScopeNameDict[scID] != fmt.Sprintf("scope-%03d", i) {
			t.Fatalf("row %d scope mismatch", i)
		}
		ex, err := er.ReadRow(uint32(i))
		if err != nil {
			t.Fatalf("ReadRow(%d): %v", i, err)
		}
		if ex.TraceId != fmt.Sprintf("%032x", i) || ex.SpanId != fmt.Sprintf("%016x", i) {
			t.Fatalf("row %d hex mismatch: %q %q", i, ex.TraceId, ex.SpanId)
		}
		if ex.LogAttributes["k"] != fmt.Sprintf("unique-val-%d", i) {
			t.Fatalf("row %d logAttr mismatch: %v", i, ex.LogAttributes)
		}
	}
}

func TestPerf5MinLZMinuteRunsAndPool(t *testing.T) {
	// Build a multi-service, multi-minute split spanning > 2 fast blocks (150k rows
	// would be slow, so we test MinuteRuns + MinLZ + pool directly with realistic
	// multi-minute data and test TsBlocks tightening with synthetic blocks).
	sb := newSplitBuffer(1000)
	baseTs := int64(1758585600_000000000) // exact minute boundary
	var keyBuf []string
	// Service A: minutes 0, 1, 2 (sorted DESC as load.go does)
	for m := int64(2); m >= 0; m-- {
		for j := 0; j < 100; j++ {
			r := OTelRow{
				Timestamp:      baseTs + m*60_000_000_000 + int64(99-j)*1_000_000,
				ServiceName:    "svc-a",
				SeverityText:   fmt.Sprintf("sev-%d", j%5),
				SeverityNumber: uint8(1 + (j % 20)),
				ScopeName:      fmt.Sprintf("scope-%d", j%7),
				Body:           fmt.Sprintf("msg %d %d", m, j),
			}
			keyBuf = sb.addRow(&r, keyBuf)
		}
	}
	// Service B: minutes 3, 1 (sorted DESC)
	for _, m := range []int64{3, 1} {
		for j := 0; j < 80; j++ {
			r := OTelRow{
				Timestamp:      baseTs + m*60_000_000_000 + int64(79-j)*1_000_000,
				ServiceName:    "svc-b",
				SeverityText:   fmt.Sprintf("sev-%d", j%5),
				SeverityNumber: uint8(1 + (j % 20)),
				ScopeName:      fmt.Sprintf("scope-%d", j%7),
				Body:           fmt.Sprintf("msg-b %d %d", m, j),
			}
			keyBuf = sb.addRow(&r, keyBuf)
		}
	}

	colsBytes, _, _, _, _, err := writeColsAndExtra(sb)
	if err != nil {
		t.Fatalf("writeColsAndExtra: %v", err)
	}
	cr, err := OpenColsReader(bytes.NewReader(colsBytes), int64(len(colsBytes)))
	if err != nil {
		t.Fatalf("OpenColsReader: %v", err)
	}

	// Verify MinLZ codec flags and ZSTD for Body.
	if cr.Footer.TsCodec != codecMinLZ || cr.Footer.SevTextCodec != codecMinLZ ||
		cr.Footer.SevNumCodec != codecMinLZ || cr.Footer.ScopeCodec != codecMinLZ {
		t.Fatalf("expected MinLZ for fast columns, got ts=%d sevTxt=%d sevNum=%d scope=%d",
			cr.Footer.TsCodec, cr.Footer.SevTextCodec, cr.Footer.SevNumCodec, cr.Footer.ScopeCodec)
	}
	if cr.Footer.BodyCodec != codecZSTD {
		t.Fatalf("expected ZSTD for Body, got %d", cr.Footer.BodyCodec)
	}

	// Verify MinuteRuns RLE (5 runs: svc-a min 2,1,0 + svc-b min 3,1) and no MinuteBlocks.
	if len(cr.Footer.MinuteBlocks) != 0 {
		t.Fatalf("expected no MinuteBlocks for new splits, got %d", len(cr.Footer.MinuteBlocks))
	}
	if len(cr.Footer.MinuteRuns) != 5 {
		t.Fatalf("MinuteRuns len=%d want 5: %+v", len(cr.Footer.MinuteRuns), cr.Footer.MinuteRuns)
	}

	// Verify monotonic forward + non-monotonic backward MinuteBucket lookups.
	sess := cr.NewQuerySession()
	defer sess.Close()
	if err := sess.PrefetchMinute(0, cr.Footer.RowCount, true); err != nil {
		t.Fatalf("PrefetchMinute: %v", err)
	}
	for i := uint32(0); i < cr.Footer.RowCount; i++ {
		gotMin, ok := sess.MinuteBucket(i)
		if !ok {
			t.Fatalf("MinuteBucket(%d) failed: %v", i, sess.Err())
		}
		ts, ok := sess.Timestamp(i)
		if !ok {
			t.Fatalf("Timestamp(%d) failed: %v", i, sess.Err())
		}
		wantMin := uint32(tsToMinute(ts))
		if gotMin != wantMin {
			t.Fatalf("doc %d MinuteBucket=%d want %d", i, gotMin, wantMin)
		}
	}
	// Backward seek test
	for i := int(cr.Footer.RowCount) - 1; i >= 0; i -= 17 {
		docID := uint32(i)
		gotMin, ok := sess.MinuteBucket(docID)
		ts, _ := sess.Timestamp(docID)
		if !ok || gotMin != uint32(tsToMinute(ts)) {
			t.Fatalf("backward seek doc %d MinuteBucket=%d want %d", docID, gotMin, tsToMinute(ts))
		}
	}

	// Verify sync.Pool lifecycle under concurrent sessions (-race).
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for iter := 0; iter < 10; iter++ {
				s := cr.NewQuerySession()
				if err := s.PrefetchSeverityText(0, cr.Footer.RowCount, true); err != nil {
					t.Errorf("PrefetchSeverityText: %v", err)
					s.Close()
					return
				}
				if err := s.PrefetchScopeName(0, cr.Footer.RowCount, true); err != nil {
					t.Errorf("PrefetchScopeName: %v", err)
					s.Close()
					return
				}
				for doc := uint32(0); doc < cr.Footer.RowCount; doc++ {
					if _, ok := s.SeverityTextID(doc); !ok {
						t.Errorf("SeverityTextID(%d) failed", doc)
						s.Close()
						return
					}
					if _, ok := s.ScopeNameID(doc); !ok {
						t.Errorf("ScopeNameID(%d) failed", doc)
						s.Close()
						return
					}
				}
				s.Close()
				if s.sevTxtFlatU8 != nil || s.scopeFlatU8 != nil {
					t.Errorf("Close did not clear flat slices")
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestTsBlocksTighteningAndHeadBlocksPrefetch(t *testing.T) {
	// Synthetic ColsReader with 1 service spanning 5 TsBlocks of 1000 rows each
	// sorted by Timestamp DESC:
	//   blk 0 [0..1000):    ts [5000..4001]
	//   blk 1 [1000..2000): ts [4000..3001]
	//   blk 2 [2000..3000): ts [3000..2001]
	//   blk 3 [3000..4000): ts [2000..1001]
	//   blk 4 [4000..5000): ts [1000..1]
	sr := ServiceRange{
		Name:   "frontend",
		MinDoc: 0,
		MaxDoc: 5000,
		MinTs:  1,
		MaxTs:  5000,
	}
	cr := &ColsReader{
		Footer: ColsFooter{
			RowCount:      5000,
			MinTimestamp:  1,
			MaxTimestamp:  5000,
			FastBlockRows: 1000,
			Services:      []ServiceRange{sr},
			TsBlocks: []BlockRef{
				{Offset: 0, Length: 100, MinTs: 4001, MaxTs: 5000},
				{Offset: 100, Length: 100, MinTs: 3001, MaxTs: 4000},
				{Offset: 200, Length: 100, MinTs: 2001, MaxTs: 3000},
				{Offset: 300, Length: 100, MinTs: 1001, MaxTs: 2000},
				{Offset: 400, Length: 100, MinTs: 1, MaxTs: 1000},
			},
		},
		serviceMap: map[string]ServiceRange{"frontend": sr},
	}

	// Query window [1500, 3500] overlaps only blks 1, 2, 3 -> [1000, 4000), MaxScore = min(3500, 4000) = 3500.
	slices := buildRecentSlices(cr, "", true, 1500, true, 3500)
	if len(slices) != 1 {
		t.Fatalf("slices len=%d want 1", len(slices))
	}
	if slices[0].MinDoc != 1000 || slices[0].MaxDoc != 4000 {
		t.Fatalf("tightened range=[%d,%d) want [1000,4000)", slices[0].MinDoc, slices[0].MaxDoc)
	}
	if slices[0].MaxScore != 3500 {
		t.Fatalf("MaxScore=%d want 3500", slices[0].MaxScore)
	}

	// Query window [1500, 2900] without maxTs above blk 2: overlaps blks 2, 3 -> [2000, 4000), MaxScore = 2900.
	// Query window with only maxTs=2500: overlaps blks 2, 3, 4 -> [2000, 5000), MaxScore = 2500.
	slices2 := buildRecentSlices(cr, "frontend", false, 0, true, 2500)
	if len(slices2) != 1 || slices2[0].MinDoc != 2000 || slices2[0].MaxDoc != 5000 || slices2[0].MaxScore != 2500 {
		t.Fatalf("slices2=%+v want [2000,5000) MaxScore=2500", slices2)
	}

	// tsBlockMatch classification for [1500, 3500]:
	// blk 0 -> -1, blk 1 -> 0 (straddles 3500), blk 2 -> +1 (fully inside), blk 3 -> 0 (straddles 1500), blk 4 -> -1.
	wantMatch := []int{-1, 0, 1, 0, -1}
	for b, want := range wantMatch {
		if got := cr.tsBlockMatch(b, true, 1500, true, 3500); got != want {
			t.Fatalf("tsBlockMatch(blk=%d)=%d want %d", b, got, want)
		}
	}

	// collectSlicePrefetchBlocks: span of blks [1..3] is 300 bytes <= 2 MiB -> all 3 blocks [1, 2, 3].
	bulk := collectSlicePrefetchBlocks(5000, 1000, cr.Footer.TsBlocks, slices, maxSliceBulkPrefetchBytes)
	if !reflect.DeepEqual(bulk, []int{1, 2, 3}) {
		t.Fatalf("hybrid bulk blocks = %v want [1 2 3]", bulk)
	}
	// When span > threshold (e.g. threshold=200 bytes < 300 bytes), cap to first 2 head blocks [1, 2].
	head := collectSlicePrefetchBlocks(5000, 1000, cr.Footer.TsBlocks, slices, 200)
	if !reflect.DeepEqual(head, []int{1, 2}) {
		t.Fatalf("hybrid capped head blocks = %v want [1 2]", head)
	}
}
