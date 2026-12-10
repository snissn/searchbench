package main

import (
	"bytes"
	"fmt"
	"reflect"
	"sort"
	"sync"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
)

type OTelRow struct {
	Timestamp          int64             `parquet:"Timestamp"`
	TimestampTime      int64             `parquet:"TimestampTime"`
	TraceId            string            `parquet:"TraceId"`
	SpanId             string            `parquet:"SpanId"`
	TraceFlags         uint8             `parquet:"TraceFlags"`
	SeverityText       string            `parquet:"SeverityText"`
	SeverityNumber     uint8             `parquet:"SeverityNumber"`
	ServiceName        string            `parquet:"ServiceName"`
	Body               string            `parquet:"Body"`
	ResourceSchemaUrl  string            `parquet:"ResourceSchemaUrl"`
	ResourceAttributes map[string]string `parquet:"ResourceAttributes"`
	ScopeSchemaUrl     string            `parquet:"ScopeSchemaUrl"`
	ScopeName          string            `parquet:"ScopeName"`
	ScopeVersion       string            `parquet:"ScopeVersion"`
	ScopeAttributes    map[string]string `parquet:"ScopeAttributes"`
	LogAttributes      map[string]string `parquet:"LogAttributes"`
}

func sortOTelRowsClustered(rows []OTelRow) {
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].ServiceName != rows[j].ServiceName {
			return rows[i].ServiceName < rows[j].ServiceName
		}
		mi, mj := tsToMinute(rows[i].Timestamp), tsToMinute(rows[j].Timestamp)
		if mi != mj {
			return mi > mj
		}
		if rows[i].SeverityText != rows[j].SeverityText {
			return rows[i].SeverityText < rows[j].SeverityText
		}
		if rows[i].ScopeName != rows[j].ScopeName {
			return rows[i].ScopeName < rows[j].ScopeName
		}
		return rows[i].Timestamp > rows[j].Timestamp
	})
}

func writeColsAndExtra(rows []OTelRow) (colsBytes, extraBytes []byte, services []string, minTs, maxTs int64, err error) {
	n := len(rows)
	cw, err := collections.NewColumnSplitWriter(collections.ColumnSplitWriterOptions{
		Schema:    otelHotSchema(false),
		BlockRows: colsBlockRows,
	})
	if err != nil {
		return nil, nil, nil, 0, 0, err
	}
	ew, err := collections.NewColumnSplitWriter(collections.ColumnSplitWriterOptions{
		Schema:       otelColdSchema(),
		BlockRows:    colsBlockRows,
		CodecProfile: collections.AutoCodecDensity,
	})
	if err != nil {
		return nil, nil, nil, 0, 0, err
	}

	tsVals := make([]int64, n)
	sevTexts := make([]string, n)
	sevNums := make([]uint8, n)
	svcNames := make([]string, n)
	scopeNames := make([]string, n)
	bodies := make([]string, n)
	tsTimes := make([]int64, n)
	traceIDs := make([]string, n)
	spanIDs := make([]string, n)
	traceFlags := make([]uint8, n)
	resSchemas := make([]string, n)
	resAttrs := make([]map[string]string, n)
	scopeSchemas := make([]string, n)
	scopeVersions := make([]string, n)
	scopeAttrs := make([]map[string]string, n)
	logAttrs := make([]map[string]string, n)
	svcSeen := make(map[string]struct{}, 16)

	for i := range rows {
		r := &rows[i]
		tsVals[i] = r.Timestamp
		sevTexts[i] = r.SeverityText
		sevNums[i] = r.SeverityNumber
		svcNames[i] = r.ServiceName
		scopeNames[i] = r.ScopeName
		bodies[i] = r.Body
		tsTimes[i] = r.TimestampTime
		traceIDs[i] = r.TraceId
		spanIDs[i] = r.SpanId
		traceFlags[i] = r.TraceFlags
		resSchemas[i] = r.ResourceSchemaUrl
		resAttrs[i] = r.ResourceAttributes
		scopeSchemas[i] = r.ScopeSchemaUrl
		scopeVersions[i] = r.ScopeVersion
		scopeAttrs[i] = r.ScopeAttributes
		logAttrs[i] = r.LogAttributes
		if i == 0 || r.Timestamp < minTs {
			minTs = r.Timestamp
		}
		if i == 0 || r.Timestamp > maxTs {
			maxTs = r.Timestamp
		}
		if r.ServiceName != "" {
			if _, ok := svcSeen[r.ServiceName]; !ok {
				svcSeen[r.ServiceName] = struct{}{}
				services = append(services, r.ServiceName)
			}
		}
	}
	sort.Strings(services)

	for _, fn := range []func() error{
		func() error { return cw.AppendInt64(0, tsVals) },
		func() error { return cw.AppendDictString(1, sevTexts) },
		func() error { return cw.AppendUint8(2, sevNums) },
		func() error { return cw.AppendDictString(3, svcNames) },
		func() error { return cw.AppendDictString(4, scopeNames) },
		func() error { return cw.AppendString(5, bodies) },
		func() error { return ew.AppendInt64(0, tsTimes) },
		func() error { return ew.AppendString(1, traceIDs) },
		func() error { return ew.AppendString(2, spanIDs) },
		func() error { return ew.AppendUint8(3, traceFlags) },
		func() error { return ew.AppendDictString(4, resSchemas) },
		func() error { return ew.AppendStringMap(5, resAttrs) },
		func() error { return ew.AppendDictString(6, scopeSchemas) },
		func() error { return ew.AppendDictString(7, scopeVersions) },
		func() error { return ew.AppendStringMap(8, scopeAttrs) },
		func() error { return ew.AppendStringMap(9, logAttrs) },
	} {
		if err := fn(); err != nil {
			return nil, nil, nil, 0, 0, err
		}
	}

	var cbuf, ebuf bytes.Buffer
	if _, err := cw.Finish(&cbuf); err != nil {
		return nil, nil, nil, 0, 0, err
	}
	if _, err := ew.Finish(&ebuf); err != nil {
		return nil, nil, nil, 0, 0, err
	}
	return cbuf.Bytes(), ebuf.Bytes(), services, minTs, maxTs, nil
}

func TestColsAndExtraLosslessRoundTrip(t *testing.T) {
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

	colsBytes, extraBytes, _, _, _, err := writeColsAndExtra(input)
	if err != nil {
		t.Fatalf("writeColsAndExtra: %v", err)
	}

	cr, err := OpenColsReader(bytes.NewReader(colsBytes), int64(len(colsBytes)))
	if err != nil {
		t.Fatalf("OpenColsReader: %v", err)
	}
	if cr.cs.BlockRows() != colsBlockRows {
		t.Fatalf("BlockRows=%d want %d", cr.cs.BlockRows(), colsBlockRows)
	}
	scopeMeta, ok := cr.cs.ColumnMetaByName(colNameScopeName)
	if !ok || scopeMeta.DictIDWidth != 1 {
		t.Fatalf("ScopeWidth=%d ok=%v want 1", scopeMeta.DictIDWidth, ok)
	}

	er, err := OpenExtraReader(bytes.NewReader(extraBytes), int64(len(extraBytes)))
	if err != nil {
		t.Fatalf("OpenExtraReader: %v", err)
	}

	// Verify cols with both prefetch and lazy fallback, concurrently for -race.
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(usePrefetch bool) {
			defer wg.Done()
			sess := cr.NewQuerySession()
			defer sess.Close()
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
				if !ok || cr.sevTextDict[sevID] != want.SeverityText {
					t.Errorf("row %d sev=%q want %q", i, cr.sevTextDict[sevID], want.SeverityText)
				}
				scID, ok := sess.ScopeNameID(docID)
				if !ok || cr.scopeNameDict[scID] != want.ScopeName {
					t.Errorf("row %d scope=%q want %q", i, cr.scopeNameDict[scID], want.ScopeName)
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
	rows := make([]OTelRow, 300)
	for i := 0; i < 300; i++ {
		rows[i] = OTelRow{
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
	}
	colsBytes, extraBytes, _, _, _, err := writeColsAndExtra(rows)
	if err != nil {
		t.Fatalf("writeColsAndExtra: %v", err)
	}
	cr, err := OpenColsReader(bytes.NewReader(colsBytes), int64(len(colsBytes)))
	if err != nil {
		t.Fatalf("OpenColsReader: %v", err)
	}
	sevMeta, _ := cr.cs.ColumnMetaByName(colNameSeverityText)
	scopeMeta, _ := cr.cs.ColumnMetaByName(colNameScopeName)
	if sevMeta.DictIDWidth != 2 || scopeMeta.DictIDWidth != 2 {
		t.Fatalf("expected width=2 for 300 unique values, got sev=%d scope=%d", sevMeta.DictIDWidth, scopeMeta.DictIDWidth)
	}
	sess := cr.NewQuerySession()
	defer sess.Close()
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
	exSess := er.cs.NewSession()
	for i := 0; i < 300; i++ {
		sevID, ok := sess.SeverityTextID(uint32(i))
		if !ok || cr.sevTextDict[sevID] != fmt.Sprintf("sev-%03d", i) {
			t.Fatalf("row %d sev mismatch", i)
		}
		scID, ok := sess.ScopeNameID(uint32(i))
		if !ok || cr.scopeNameDict[scID] != fmt.Sprintf("scope-%03d", i) {
			t.Fatalf("row %d scope mismatch", i)
		}
		ex, err := er.ReadRowWithSession(exSess, uint32(i))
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
	baseTs := int64(1758585600_000000000) // exact minute boundary
	rows := make([]OTelRow, 0, 460)
	// Service A: minutes 2, 1, 0 (sorted DESC)
	for m := int64(2); m >= 0; m-- {
		for j := 0; j < 100; j++ {
			rows = append(rows, OTelRow{
				Timestamp:      baseTs + m*60_000_000_000 + int64(99-j)*1_000_000,
				ServiceName:    "svc-a",
				SeverityText:   fmt.Sprintf("sev-%d", j%5),
				SeverityNumber: uint8(1 + (j % 20)),
				ScopeName:      fmt.Sprintf("scope-%d", j%7),
				Body:           fmt.Sprintf("msg %d %d", m, j),
			})
		}
	}
	// Service B: minutes 3, 1 (sorted DESC)
	for _, m := range []int64{3, 1} {
		for j := 0; j < 80; j++ {
			rows = append(rows, OTelRow{
				Timestamp:      baseTs + m*60_000_000_000 + int64(79-j)*1_000_000,
				ServiceName:    "svc-b",
				SeverityText:   fmt.Sprintf("sev-%d", j%5),
				SeverityNumber: uint8(1 + (j % 20)),
				ScopeName:      fmt.Sprintf("scope-%d", j%7),
				Body:           fmt.Sprintf("msg-b %d %d", m, j),
			})
		}
	}

	colsBytes, _, _, _, _, err := writeColsAndExtra(rows)
	if err != nil {
		t.Fatalf("writeColsAndExtra: %v", err)
	}
	cr, err := OpenColsReader(bytes.NewReader(colsBytes), int64(len(colsBytes)))
	if err != nil {
		t.Fatalf("OpenColsReader: %v", err)
	}

	// Verify MinuteRuns RLE (5 runs: svc-a min 2,1,0 + svc-b min 3,1).
	if len(cr.minuteDocRuns) != 5 {
		t.Fatalf("minuteDocRuns len=%d want 5: %+v", len(cr.minuteDocRuns), cr.minuteDocRuns)
	}

	// Verify monotonic forward + non-monotonic backward MinuteBucket lookups.
	sess := cr.NewQuerySession()
	defer sess.Close()
	if err := sess.PrefetchMinute(0, cr.rowCount, true); err != nil {
		t.Fatalf("PrefetchMinute: %v", err)
	}
	for i := uint32(0); i < cr.rowCount; i++ {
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
	for i := int(cr.rowCount) - 1; i >= 0; i -= 17 {
		docID := uint32(i)
		gotMin, ok := sess.MinuteBucket(docID)
		ts, _ := sess.Timestamp(docID)
		if !ok || gotMin != uint32(tsToMinute(ts)) {
			t.Fatalf("backward seek doc %d MinuteBucket=%d want %d", docID, gotMin, tsToMinute(ts))
		}
	}

	// Verify concurrent ColumnSplitSession lifecycle under -race.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for iter := 0; iter < 10; iter++ {
				s := cr.NewQuerySession()
				if err := s.PrefetchSeverityText(0, cr.rowCount, true); err != nil {
					t.Errorf("PrefetchSeverityText: %v", err)
					s.Close()
					return
				}
				if err := s.PrefetchScopeName(0, cr.rowCount, true); err != nil {
					t.Errorf("PrefetchScopeName: %v", err)
					s.Close()
					return
				}
				for doc := uint32(0); doc < cr.rowCount; doc++ {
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
			}
		}()
	}
	wg.Wait()
}

func TestTsBlocksTighteningAndHeadBlocksPrefetch(t *testing.T) {
	sr := ServiceRange{
		Name:   "frontend",
		MinDoc: 0,
		MaxDoc: 5000,
		MinTs:  1,
		MaxTs:  5000,
	}
	cr := &ColsReader{
		rowCount:     5000,
		blockRows:    1000,
		minTimestamp: 1,
		maxTimestamp: 5000,
		services:     []ServiceRange{sr},
		serviceMap:   map[string]ServiceRange{"frontend": sr},
		tsBlocks: []collections.ColumnSplitBlockMeta{
			{Offset: 0, Length: 100, MinInt64: 4001, MaxInt64: 5000},
			{Offset: 100, Length: 100, MinInt64: 3001, MaxInt64: 4000},
			{Offset: 200, Length: 100, MinInt64: 2001, MaxInt64: 3000},
			{Offset: 300, Length: 100, MinInt64: 1001, MaxInt64: 2000},
			{Offset: 400, Length: 100, MinInt64: 1, MaxInt64: 1000},
		},
	}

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

	slices2 := buildRecentSlices(cr, "frontend", false, 0, true, 2500)
	if len(slices2) != 1 || slices2[0].MinDoc != 2000 || slices2[0].MaxDoc != 5000 || slices2[0].MaxScore != 2500 {
		t.Fatalf("slices2=%+v want [2000,5000) MaxScore=2500", slices2)
	}

	wantMatch := []int{-1, 0, 1, 0, -1}
	for b, want := range wantMatch {
		if got := cr.tsBlockMatch(b, true, 1500, true, 3500); got != want {
			t.Fatalf("tsBlockMatch(blk=%d)=%d want %d", b, got, want)
		}
	}

	bulk := collectSlicePrefetchBlocks(5000, 1000, cr.tsBlocks, slices, maxSliceBulkPrefetchBytes)
	if !reflect.DeepEqual(bulk, []int{1, 2, 3}) {
		t.Fatalf("hybrid bulk blocks = %v want [1 2 3]", bulk)
	}
	head := collectSlicePrefetchBlocks(5000, 1000, cr.tsBlocks, slices, 200)
	if !reflect.DeepEqual(head, []int{1, 2}) {
		t.Fatalf("hybrid capped head blocks = %v want [1 2]", head)
	}
}
