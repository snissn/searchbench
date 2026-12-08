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
