package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/snissn/gomap/TreeDB/objstore"
)

func writeSyntheticOTelParquet(t *testing.T, dir string, rows []OTelRow) {
	t.Helper()
	path := filepath.Join(dir, "part_000.parquet")
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create parquet: %v", err)
	}
	w := parquet.NewGenericWriter[OTelRow](f)
	if _, err := w.Write(rows); err != nil {
		_ = f.Close()
		t.Fatalf("write parquet: %v", err)
	}
	if err := w.Close(); err != nil {
		_ = f.Close()
		t.Fatalf("close parquet writer: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close parquet file: %v", err)
	}
}

func TestBuildSplitSetFromParquet_IndexedAndNoIndexParity(t *testing.T) {
	ctx := context.Background()
	inputDir := t.TempDir()
	indexedDir := t.TempDir()
	noIndexDir := t.TempDir()

	baseTs := int64(1758585600_000000000) // 2025-09-23 00:00:00 UTC
	services := []string{"frontend", "checkout", "payment", "email"}
	sevs := []struct {
		text string
		num  uint8
	}{
		{"DEBUG", 5},
		{"INFO", 9},
		{"WARN", 13},
		{"ERROR", 17},
		{"FATAL", 21},
	}
	scopes := []string{"http.server", "grpc.client", "worker.queue", "cache.redis"}
	bodies := []string{
		"Failed to place order: card charge declined in cache",
		"Connection refused while sending order confirmation email",
		"POST to email service expected 200 got 500",
		"ERROR_CODE=500 failed_order cache_miss timeout",
		"charging customer card for order 12345 succeeded",
		"café résumé connection_timeout retry succeeded",
		"healthcheck ok status 200 latency 4ms",
		"cache hit for session token abcdef",
	}

	const numRows = 480
	rows := make([]OTelRow, numRows)
	for i := 0; i < numRows; i++ {
		minute := int64(i % 6)
		sev := sevs[i%len(sevs)]
		rows[i] = OTelRow{
			Timestamp:         baseTs + minute*60_000_000_000 + int64(i)*1_000_000,
			TimestampTime:     baseTs + minute*60_000_000_000,
			TraceId:           fmt.Sprintf("%032x", i+1),
			SpanId:            fmt.Sprintf("%016x", i+1),
			TraceFlags:        uint8(i % 4),
			SeverityText:      sev.text,
			SeverityNumber:    sev.num,
			ServiceName:       services[i%len(services)],
			Body:              fmt.Sprintf("%s req=%d", bodies[i%len(bodies)], i),
			ResourceSchemaUrl: "https://opentelemetry.io/schemas/1.21.0",
			ResourceAttributes: map[string]string{
				"host.name": fmt.Sprintf("node-%d", i%3),
				"env":       "prod",
			},
			ScopeSchemaUrl: "https://scope/1.0",
			ScopeName:      scopes[i%len(scopes)],
			ScopeVersion:   "1.2.3",
			ScopeAttributes: map[string]string{
				"scope.id": fmt.Sprintf("sc-%d", i%2),
			},
			LogAttributes: map[string]string{
				"req.id": fmt.Sprintf("r-%d", i),
				"region": "us-east-1",
			},
		}
	}
	writeSyntheticOTelParquet(t, inputDir, rows)

	// 1. Load Indexed splitset via objstore.BuildSplitSetFromParquetWithStats.
	if err := runLoad(ctx, LoadConfig{
		InputDir: inputDir,
		Splits:   3,
		Workers:  2,
		NoIndex:  false,
		Storage:  StorageConfig{LocalDir: indexedDir},
	}); err != nil {
		t.Fatalf("runLoad indexed: %v", err)
	}

	// 2. Load --no-index splitset via objstore.BuildSplitSetFromParquetWithStats.
	if err := runLoad(ctx, LoadConfig{
		InputDir: inputDir,
		Splits:   3,
		Workers:  2,
		NoIndex:  true,
		Storage:  StorageConfig{LocalDir: noIndexDir},
	}); err != nil {
		t.Fatalf("runLoad no-index: %v", err)
	}

	// 3. Reload both servers and verify auto-detection + cold extra.tcs round-trip.
	srvIdx := newServer(StorageConfig{LocalDir: indexedDir}, 2, false)
	if err := srvIdx.reload(ctx); err != nil {
		t.Fatalf("srvIdx.reload: %v", err)
	}
	defer srvIdx.close()
	if srvIdx.noIndex {
		t.Fatalf("expected srvIdx.noIndex=false")
	}

	srvNoIdx := newServer(StorageConfig{LocalDir: noIndexDir}, 2, false)
	if err := srvNoIdx.reload(ctx); err != nil {
		t.Fatalf("srvNoIdx.reload: %v", err)
	}
	defer srvNoIdx.close()
	if !srvNoIdx.noIndex {
		t.Fatalf("expected srvNoIdx.noIndex=true (auto-detected)")
	}

	// Verify CustomMeta, monotonic clustered slices, and cold extra.tcs round-trip.
	var extraChecked uint64
	for _, e := range srvIdx.splitSet.Splits() {
		if got := e.Descriptor.CustomMeta["sort_mode"]; got != "svc_min_sev_scope_ts" {
			t.Fatalf("split %s CustomMeta[sort_mode]=%q want svc_min_sev_scope_ts", e.Descriptor.SplitID, got)
		}
		sp := srvIdx.opened[e.Descriptor.SplitID]
		slices, monotonic, _ := sp.cols.BuildMonotonicSlices("", false, 0, false, 0, 0)
		if !monotonic || len(slices) == 0 {
			t.Fatalf("split %s BuildMonotonicSlices monotonic=%v len=%d", e.Descriptor.SplitID, monotonic, len(slices))
		}
		sess := sp.cols.NewQuerySession()
		for _, sl := range slices {
			var prevTs int64 = 1<<62 - 1
			for docID := sl.MinDoc; docID < sl.MaxDoc; docID++ {
				ts, ok := sess.Timestamp(docID)
				if !ok {
					t.Fatalf("split %s Timestamp(%d) failed: %v", e.Descriptor.SplitID, docID, sess.Err())
				}
				if ts > prevTs {
					t.Fatalf("split %s slice [%d,%d) non-monotonic at %d: %d > %d", e.Descriptor.SplitID, sl.MinDoc, sl.MaxDoc, docID, ts, prevTs)
				}
				prevTs = ts
			}
		}
		sess.Close()

		ra, ok := e.AssetReader(objstore.ColdColumnSplitAssetName)
		if !ok {
			t.Fatalf("split %s missing %s", e.Descriptor.SplitID, objstore.ColdColumnSplitAssetName)
		}
		er, err := OpenExtraReader(ra, ra.Size())
		if err != nil {
			t.Fatalf("OpenExtraReader(%s): %v", e.Descriptor.SplitID, err)
		}
		exSess := er.cs.NewSession()
		for docID := uint32(0); docID < er.cs.RowCount(); docID++ {
			got, err := er.ReadRowWithSession(exSess, docID)
			if err != nil {
				t.Fatalf("split %s ReadRow(%d): %v", e.Descriptor.SplitID, docID, err)
			}
			if len(got.TraceId) != 32 || len(got.SpanId) != 16 {
				t.Fatalf("split %s doc %d unexpected hex ids: %q / %q", e.Descriptor.SplitID, docID, got.TraceId, got.SpanId)
			}
			if got.ResourceAttributes["env"] != "prod" || got.LogAttributes["region"] != "us-east-1" {
				t.Fatalf("split %s doc %d unexpected maps: res=%v log=%v", e.Descriptor.SplitID, docID, got.ResourceAttributes, got.LogAttributes)
			}
			extraChecked++
		}
	}
	if extraChecked != numRows {
		t.Fatalf("extraChecked=%d want %d", extraChecked, numRows)
	}

	// 4. Execute diverse count, group_by, and recent queries on both Indexed and
	// --no-index servers and assert 100% exact parity.
	minTsStr := formatUTCTimeNano(baseTs + 1*60_000_000_000)
	maxTsStr := formatUTCTimeNano(baseTs + 4*60_000_000_000)

	queries := []QuerySpec{
		{Task: "count", Expr: &ExprSpec{Op: "match_all"}},
		{Task: "count", Expr: &ExprSpec{Op: "term", Term: "order"}},
		{Task: "count", Expr: &ExprSpec{Op: "and", Terms: []string{"failed", "order"}}},
		{Task: "count", Expr: &ExprSpec{Op: "or", Terms: []string{"declined", "healthcheck"}}},
		{Task: "count", Expr: &ExprSpec{Op: "not", Include: &ExprSpec{Op: "term", Term: "order"}, Exclude: &ExprSpec{Op: "term", Term: "cache"}}},
		{Task: "count", Expr: &ExprSpec{Op: "min_match", MinMatch: 2, Terms: []string{"failed", "order", "cache", "email"}}},
		{Task: "count", Expr: &ExprSpec{Op: "phrase", Terms: []string{"failed", "to", "place", "order"}}},
		{Task: "count", Expr: &ExprSpec{Op: "prefix", Pattern: "conn"}},
		{Task: "count", Expr: &ExprSpec{Op: "suffix", Pattern: "tion"}},
		{Task: "count", Expr: &ExprSpec{Op: "infix", Pattern: "nnec"}},
		{Task: "count", Expr: &ExprSpec{Op: "regexp", Pattern: "c.che"}},
		{Task: "count", Expr: &ExprSpec{Op: "term", Term: "café"}},
		{Task: "count", Expr: &ExprSpec{Op: "term", Term: "order"}, Service: "checkout", MinTs: minTsStr, MaxTs: maxTsStr, MinSeverity: 13},
		{Task: "group_by", Expr: &ExprSpec{Op: "term", Term: "order"}, GroupBy: []string{"SeverityText"}, OrderBy: "cnt_desc"},
		{Task: "group_by", Expr: &ExprSpec{Op: "or", Terms: []string{"cache", "email"}}, GroupBy: []string{"ScopeName"}, OrderBy: "cnt_desc"},
		{Task: "group_by", Expr: &ExprSpec{Op: "term", Term: "order"}, GroupBy: []string{"minute"}, OrderBy: "key_asc"},
		{Task: "group_by", Expr: &ExprSpec{Op: "term", Term: "cache"}, GroupBy: []string{"SeverityText", "ScopeName"}, OrderBy: "cnt_desc", MinSeverity: 9},
		{Task: "recent", Expr: &ExprSpec{Op: "term", Term: "order"}, OrderBy: "ts_desc", Limit: 25},
		{Task: "recent", Expr: &ExprSpec{Op: "and", Terms: []string{"cache", "order"}}, Service: "frontend", MinTs: minTsStr, MaxTs: maxTsStr, MinSeverity: 13, OrderBy: "ts_desc", Limit: 10},
		{Task: "recent", Expr: &ExprSpec{Op: "term", Term: "healthcheck"}, Limit: 15},
	}

	for i := range queries {
		q := &queries[i]
		rIdx, err := srvIdx.executeQuery(ctx, q)
		if err != nil {
			t.Fatalf("query[%d] (%+v) indexed error: %v", i, q, err)
		}
		rNoIdx, err := srvNoIdx.executeQuery(ctx, q)
		if err != nil {
			t.Fatalf("query[%d] (%+v) no-index error: %v", i, q, err)
		}
		switch q.Task {
		case "count":
			if rIdx.Count != rNoIdx.Count {
				t.Fatalf("query[%d] count mismatch: indexed=%d no-index=%d", i, rIdx.Count, rNoIdx.Count)
			}
			if i == 0 && rIdx.Count != numRows {
				t.Fatalf("match_all count=%d want %d", rIdx.Count, numRows)
			}
		case "group_by":
			if !reflect.DeepEqual(rIdx.Groups, rNoIdx.Groups) {
				t.Fatalf("query[%d] group_by mismatch:\nindexed:  %+v\nno-index: %+v", i, rIdx.Groups, rNoIdx.Groups)
			}
		case "recent":
			if q.OrderBy == "ts_desc" {
				if !reflect.DeepEqual(rIdx.Rows, rNoIdx.Rows) {
					t.Fatalf("query[%d] recent ts_desc mismatch:\nindexed (%d):  %+v\nno-index (%d): %+v",
						i, len(rIdx.Rows), rIdx.Rows[:min(3, len(rIdx.Rows))], len(rNoIdx.Rows), rNoIdx.Rows[:min(3, len(rNoIdx.Rows))])
				}
			} else {
				if len(rIdx.Rows) != len(rNoIdx.Rows) {
					t.Fatalf("query[%d] recent unordered len mismatch: indexed=%d no-index=%d", i, len(rIdx.Rows), len(rNoIdx.Rows))
				}
			}
		}
	}
}
