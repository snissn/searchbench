package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/objstore"
)

type LoadConfig struct {
	InputDir string
	Splits   int
	Workers  int
	NoIndex  bool
	Storage  StorageConfig
}

func resolveAutoSplits(files []string) (int, int64, error) {
	var totalRows int64
	for _, f := range files {
		pf, err := os.Open(f)
		if err != nil {
			return 0, 0, fmt.Errorf("open %s: %w", f, err)
		}
		st, err := pf.Stat()
		if err != nil {
			_ = pf.Close()
			return 0, 0, fmt.Errorf("stat %s: %w", f, err)
		}
		pqf, err := parquet.OpenFile(
			pf,
			st.Size(),
			parquet.FileReadMode(parquet.ReadModeSync),
			parquet.SkipPageIndex(true),
			parquet.SkipBloomFilters(true),
		)
		if err != nil {
			_ = pf.Close()
			return 0, 0, fmt.Errorf("parquet.OpenFile %s: %w", f, err)
		}
		totalRows += pqf.NumRows()
		_ = pf.Close()
	}
	if totalRows == 0 {
		return 0, 0, fmt.Errorf("parquet dataset has 0 rows")
	}
	var numSplits int
	switch {
	case totalRows <= 2_000_000:
		numSplits = 4
	case totalRows <= 100_000_000:
		numSplits = 16
	default:
		numSplits = 64
	}
	if int64(numSplits) > totalRows {
		numSplits = int(totalRows)
	}
	return numSplits, totalRows, nil
}

func runLoad(ctx context.Context, cfg LoadConfig) error {
	startTime := time.Now()
	pattern := filepath.Join(cfg.InputDir, "part_*.parquet")
	files, err := filepath.Glob(pattern)
	if err != nil {
		return fmt.Errorf("glob parquet: %w", err)
	}
	sort.Strings(files)
	if len(files) == 0 {
		return fmt.Errorf("no part_*.parquet files found in %s", cfg.InputDir)
	}

	numSplits := cfg.Splits
	if numSplits <= 0 {
		var err error
		numSplits, _, err = resolveAutoSplits(files)
		if err != nil {
			return err
		}
	}

	workers := cfg.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
		if workers > 4 {
			workers = 4
		}
	}

	backend, prefix, err := openStorageBackend(cfg.Storage)
	if err != nil {
		return err
	}

	customMeta := map[string]string{
		"sort_mode": "svc_min_sev_scope_ts",
	}
	if cfg.NoIndex {
		customMeta["no_index"] = "true"
	}

	opts := objstore.ParquetSplitBuildOptions{
		Schema:        otelFullSchema(cfg.NoIndex),
		NumSplits:     numSplits,
		BlockRows:     colsBlockRows,
		ColdBlockRows: 65536,
		// Leave SortKeys empty so BuildSplitSetFromParquet runs in bounded-RAM
		// streaming mode (preserving time-ordered split partitioning), and sort
		// each split in parallel into SearchBench's exact Perf8 clustered order:
		// (ServiceName ASC, minute DESC, SeverityText ASC, ScopeName ASC, Timestamp DESC).
		WithinSplitSortKeys: []objstore.ParquetSplitSortKey{
			{Column: colNameServiceName},
			{Column: colNameTimestamp, Desc: true, BucketDiv: minuteBucketDiv},
			{Column: colNameSeverityText},
			{Column: colNameScopeName},
			{Column: colNameTimestamp, Desc: true},
		},
		TimestampColumn:    colNameTimestamp,
		TimestampBucketDiv: minuteBucketDiv,
		PartitionColumn:    colNameServiceName,
		ColdColumns:        otelColdColumnNames(),
		AutoCodecProfile:   collections.AutoCodecBalanced,
		Concurrency:        workers,
		CustomMeta:         customMeta,
	}
	if !cfg.NoIndex {
		opts.TextIndexColumn = colNameBody
		opts.TextIndexOptions = collections.TextV3WriterOptions{
			Analyzer:                    collections.TextAnalyzerSplitByNonAlpha,
			StorePositions:              true,
			CompressLexiconMinLZ:        true,
			BuildLexiconBlockFilter:     true,
			CompressPositionsBitPack256: true,
			FooterMinDocFreq:            16,
		}
	}

	published, stats, err := objstore.BuildSplitSetFromParquetWithStats(ctx, backend, prefix, files, opts)
	if err != nil {
		return fmt.Errorf("build splitset from parquet: %w", err)
	}

	elapsed := time.Since(startTime)
	fmt.Fprintf(os.Stderr, "[load] done in %.3fs: files=%d splits=%d rows=%d no_index=%v text=%.2fMB cols=%.2fMB extra=%.2fMB total=%.2fMB codecs=[raw=%d minlz=%d zstd=%d] hex_blocks=%d\n",
		elapsed.Seconds(),
		stats.InputFiles,
		len(published.Splits),
		published.TotalRows,
		cfg.NoIndex,
		float64(stats.TextV3Bytes)/(1024*1024),
		float64(stats.ColumnSplitBytes)/(1024*1024),
		float64(stats.ColdColumnSplitBytes)/(1024*1024),
		float64(published.TotalBytes)/(1024*1024),
		stats.CodecCounts[collections.AutoBlockCodecRaw],
		stats.CodecCounts[collections.AutoBlockCodecMinLZ],
		stats.CodecCounts[collections.AutoBlockCodecZSTD],
		stats.HexPackedBlocks,
	)
	return nil
}
