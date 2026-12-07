package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/objstore"
)

type LoadConfig struct {
	InputDir   string
	Splits     int
	Workers    int
	Storage    StorageConfig
}

func runLoad(ctx context.Context, cfg LoadConfig) error {
	startTime := time.Now()
	files, err := filepath.Glob(filepath.Join(cfg.InputDir, "part_*.parquet"))
	if err != nil {
		return fmt.Errorf("glob parquet: %w", err)
	}
	sort.Strings(files)
	if len(files) == 0 {
		return fmt.Errorf("no part_*.parquet files found in %s", cfg.InputDir)
	}

	var totalRows int64
	for _, f := range files {
		pf, err := os.Open(f)
		if err != nil {
			return fmt.Errorf("open %s: %w", f, err)
		}
		st, err := pf.Stat()
		if err != nil {
			_ = pf.Close()
			return fmt.Errorf("stat %s: %w", f, err)
		}
		pqf, err := parquet.OpenFile(pf, st.Size())
		if err != nil {
			_ = pf.Close()
			return fmt.Errorf("parquet.OpenFile %s: %w", f, err)
		}
		totalRows += pqf.NumRows()
		_ = pf.Close()
	}
	if totalRows == 0 {
		return fmt.Errorf("parquet dataset has 0 rows")
	}

	numSplits := cfg.Splits
	if numSplits <= 0 {
		switch {
		case totalRows <= 2_000_000:
			numSplits = 4
		case totalRows <= 100_000_000:
			numSplits = 16
		default:
			numSplits = 64
		}
	}
	if int64(numSplits) > totalRows {
		numSplits = int(totalRows)
	}
	workers := cfg.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	if workers > numSplits {
		workers = numSplits
	}

	backend, prefix, err := openStorageBackend(cfg.Storage)
	if err != nil {
		return err
	}

	targetPerSplit := int((totalRows + int64(numSplits) - 1) / int64(numSplits))
	fmt.Fprintf(os.Stderr, "[load] files=%d total_rows=%d splits=%d target_per_split=%d workers=%d\n",
		len(files), totalRows, numSplits, targetPerSplit, workers)

	type splitJob struct {
		idx  int
		rows []OTelRow
	}
	jobs := make(chan splitJob, workers)
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
		descs    = make([]objstore.SplitDescriptor, numSplits)
	)
	setErr := func(e error) {
		if e == nil {
			return
		}
		mu.Lock()
		if firstErr == nil {
			firstErr = e
		}
		mu.Unlock()
	}

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for job := range jobs {
				mu.Lock()
				hasErr := firstErr != nil
				mu.Unlock()
				if hasErr {
					continue
				}
				desc, err := buildAndPublishSplit(ctx, backend, prefix, job.idx, job.rows)
				if err != nil {
					setErr(err)
					continue
				}
				mu.Lock()
				descs[job.idx] = desc
				mu.Unlock()
			}
		}()
	}

	// Stream parquet rows into split buffers and dispatch to workers.
	splitIdx := 0
	cur := make([]OTelRow, 0, targetPerSplit)
	const readBatchSize = 8192
	readBuf := make([]OTelRow, readBatchSize)

	for _, f := range files {
		pf, err := os.Open(f)
		if err != nil {
			close(jobs)
			wg.Wait()
			return fmt.Errorf("open %s: %w", f, err)
		}
		rdr := parquet.NewGenericReader[OTelRow](pf)
		for {
			clear(readBuf)
			n, rerr := rdr.Read(readBuf)
			for i := 0; i < n; i++ {
				cur = append(cur, readBuf[i])
				if len(cur) >= targetPerSplit && splitIdx < numSplits-1 {
					jobs <- splitJob{idx: splitIdx, rows: cur}
					splitIdx++
					cur = make([]OTelRow, 0, targetPerSplit)
				}
			}
			if rerr == io.EOF {
				break
			}
			if rerr != nil {
				_ = rdr.Close()
				_ = pf.Close()
				close(jobs)
				wg.Wait()
				return fmt.Errorf("read %s: %w", f, rerr)
			}
		}
		_ = rdr.Close()
		_ = pf.Close()
	}
	if len(cur) > 0 {
		jobs <- splitJob{idx: splitIdx, rows: cur}
		splitIdx++
	}
	close(jobs)
	wg.Wait()

	if firstErr != nil {
		return firstErr
	}

	descs = descs[:splitIdx]
	manifest := &objstore.SplitSetManifest{
		SchemaVersion: objstore.SplitSetManifestSchemaVersion,
		Splits:        descs,
	}
	published, err := objstore.PublishSplitSetManifest(ctx, backend, prefix, manifest)
	if err != nil {
		return fmt.Errorf("publish splitset manifest: %w", err)
	}
	elapsed := time.Since(startTime)
	fmt.Fprintf(os.Stderr, "[load] done in %.3fs: splits=%d rows=%d total_bytes=%d (%.2f MB)\n",
		elapsed.Seconds(), len(published.Splits), published.TotalRows, published.TotalBytes,
		float64(published.TotalBytes)/(1024*1024))
	return nil
}

func buildAndPublishSplit(ctx context.Context, backend objstore.Backend, basePrefix string, idx int, rows []OTelRow) (objstore.SplitDescriptor, error) {
	t0 := time.Now()
	splitID := fmt.Sprintf("split-%04d", idx)
	splitPrefix := "splits/" + splitID
	fullSplitPrefix := splitPrefix
	if strings.Trim(basePrefix, "/") != "" {
		fullSplitPrefix = strings.Trim(basePrefix, "/") + "/" + splitPrefix
	}

	// Sort by (ServiceName ASC, Timestamp DESC).
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].ServiceName != rows[j].ServiceName {
			return rows[i].ServiceName < rows[j].ServiceName
		}
		return rows[i].Timestamp > rows[j].Timestamp
	})

	// Build text_v3.tca on Body.
	tw := collections.NewTextV3Writer(collections.TextV3WriterOptions{
		Analyzer:       collections.TextAnalyzerSplitByNonAlpha,
		StorePositions: true,
	})
	for i := range rows {
		if err := tw.AddDocument(uint32(i), rows[i].Body); err != nil {
			return objstore.SplitDescriptor{}, fmt.Errorf("%s text_v3 AddDocument(%d): %w", splitID, i, err)
		}
	}
	var textBuf bytes.Buffer
	if _, err := tw.WriteTo(&textBuf); err != nil {
		return objstore.SplitDescriptor{}, fmt.Errorf("%s text_v3 WriteTo: %w", splitID, err)
	}
	textBytes := textBuf.Bytes()

	// Build cols.tca and extra.tca.
	colsBytes, extraBytes, services, minTs, maxTs, err := writeColsAndExtra(rows)
	if err != nil {
		return objstore.SplitDescriptor{}, fmt.Errorf("%s writeColsAndExtra: %w", splitID, err)
	}

	textRef, err := putAsset(ctx, backend, fullSplitPrefix, "text_v3.tca", textBytes)
	if err != nil {
		return objstore.SplitDescriptor{}, err
	}
	colsRef, err := putAsset(ctx, backend, fullSplitPrefix, "cols.tca", colsBytes)
	if err != nil {
		return objstore.SplitDescriptor{}, err
	}
	extraRef, err := putAsset(ctx, backend, fullSplitPrefix, "extra.tca", extraBytes)
	if err != nil {
		return objstore.SplitDescriptor{}, err
	}

	totalBytes := textRef.Bytes + colsRef.Bytes + extraRef.Bytes
	fmt.Fprintf(os.Stderr, "[load] %s rows=%d text=%.2fMB cols=%.2fMB extra=%.2fMB total=%.2fMB elapsed=%.2fs\n",
		splitID, len(rows),
		float64(textRef.Bytes)/(1024*1024),
		float64(colsRef.Bytes)/(1024*1024),
		float64(extraRef.Bytes)/(1024*1024),
		float64(totalBytes)/(1024*1024),
		time.Since(t0).Seconds())

	return objstore.SplitDescriptor{
		SplitID:      splitID,
		Prefix:       splitPrefix,
		RowCount:     uint64(len(rows)),
		MinTimestamp: minTs,
		MaxTimestamp: maxTs,
		Services:     services,
		TotalBytes:   totalBytes,
		Assets:       []objstore.RemoteObjectRef{textRef, colsRef, extraRef},
	}, nil
}
