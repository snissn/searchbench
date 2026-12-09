package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"time"
	"unsafe"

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

type rgRef struct {
	filePath string
	rgIdx    int
	numRows  int64
}

type rowSpan struct {
	filePath string
	startRow int64
	count    int64
}

type splitWork struct {
	idx      int
	estRows  int
	rgs      []rgRef
	spans    []rowSpan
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

	type fileMeta struct {
		path    string
		numRows int64
	}
	var (
		totalRows int64
		allRGs    []rgRef
		fileMetas []fileMeta
	)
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
		fRows := pqf.NumRows()
		totalRows += fRows
		fileMetas = append(fileMetas, fileMeta{path: f, numRows: fRows})
		for rgIdx, rg := range pqf.RowGroups() {
			allRGs = append(allRGs, rgRef{
				filePath: f,
				rgIdx:    rgIdx,
				numRows:  rg.NumRows(),
			})
		}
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
		if workers > 4 {
			workers = 4
		}
	}
	if workers > numSplits {
		workers = numSplits
	}

	backend, prefix, err := openStorageBackend(cfg.Storage)
	if err != nil {
		return err
	}

	// Partition work across splits so every worker reads Parquet in parallel.
	var works []splitWork
	if len(allRGs) >= numSplits {
		// Assign contiguous whole row groups to each split.
		works = make([]splitWork, 0, numSplits)
		rgCursor := 0
		var remRows int64 = totalRows
		for s := 0; s < numSplits && rgCursor < len(allRGs); s++ {
			remSplits := numSplits - s
			target := (remRows + int64(remSplits) - 1) / int64(remSplits)
			var assigned []rgRef
			var got int64
			for rgCursor < len(allRGs) {
				// Leave at least 1 row group for each remaining split.
				rgsLeft := len(allRGs) - rgCursor
				if len(assigned) > 0 && (got >= target || rgsLeft <= remSplits-1) {
					break
				}
				rg := allRGs[rgCursor]
				assigned = append(assigned, rg)
				got += rg.numRows
				rgCursor++
			}
			remRows -= got
			works = append(works, splitWork{
				idx:     len(works),
				estRows: int(got),
				rgs:     assigned,
			})
		}
	} else {
		// Fewer row groups than splits (e.g. 1M smoke): partition global row ranges with SeekToRow.
		target := (totalRows + int64(numSplits) - 1) / int64(numSplits)
		works = make([]splitWork, 0, numSplits)
		fIdx := 0
		var fOff int64
		var remaining int64 = totalRows
		for s := 0; s < numSplits && remaining > 0; s++ {
			want := target
			if want > remaining {
				want = remaining
			}
			var spans []rowSpan
			var got int64
			for got < want && fIdx < len(fileMetas) {
				avail := fileMetas[fIdx].numRows - fOff
				take := want - got
				if take > avail {
					take = avail
				}
				spans = append(spans, rowSpan{
					filePath: fileMetas[fIdx].path,
					startRow: fOff,
					count:    take,
				})
				got += take
				fOff += take
				if fOff >= fileMetas[fIdx].numRows {
					fIdx++
					fOff = 0
				}
			}
			remaining -= got
			works = append(works, splitWork{
				idx:     len(works),
				estRows: int(got),
				spans:   spans,
			})
		}
	}

	mode := "row-groups"
	if len(allRGs) < numSplits {
		mode = "row-spans"
	}
	fmt.Fprintf(os.Stderr, "[load] files=%d row_groups=%d total_rows=%d splits=%d workers=%d mode=%s\n",
		len(files), len(allRGs), totalRows, len(works), workers, mode)

	workCh := make(chan splitWork, len(works))
	for _, w := range works {
		workCh <- w
	}
	close(workCh)

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
		descs    = make([]objstore.SplitDescriptor, len(works))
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
			const readBatchSize = 4096
			readBuf := make([]OTelRow, readBatchSize)
			keyBuf := make([]string, 0, 32)
			for job := range workCh {
				mu.Lock()
				hasErr := firstErr != nil
				mu.Unlock()
				if hasErr {
					continue
				}
				tRead := time.Now()
				sb, err := readSplitWork(job, readBuf, &keyBuf)
				if err != nil {
					setErr(err)
					continue
				}
				readDur := time.Since(tRead)
				desc, err := buildAndPublishSplit(ctx, backend, prefix, job.idx, sb, readDur, cfg.NoIndex)
				sb = nil
				debug.FreeOSMemory()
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
	wg.Wait()

	if firstErr != nil {
		return firstErr
	}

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

func readSplitWork(job splitWork, readBuf []OTelRow, keyBuf *[]string) (*splitBuffer, error) {
	sb := newSplitBuffer(job.estRows)

	if len(job.rgs) > 0 {
		var (
			curPath string
			curFile *os.File
			curPQF  *parquet.File
		)
		defer func() {
			if curFile != nil {
				_ = curFile.Close()
			}
		}()
		for _, rg := range job.rgs {
			if rg.filePath != curPath {
				if curFile != nil {
					_ = curFile.Close()
					curFile = nil
					curPQF = nil
				}
				pf, err := os.Open(rg.filePath)
				if err != nil {
					return nil, fmt.Errorf("open %s: %w", rg.filePath, err)
				}
				st, err := pf.Stat()
				if err != nil {
					_ = pf.Close()
					return nil, fmt.Errorf("stat %s: %w", rg.filePath, err)
				}
				pqf, err := parquet.OpenFile(pf, st.Size())
				if err != nil {
					_ = pf.Close()
					return nil, fmt.Errorf("parquet.OpenFile %s: %w", rg.filePath, err)
				}
				curPath = rg.filePath
				curFile = pf
				curPQF = pqf
			}
			rdr := parquet.NewGenericRowGroupReader[OTelRow](curPQF.RowGroups()[rg.rgIdx])
			for {
				clear(readBuf)
				n, rerr := rdr.Read(readBuf)
				for i := 0; i < n; i++ {
					*keyBuf = sb.addRow(&readBuf[i], *keyBuf)
				}
				if rerr == io.EOF {
					break
				}
				if rerr != nil {
					_ = rdr.Close()
					return nil, fmt.Errorf("read %s rg %d: %w", rg.filePath, rg.rgIdx, rerr)
				}
			}
			_ = rdr.Close()
		}
		return sb, nil
	}

	// Row-span fallback (SeekToRow).
	for _, sp := range job.spans {
		pf, err := os.Open(sp.filePath)
		if err != nil {
			return nil, fmt.Errorf("open %s: %w", sp.filePath, err)
		}
		rdr := parquet.NewGenericReader[OTelRow](pf)
		if sp.startRow > 0 {
			if err := rdr.SeekToRow(sp.startRow); err != nil {
				_ = rdr.Close()
				_ = pf.Close()
				return nil, fmt.Errorf("seek %s row %d: %w", sp.filePath, sp.startRow, err)
			}
		}
		var rem int64 = sp.count
		for rem > 0 {
			want := len(readBuf)
			if int64(want) > rem {
				want = int(rem)
			}
			slice := readBuf[:want]
			clear(slice)
			n, rerr := rdr.Read(slice)
			for i := 0; i < n; i++ {
				*keyBuf = sb.addRow(&slice[i], *keyBuf)
			}
			rem -= int64(n)
			if rerr == io.EOF {
				break
			}
			if rerr != nil {
				_ = rdr.Close()
				_ = pf.Close()
				return nil, fmt.Errorf("read %s span: %w", sp.filePath, rerr)
			}
		}
		_ = rdr.Close()
		_ = pf.Close()
	}
	return sb, nil
}

func buildLexRank(dict []string) []uint16 {
	order := make([]int, len(dict))
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(i, j int) bool {
		return dict[order[i]] < dict[order[j]]
	})
	rank := make([]uint16, len(dict))
	for r, id := range order {
		rank[id] = uint16(r)
	}
	return rank
}

func buildAndPublishSplit(ctx context.Context, backend objstore.Backend, basePrefix string, idx int, sb *splitBuffer, readDur time.Duration, noIndex bool) (objstore.SplitDescriptor, error) {
	t0 := time.Now()
	splitID := fmt.Sprintf("split-%04d", idx)
	splitPrefix := "splits/" + splitID
	fullSplitPrefix := splitPrefix
	if strings.Trim(basePrefix, "/") != "" {
		fullSplitPrefix = strings.Trim(basePrefix, "/") + "/" + splitPrefix
	}

	// Precompute lexicographic ranks for integer-only clustered sorting:
	// (ServiceName, minute DESC, SeverityText, ScopeName, Timestamp DESC).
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

	var assets []objstore.RemoteObjectRef
	var textBytesLen int64
	if !noIndex {
		// Build text_v3.tca on Body (zero-copy unsafe.String slice into bodyArena).
		tw := collections.NewTextV3Writer(collections.TextV3WriterOptions{
			Analyzer:                    collections.TextAnalyzerSplitByNonAlpha,
			StorePositions:              true,
			CompressLexiconMinLZ:        true,
			BuildLexiconBlockFilter:     true,
			CompressPositionsBitPack256: true,
			FooterMinDocFreq:            16,
		})
		bodyArena := sb.bodyArena
		for i := range rows {
			r := &rows[i]
			var bodyStr string
			if r.BodyLen > 0 {
				b := bodyArena[r.BodyOff : r.BodyOff+uint64(r.BodyLen)]
				bodyStr = unsafe.String(unsafe.SliceData(b), len(b))
			}
			if err := tw.AddDocument(uint32(i), bodyStr); err != nil {
				return objstore.SplitDescriptor{}, fmt.Errorf("%s text_v3 AddDocument(%d): %w", splitID, i, err)
			}
		}
		var textBuf bytes.Buffer
		if _, err := tw.WriteTo(&textBuf); err != nil {
			return objstore.SplitDescriptor{}, fmt.Errorf("%s text_v3 WriteTo: %w", splitID, err)
		}
		textBytes := textBuf.Bytes()
		tw = nil
		textRef, err := putAsset(ctx, backend, fullSplitPrefix, "text_v3.tca", textBytes)
		textBytes = nil
		textBuf = bytes.Buffer{}
		if err != nil {
			return objstore.SplitDescriptor{}, err
		}
		textBytesLen = textRef.Bytes
		assets = append(assets, textRef)
		runtime.GC()
	}

	colsBytes, extraBytes, services, minTs, maxTs, err := writeColsAndExtraWithOpts(sb, noIndex)
	if err != nil {
		return objstore.SplitDescriptor{}, fmt.Errorf("%s writeColsAndExtra: %w", splitID, err)
	}
	colsRef, err := putAsset(ctx, backend, fullSplitPrefix, "cols.tca", colsBytes)
	colsBytes = nil
	if err != nil {
		return objstore.SplitDescriptor{}, err
	}
	extraRef, err := putAsset(ctx, backend, fullSplitPrefix, "extra.tca", extraBytes)
	extraBytes = nil
	if err != nil {
		return objstore.SplitDescriptor{}, err
	}
	assets = append(assets, colsRef, extraRef)

	var customMeta map[string]string
	if noIndex {
		customMeta = map[string]string{"no_index": "true"}
	}

	totalBytes := textBytesLen + colsRef.Bytes + extraRef.Bytes
	fmt.Fprintf(os.Stderr, "[load] %s rows=%d no_index=%v read=%.2fs build=%.2fs text=%.2fMB cols=%.2fMB extra=%.2fMB total=%.2fMB\n",
		splitID, len(rows), noIndex, readDur.Seconds(), time.Since(t0).Seconds(),
		float64(textBytesLen)/(1024*1024),
		float64(colsRef.Bytes)/(1024*1024),
		float64(extraRef.Bytes)/(1024*1024),
		float64(totalBytes)/(1024*1024))

	return objstore.SplitDescriptor{
		SplitID:      splitID,
		Prefix:       splitPrefix,
		RowCount:     uint64(len(rows)),
		MinTimestamp: minTs,
		MaxTimestamp: maxTs,
		Services:     services,
		TotalBytes:   totalBytes,
		Assets:       assets,
		CustomMeta:   customMeta,
	}, nil
}
