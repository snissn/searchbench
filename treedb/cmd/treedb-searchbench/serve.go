package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"sync"
	"syscall"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/objstore"
)

type openedSplit struct {
	entry   *objstore.SplitEntry
	text    *collections.TextV3Reader
	cols    *ColsReader
	noIndex bool
}

type Server struct {
	storage     StorageConfig
	concurrency int
	forceNoIdx  bool

	mu       sync.RWMutex
	splitSet *objstore.SplitSetHandle
	opened   map[string]*openedSplit
	loaded   bool
	noIndex  bool
}

func newServer(storage StorageConfig, concurrency int, forceNoIndex bool) *Server {
	if concurrency <= 0 {
		concurrency = runtime.GOMAXPROCS(0)
		if storage.S3Bucket != "" && concurrency < 64 {
			concurrency = 64
		}
	}
	return &Server{
		storage:     storage,
		concurrency: concurrency,
		forceNoIdx:  forceNoIndex,
		opened:      make(map[string]*openedSplit),
	}
}

func (s *Server) reload(ctx context.Context) error {
	backend, prefix, err := openStorageBackend(s.storage)
	if err != nil {
		return err
	}

	handle, err := objstore.OpenSplitSet(ctx, "", backend, prefix, objstore.SplitSetOpenOptions{
		Concurrency: s.concurrency,
		OpenSplits:  true,
		OpenOptions: objstore.OpenOptions{
			DisableDataCache: true,
		},
	})
	if err != nil {
		return err
	}

	splits := handle.Splits()
	opened := make(map[string]*openedSplit, len(splits))
	var om sync.Mutex

	anyNoIndex := s.forceNoIdx
	err = handle.ForEachSplitParallel(ctx, splits, s.concurrency, func(_ context.Context, e *objstore.SplitEntry) error {
		colsRA, ok := e.AssetReader("cols.tca")
		if !ok {
			return fmt.Errorf("split %s missing cols.tca asset", e.Descriptor.SplitID)
		}
		textRA, hasText := e.AssetReader("text_v3.tca")
		splitNoIdx := s.forceNoIdx || !hasText || e.Descriptor.CustomMeta["no_index"] == "true"
		var textSize, colsSize int64
		for _, a := range e.Descriptor.Assets {
			switch a.Path {
			case "text_v3.tca":
				textSize = a.Bytes
			case "cols.tca":
				colsSize = a.Bytes
			}
		}
		var tr *collections.TextV3Reader
		if !splitNoIdx {
			var err error
			tr, err = collections.OpenTextV3Reader(textRA, textSize)
			if err != nil {
				return fmt.Errorf("split %s open text_v3.tca: %w", e.Descriptor.SplitID, err)
			}
		}
		cr, err := OpenColsReader(colsRA, colsSize)
		if err != nil {
			return fmt.Errorf("split %s open cols.tca: %w", e.Descriptor.SplitID, err)
		}
		om.Lock()
		if splitNoIdx {
			anyNoIndex = true
		}
		opened[e.Descriptor.SplitID] = &openedSplit{
			entry:   e,
			text:    tr,
			cols:    cr,
			noIndex: splitNoIdx,
		}
		om.Unlock()
		return nil
	})
	if err != nil {
		_ = handle.Close()
		return err
	}

	// Reset stats after footer hydration so query telemetry measures query-time Range GETs.
	handle.ResetStats()

	s.mu.Lock()
	old := s.splitSet
	s.splitSet = handle
	s.opened = opened
	s.loaded = true
	s.noIndex = anyNoIndex
	s.mu.Unlock()

	if old != nil {
		_ = old.Close()
	}
	fmt.Fprintf(os.Stderr, "[serve] loaded splitset=%s splits=%d rows=%d bytes=%d no_index=%v (DisableDataCache=true)\n",
		handle.Manifest.SetID, len(splits), handle.Manifest.TotalRows, handle.Manifest.TotalBytes, anyNoIndex)
	return nil
}

func (s *Server) close() {
	s.mu.Lock()
	h := s.splitSet
	s.splitSet = nil
	s.opened = nil
	s.loaded = false
	s.mu.Unlock()
	if h != nil {
		_ = h.Close()
	}
}

func runServe(ctx context.Context, listenAddr string, storage StorageConfig, concurrency int, forceNoIndex bool) error {
	srv := newServer(storage, concurrency, forceNoIndex)
	if err := srv.reload(ctx); err != nil {
		if errors.Is(err, objstore.ErrNotFound) || os.IsNotExist(err) {
			fmt.Fprintf(os.Stderr, "[serve] no splitset yet (waiting for load + /reload)\n")
		} else {
			fmt.Fprintf(os.Stderr, "[serve] initial reload note: %v (waiting for load + /reload)\n", err)
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		srv.mu.RLock()
		loaded := srv.loaded
		srv.mu.RUnlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "ok",
			"loaded": loaded,
		})
	})

	mux.HandleFunc("/info", func(w http.ResponseWriter, r *http.Request) {
		srv.mu.RLock()
		loaded := srv.loaded
		noIdx := srv.noIndex
		var setID string
		var totalRows uint64
		var totalBytes int64
		var splitsCount int
		if loaded && srv.splitSet != nil && srv.splitSet.Manifest != nil {
			m := srv.splitSet.Manifest
			setID = m.SetID
			totalRows = m.TotalRows
			totalBytes = m.TotalBytes
			splitsCount = len(m.Splits)
		}
		srv.mu.RUnlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"version":      appVersion,
			"loaded":       loaded,
			"no_index":     noIdx,
			"set_id":       setID,
			"total_rows":   totalRows,
			"total_bytes":  totalBytes,
			"splits_count": splitsCount,
		})
	})

	mux.HandleFunc("/reload", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if err := srv.reload(r.Context()); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "reloaded"})
	})

	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		srv.mu.RLock()
		h := srv.splitSet
		srv.mu.RUnlock()
		var st objstore.RangeReaderStats
		if h != nil {
			st = h.Stats()
			if r.URL.Query().Get("reset") == "1" {
				h.ResetStats()
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"range_calls":       st.RangeCalls,
			"origin_bytes_read": st.OriginBytesRead,
			"ram_hits":          st.RAMHits,
			"disk_hits":         st.DiskHits,
			"bytes_read":        st.BytesRead,
		})
	})

	mux.HandleFunc("/query", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var q QuerySpec
		if err := json.NewDecoder(r.Body).Decode(&q); err != nil {
			http.Error(w, "invalid query json: "+err.Error(), http.StatusBadRequest)
			return
		}
		srv.mu.RLock()
		loaded := srv.loaded
		if !loaded {
			srv.mu.RUnlock()
			http.Error(w, "splitset not loaded", http.StatusServiceUnavailable)
			return
		}
		res, err := srv.executeQuery(r.Context(), &q)
		srv.mu.RUnlock()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("X-TreeDB-Range-Calls", fmt.Sprintf("%d", res.Stats.RangeCalls))
		w.Header().Set("X-TreeDB-Origin-Bytes", fmt.Sprintf("%d", res.Stats.OriginBytesRead))
		if r.URL.Query().Get("format") == "text" {
			txt, err := formatResultText(res)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			_, _ = w.Write([]byte(txt))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(res)
	})

	httpSrv := &http.Server{
		Addr:              listenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		fmt.Fprintf(os.Stderr, "[serve] listening on %s\n", listenAddr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case err := <-errCh:
		srv.close()
		return err
	case <-sigCh:
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutCtx)
		srv.close()
		return nil
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutCtx)
		srv.close()
		return ctx.Err()
	}
}
