package main

import "fmt"

type colPrefetchBuf struct {
	baseOff  int64
	firstBlk int
	lastBlk  int
	data     []byte
}

func (p *colPrefetchBuf) slice(blkIdx int, ref BlockRef) ([]byte, bool) {
	if p == nil || blkIdx < p.firstBlk || blkIdx > p.lastBlk {
		return nil, false
	}
	rel := ref.Offset - p.baseOff
	end := rel + int64(ref.Length)
	if rel < 0 || end > int64(len(p.data)) {
		return nil, false
	}
	return p.data[rel:end], true
}

func prefetchBlocks(r *ColsReader, blocks []BlockRef, minDoc, maxDoc uint32, hasMaxDoc bool) (*colPrefetchBuf, error) {
	if len(blocks) == 0 || r.Footer.RowCount == 0 {
		return nil, nil
	}
	blkSize := r.Footer.FastBlockRows
	firstBlk := int(minDoc / blkSize)
	lastDoc := r.Footer.RowCount - 1
	if hasMaxDoc {
		if maxDoc <= minDoc {
			return nil, nil
		}
		if maxDoc-1 < lastDoc {
			lastDoc = maxDoc - 1
		}
	}
	lastBlk := int(lastDoc / blkSize)
	if firstBlk >= len(blocks) {
		return nil, nil
	}
	if lastBlk >= len(blocks) {
		lastBlk = len(blocks) - 1
	}
	if firstBlk > lastBlk {
		return nil, nil
	}

	baseOff := blocks[firstBlk].Offset
	endOff := blocks[lastBlk].Offset + int64(blocks[lastBlk].Length)
	totalLen := endOff - baseOff
	if totalLen <= 0 {
		return nil, nil
	}
	buf := make([]byte, totalLen)
	if _, err := r.ra.ReadAt(buf, baseOff); err != nil {
		return nil, fmt.Errorf("prefetch blocks [%d..%d] (%d bytes): %w", firstBlk, lastBlk, totalLen, err)
	}
	return &colPrefetchBuf{
		baseOff:  baseOff,
		firstBlk: firstBlk,
		lastBlk:  lastBlk,
		data:     buf,
	}, nil
}

func (s *ColsQuerySession) PrefetchTimestamp(minDoc, maxDoc uint32, hasMaxDoc bool) error {
	p, err := prefetchBlocks(s.r, s.r.Footer.TsBlocks, minDoc, maxDoc, hasMaxDoc)
	if err != nil {
		s.err = err
		return err
	}
	s.tsPrefetch = p
	return nil
}

func (s *ColsQuerySession) PrefetchSeverityText(minDoc, maxDoc uint32, hasMaxDoc bool) error {
	p, err := prefetchBlocks(s.r, s.r.Footer.SevTextBlocks, minDoc, maxDoc, hasMaxDoc)
	if err != nil {
		s.err = err
		return err
	}
	s.sevTxtPrefetch = p
	return nil
}

func (s *ColsQuerySession) PrefetchSeverityNumber(minDoc, maxDoc uint32, hasMaxDoc bool) error {
	p, err := prefetchBlocks(s.r, s.r.Footer.SevNumBlocks, minDoc, maxDoc, hasMaxDoc)
	if err != nil {
		s.err = err
		return err
	}
	s.sevNumPrefetch = p
	return nil
}

func (s *ColsQuerySession) PrefetchScopeName(minDoc, maxDoc uint32, hasMaxDoc bool) error {
	p, err := prefetchBlocks(s.r, s.r.Footer.ScopeBlocks, minDoc, maxDoc, hasMaxDoc)
	if err != nil {
		s.err = err
		return err
	}
	s.scopePrefetch = p
	return nil
}
