package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"sort"

	"github.com/klauspost/compress/zstd"
)

const (
	colsMagic     = "TDBCOL01"
	fastBlockRows = 65536
	dictBlockRows = 524288
	bodyBlockRows = 512
)

var (
	crc32cTable      = crc32.MakeTable(crc32.Castagnoli)
	sharedZEnc       *zstd.Encoder
	sharedZBetterEnc *zstd.Encoder
	sharedZDec       *zstd.Decoder
)

func init() {
	var err error
	sharedZEnc, err = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
	if err != nil {
		panic(err)
	}
	sharedZBetterEnc, err = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedBetterCompression))
	if err != nil {
		panic(err)
	}
	sharedZDec, err = zstd.NewReader(nil)
	if err != nil {
		panic(err)
	}
}

type ServiceRange struct {
	Name   string `json:"name"`
	MinDoc uint32 `json:"min_doc"`
	MaxDoc uint32 `json:"max_doc"`
	MinTs  int64  `json:"min_ts"`
	MaxTs  int64  `json:"max_ts"`
}

type BlockRef struct {
	Offset int64 `json:"offset"`
	Length int32 `json:"length"`
	MinTs  int64 `json:"min_ts,omitempty"`
	MaxTs  int64 `json:"max_ts,omitempty"`
}

type ColsFooter struct {
	RowCount         uint32         `json:"row_count"`
	MinTimestamp     int64          `json:"min_timestamp"`
	MaxTimestamp     int64          `json:"max_timestamp"`
	FastBlockRows    uint32         `json:"fast_block_rows"`
	DictBlockRows    uint32         `json:"dict_block_rows,omitempty"`
	BodyBlockRows    uint32         `json:"body_block_rows"`
	SevTextWidth     uint8          `json:"sev_text_width"`          // 1 = uint8, 2 = uint16
	ScopeWidth       uint8          `json:"scope_width,omitempty"`   // 1 = uint8, 2 = uint16 (0 => 2)
	Services         []ServiceRange `json:"services"`
	SeverityTextDict []string       `json:"severity_text_dict"`
	ScopeNameDict    []string       `json:"scope_name_dict"`
	BaseMinute       int64          `json:"base_minute,omitempty"`
	TsBlocks         []BlockRef     `json:"ts_blocks"`
	MinuteBlocks     []BlockRef     `json:"minute_blocks,omitempty"`
	SevTextBlocks    []BlockRef     `json:"sev_text_blocks"`
	SevNumBlocks     []BlockRef     `json:"sev_num_blocks"`
	ScopeBlocks      []BlockRef     `json:"scope_blocks"`
	BodyBlocks       []BlockRef     `json:"body_blocks"`
}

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

// compactRow is completely pointer-free (noscan in Go GC) so millions of rows
// incur zero GC scanning overhead and ~5x less RAM than map-bearing OTelRow.
type compactRow struct {
	Timestamp      int64
	BodyOff        uint64
	ExtraOff       uint64
	BodyLen        uint32
	ExtraLen       uint32
	ServiceID      uint16
	SevTextID      uint16
	ScopeID        uint16
	SeverityNumber uint8
}

type splitBuffer struct {
	rows          []compactRow
	bodyArena     []byte
	extraArena    []byte
	services      []string
	svcMap        map[string]uint16
	sevTexts      []string
	sevMap        map[string]uint16
	scopes        []string
	scopeMap      map[string]uint16
	resSchemas    []string
	resSchemaMap  map[string]uint32
	resAttrs      []string
	resAttrsMap   map[string]uint32
	scopeSchemas  []string
	scopeSchemaM  map[string]uint32
	scopeVersions []string
	scopeVerMap   map[string]uint32
	scopeAttrs    []string
	scopeAttrsMap map[string]uint32
	logAttrKeys   []string
	logAttrKeyMap map[string]uint32
	mapScratch    []byte
}

func newSplitBuffer(capRows int) *splitBuffer {
	return &splitBuffer{
		rows:          make([]compactRow, 0, capRows),
		bodyArena:     make([]byte, 0, capRows*96),
		extraArena:    make([]byte, 0, capRows*96),
		svcMap:        make(map[string]uint16, 64),
		sevMap:        make(map[string]uint16, 32),
		scopeMap:      make(map[string]uint16, 256),
		resSchemaMap:  make(map[string]uint32, 16),
		resAttrsMap:   make(map[string]uint32, 256),
		scopeSchemaM:  make(map[string]uint32, 16),
		scopeVerMap:   make(map[string]uint32, 16),
		scopeAttrsMap: make(map[string]uint32, 16),
		logAttrKeyMap: make(map[string]uint32, 128),
	}
}

func (sb *splitBuffer) internSvc(s string) uint16 {
	if id, ok := sb.svcMap[s]; ok {
		return id
	}
	id := uint16(len(sb.services))
	sb.services = append(sb.services, s)
	sb.svcMap[s] = id
	return id
}

func (sb *splitBuffer) internSev(s string) uint16 {
	if id, ok := sb.sevMap[s]; ok {
		return id
	}
	id := uint16(len(sb.sevTexts))
	sb.sevTexts = append(sb.sevTexts, s)
	sb.sevMap[s] = id
	return id
}

func (sb *splitBuffer) internScope(s string) uint16 {
	if id, ok := sb.scopeMap[s]; ok {
		return id
	}
	id := uint16(len(sb.scopes))
	sb.scopes = append(sb.scopes, s)
	sb.scopeMap[s] = id
	return id
}

func internStr32(m map[string]uint32, slice *[]string, s string) uint32 {
	if id, ok := m[s]; ok {
		return id
	}
	id := uint32(len(*slice))
	*slice = append(*slice, s)
	m[s] = id
	return id
}

func internBytes32(m map[string]uint32, slice *[]string, b []byte) uint32 {
	if id, ok := m[string(b)]; ok {
		return id
	}
	s := string(b)
	id := uint32(len(*slice))
	*slice = append(*slice, s)
	m[s] = id
	return id
}

func appendUvarintStr(dst []byte, s string) []byte {
	var tmp [10]byte
	k := binary.PutUvarint(tmp[:], uint64(len(s)))
	dst = append(dst, tmp[:k]...)
	return append(dst, s...)
}

func appendSortedMap(dst []byte, m map[string]string, keyBuf []string) ([]byte, []string) {
	var tmp [10]byte
	k := binary.PutUvarint(tmp[:], uint64(len(m)))
	dst = append(dst, tmp[:k]...)
	if len(m) == 0 {
		return dst, keyBuf
	}
	keyBuf = keyBuf[:0]
	for mk := range m {
		keyBuf = append(keyBuf, mk)
	}
	sort.Strings(keyBuf)
	for _, mk := range keyBuf {
		dst = appendUvarintStr(dst, mk)
		dst = appendUvarintStr(dst, m[mk])
	}
	return dst, keyBuf
}

func (sb *splitBuffer) addRow(r *OTelRow, keyBuf []string) []string {
	bodyOff := uint64(len(sb.bodyArena))
	sb.bodyArena = append(sb.bodyArena, r.Body...)
	bodyLen := uint32(len(r.Body))

	var tmp [10]byte
	extraOff := uint64(len(sb.extraArena))
	sb.extraArena = binary.LittleEndian.AppendUint64(sb.extraArena, uint64(r.TimestampTime))
	sb.extraArena = appendHexOrRaw(sb.extraArena, r.TraceId)
	sb.extraArena = appendHexOrRaw(sb.extraArena, r.SpanId)
	sb.extraArena = append(sb.extraArena, r.TraceFlags)

	rsID := internStr32(sb.resSchemaMap, &sb.resSchemas, r.ResourceSchemaUrl)
	sb.extraArena = append(sb.extraArena, tmp[:binary.PutUvarint(tmp[:], uint64(rsID))]...)

	sb.mapScratch, keyBuf = appendSortedMap(sb.mapScratch[:0], r.ResourceAttributes, keyBuf)
	raID := internBytes32(sb.resAttrsMap, &sb.resAttrs, sb.mapScratch)
	sb.extraArena = append(sb.extraArena, tmp[:binary.PutUvarint(tmp[:], uint64(raID))]...)

	ssID := internStr32(sb.scopeSchemaM, &sb.scopeSchemas, r.ScopeSchemaUrl)
	sb.extraArena = append(sb.extraArena, tmp[:binary.PutUvarint(tmp[:], uint64(ssID))]...)

	svID := internStr32(sb.scopeVerMap, &sb.scopeVersions, r.ScopeVersion)
	sb.extraArena = append(sb.extraArena, tmp[:binary.PutUvarint(tmp[:], uint64(svID))]...)

	sb.mapScratch, keyBuf = appendSortedMap(sb.mapScratch[:0], r.ScopeAttributes, keyBuf)
	saID := internBytes32(sb.scopeAttrsMap, &sb.scopeAttrs, sb.mapScratch)
	sb.extraArena = append(sb.extraArena, tmp[:binary.PutUvarint(tmp[:], uint64(saID))]...)

	sb.extraArena, keyBuf = appendKeyInternedMap(sb.extraArena, r.LogAttributes, keyBuf, func(k string) uint32 {
		return internStr32(sb.logAttrKeyMap, &sb.logAttrKeys, k)
	})
	extraLen := uint32(uint64(len(sb.extraArena)) - extraOff)

	sb.rows = append(sb.rows, compactRow{
		Timestamp:      r.Timestamp,
		BodyOff:        bodyOff,
		ExtraOff:       extraOff,
		BodyLen:        bodyLen,
		ExtraLen:       extraLen,
		ServiceID:      sb.internSvc(r.ServiceName),
		SevTextID:      sb.internSev(r.SeverityText),
		ScopeID:        sb.internScope(r.ScopeName),
		SeverityNumber: r.SeverityNumber,
	})
	return keyBuf
}

func tsToMinute(ts int64) int64 {
	return (ts / 1_000_000_000) / 60
}

func writeColsAndExtra(sb *splitBuffer) (colsBytes []byte, extraBytes []byte, services []string, minTs, maxTs int64, err error) {
	rows := sb.rows
	n := len(rows)
	var cbuf bytes.Buffer
	cbuf.WriteString(colsMagic)

	footer := ColsFooter{
		RowCount:         uint32(n),
		FastBlockRows:    fastBlockRows,
		DictBlockRows:    dictBlockRows,
		BodyBlockRows:    bodyBlockRows,
		SeverityTextDict: sb.sevTexts,
		ScopeNameDict:    sb.scopes,
	}

	if n == 0 {
		colsBytes, err = finishAsset(&cbuf, colsMagic, &footer)
		if err != nil {
			return nil, nil, nil, 0, 0, err
		}
		extraBytes, err = writeExtraAsset(sb)
		return colsBytes, extraBytes, nil, 0, 0, err
	}

	minTs = rows[0].Timestamp
	maxTs = rows[0].Timestamp

	curSvcID := rows[0].ServiceID
	svcStart := uint32(0)
	svcMinTs := rows[0].Timestamp
	svcMaxTs := rows[0].Timestamp

	for i := 0; i < n; i++ {
		r := &rows[i]
		if r.Timestamp < minTs {
			minTs = r.Timestamp
		}
		if r.Timestamp > maxTs {
			maxTs = r.Timestamp
		}
		if r.ServiceID != curSvcID {
			name := sb.services[curSvcID]
			footer.Services = append(footer.Services, ServiceRange{
				Name:   name,
				MinDoc: svcStart,
				MaxDoc: uint32(i),
				MinTs:  svcMinTs,
				MaxTs:  svcMaxTs,
			})
			services = append(services, name)
			curSvcID = r.ServiceID
			svcStart = uint32(i)
			svcMinTs = r.Timestamp
			svcMaxTs = r.Timestamp
		} else {
			if r.Timestamp < svcMinTs {
				svcMinTs = r.Timestamp
			}
			if r.Timestamp > svcMaxTs {
				svcMaxTs = r.Timestamp
			}
		}
	}
	lastName := sb.services[curSvcID]
	footer.Services = append(footer.Services, ServiceRange{
		Name:   lastName,
		MinDoc: svcStart,
		MaxDoc: uint32(n),
		MinTs:  svcMinTs,
		MaxTs:  svcMaxTs,
	})
	services = append(services, lastName)
	footer.MinTimestamp = minTs
	footer.MaxTimestamp = maxTs
	if len(footer.SeverityTextDict) <= 256 {
		footer.SevTextWidth = 1
	} else {
		footer.SevTextWidth = 2
	}
	if len(footer.ScopeNameDict) <= 256 {
		footer.ScopeWidth = 1
	} else {
		footer.ScopeWidth = 2
	}

	var scratch []byte
	var comp []byte

	// 1. Timestamp blocks (delta zig-zag varint + ZSTD SpeedBetterCompression).
	for start := 0; start < n; start += fastBlockRows {
		end := start + fastBlockRows
		if end > n {
			end = n
		}
		scratch = scratch[:0]
		bMin := rows[start].Timestamp
		bMax := rows[start].Timestamp
		var tmp [10]byte
		binary.LittleEndian.PutUint64(tmp[:8], uint64(rows[start].Timestamp))
		scratch = append(scratch, tmp[:8]...)
		prev := rows[start].Timestamp
		for i := start + 1; i < end; i++ {
			ts := rows[i].Timestamp
			if ts < bMin {
				bMin = ts
			}
			if ts > bMax {
				bMax = ts
			}
			delta := ts - prev
			prev = ts
			k := binary.PutVarint(tmp[:], delta)
			scratch = append(scratch, tmp[:k]...)
		}
		comp = sharedZBetterEnc.EncodeAll(scratch, comp[:0])
		off := int64(cbuf.Len())
		cbuf.Write(comp)
		footer.TsBlocks = append(footer.TsBlocks, BlockRef{
			Offset: off,
			Length: int32(len(comp)),
			MinTs:  bMin,
			MaxTs:  bMax,
		})
	}

	// 1b. Compact uint16 minute-bucket blocks (offset from BaseMinute, ZSTD).
	minMin := tsToMinute(minTs)
	maxMin := tsToMinute(maxTs)
	if minMin >= 0 && maxMin >= minMin && (maxMin-minMin) <= 65535 {
		footer.BaseMinute = minMin
		for start := 0; start < n; start += fastBlockRows {
			end := start + fastBlockRows
			if end > n {
				end = n
			}
			scratch = scratch[:0]
			for i := start; i < end; i++ {
				off := uint16(tsToMinute(rows[i].Timestamp) - minMin)
				scratch = binary.LittleEndian.AppendUint16(scratch, off)
			}
			comp = sharedZBetterEnc.EncodeAll(scratch, comp[:0])
			off := int64(cbuf.Len())
			cbuf.Write(comp)
			footer.MinuteBlocks = append(footer.MinuteBlocks, BlockRef{
				Offset: off,
				Length: int32(len(comp)),
			})
		}
	}

	// 2. SeverityText dictID blocks (large 512K-row blocks + ZSTD SpeedBetterCompression).
	for start := 0; start < n; start += dictBlockRows {
		end := start + dictBlockRows
		if end > n {
			end = n
		}
		scratch = scratch[:0]
		if footer.SevTextWidth == 1 {
			for i := start; i < end; i++ {
				scratch = append(scratch, byte(rows[i].SevTextID))
			}
		} else {
			for i := start; i < end; i++ {
				scratch = binary.LittleEndian.AppendUint16(scratch, rows[i].SevTextID)
			}
		}
		comp = sharedZBetterEnc.EncodeAll(scratch, comp[:0])
		off := int64(cbuf.Len())
		cbuf.Write(comp)
		footer.SevTextBlocks = append(footer.SevTextBlocks, BlockRef{
			Offset: off,
			Length: int32(len(comp)),
		})
	}

	// 3. SeverityNumber blocks.
	for start := 0; start < n; start += fastBlockRows {
		end := start + fastBlockRows
		if end > n {
			end = n
		}
		scratch = scratch[:0]
		for i := start; i < end; i++ {
			scratch = append(scratch, rows[i].SeverityNumber)
		}
		comp = sharedZBetterEnc.EncodeAll(scratch, comp[:0])
		off := int64(cbuf.Len())
		cbuf.Write(comp)
		footer.SevNumBlocks = append(footer.SevNumBlocks, BlockRef{
			Offset: off,
			Length: int32(len(comp)),
		})
	}

	// 4. ScopeName dictID blocks (large 512K-row blocks, uint8 when <=256 + ZSTD SpeedBetterCompression).
	for start := 0; start < n; start += dictBlockRows {
		end := start + dictBlockRows
		if end > n {
			end = n
		}
		scratch = scratch[:0]
		if footer.ScopeWidth == 1 {
			for i := start; i < end; i++ {
				scratch = append(scratch, byte(rows[i].ScopeID))
			}
		} else {
			for i := start; i < end; i++ {
				scratch = binary.LittleEndian.AppendUint16(scratch, rows[i].ScopeID)
			}
		}
		comp = sharedZBetterEnc.EncodeAll(scratch, comp[:0])
		off := int64(cbuf.Len())
		cbuf.Write(comp)
		footer.ScopeBlocks = append(footer.ScopeBlocks, BlockRef{
			Offset: off,
			Length: int32(len(comp)),
		})
	}

	// 5. Body blocks (512 rows each for fast LIMIT 100, length-prefixed UTF-8 + ZSTD SpeedBetterCompression).
	for start := 0; start < n; start += bodyBlockRows {
		end := start + bodyBlockRows
		if end > n {
			end = n
		}
		scratch = scratch[:0]
		var tmp [10]byte
		for i := start; i < end; i++ {
			r := &rows[i]
			k := binary.PutUvarint(tmp[:], uint64(r.BodyLen))
			scratch = append(scratch, tmp[:k]...)
			scratch = append(scratch, sb.bodyArena[r.BodyOff:r.BodyOff+uint64(r.BodyLen)]...)
		}
		comp = sharedZBetterEnc.EncodeAll(scratch, comp[:0])
		off := int64(cbuf.Len())
		cbuf.Write(comp)
		footer.BodyBlocks = append(footer.BodyBlocks, BlockRef{
			Offset: off,
			Length: int32(len(comp)),
		})
	}

	colsBytes, err = finishAsset(&cbuf, colsMagic, &footer)
	if err != nil {
		return nil, nil, nil, 0, 0, err
	}

	// 6. Lossless columnar extra.tca storing all 10 remaining OTel columns.
	extraBytes, err = writeExtraAsset(sb)
	if err != nil {
		return nil, nil, nil, 0, 0, err
	}
	return colsBytes, extraBytes, services, minTs, maxTs, nil
}

func finishAsset(buf *bytes.Buffer, magic string, footer any) ([]byte, error) {
	raw, err := json.Marshal(footer)
	if err != nil {
		return nil, err
	}
	comp := sharedZEnc.EncodeAll(raw, nil)
	off := uint64(buf.Len())
	buf.Write(comp)
	checksum := crc32.Checksum(comp, crc32cTable)
	var trailer [24]byte
	binary.LittleEndian.PutUint64(trailer[0:8], off)
	binary.LittleEndian.PutUint32(trailer[8:12], uint32(len(comp)))
	binary.LittleEndian.PutUint32(trailer[12:16], checksum)
	copy(trailer[16:24], magic)
	buf.Write(trailer[:])
	return buf.Bytes(), nil
}

type ColsReader struct {
	ra         io.ReaderAt
	size       int64
	Footer     ColsFooter
	serviceMap map[string]ServiceRange
}

func (r *ColsReader) dictBlockRows() uint32 {
	if r.Footer.DictBlockRows > 0 {
		return r.Footer.DictBlockRows
	}
	return r.Footer.FastBlockRows
}

func (r *ColsReader) scopeWidth() uint8 {
	if r.Footer.ScopeWidth > 0 {
		return r.Footer.ScopeWidth
	}
	return 2
}

func OpenColsReader(ra io.ReaderAt, size int64) (*ColsReader, error) {
	if size < 32 {
		return nil, fmt.Errorf("cols.tca too small: %d", size)
	}
	var trailer [24]byte
	if _, err := ra.ReadAt(trailer[:], size-24); err != nil {
		return nil, fmt.Errorf("read cols.tca trailer: %w", err)
	}
	if string(trailer[16:24]) != colsMagic {
		return nil, fmt.Errorf("invalid cols.tca magic %q", string(trailer[16:24]))
	}
	footOff := int64(binary.LittleEndian.Uint64(trailer[0:8]))
	footLen := int64(binary.LittleEndian.Uint32(trailer[8:12]))
	wantCRC := binary.LittleEndian.Uint32(trailer[12:16])
	if footOff < 8 || footLen <= 0 || footOff+footLen != size-24 {
		return nil, fmt.Errorf("invalid cols.tca footer bounds off=%d len=%d size=%d", footOff, footLen, size)
	}
	comp := make([]byte, footLen)
	if _, err := ra.ReadAt(comp, footOff); err != nil {
		return nil, fmt.Errorf("read cols.tca footer: %w", err)
	}
	if got := crc32.Checksum(comp, crc32cTable); got != wantCRC {
		return nil, fmt.Errorf("cols.tca footer crc mismatch: got %x want %x", got, wantCRC)
	}
	raw, err := sharedZDec.DecodeAll(comp, nil)
	if err != nil {
		return nil, fmt.Errorf("decompress cols.tca footer: %w", err)
	}
	var f ColsFooter
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, fmt.Errorf("unmarshal cols.tca footer: %w", err)
	}
	smap := make(map[string]ServiceRange, len(f.Services))
	for _, sr := range f.Services {
		smap[sr.Name] = sr
	}
	return &ColsReader{
		ra:         ra,
		size:       size,
		Footer:     f,
		serviceMap: smap,
	}, nil
}

func (r *ColsReader) ServiceRange(name string) (ServiceRange, bool) {
	sr, ok := r.serviceMap[name]
	return sr, ok
}

func (r *ColsReader) ServiceName(docID uint32) string {
	svcs := r.Footer.Services
	idx := sort.Search(len(svcs), func(i int) bool {
		return svcs[i].MaxDoc > docID
	})
	if idx < len(svcs) && docID >= svcs[idx].MinDoc && docID < svcs[idx].MaxDoc {
		return svcs[idx].Name
	}
	return ""
}

type ColsQuerySession struct {
	r              *ColsReader
	tsBlocks       map[int][]int64
	minuteBlocks   map[int][]uint16
	sevTxtBlocks   map[int][]uint32
	sevNumBlocks   map[int][]uint8
	scopeBlocks    map[int][]uint16
	bodyBlocks     map[int][]string
	tsPrefetch     *colPrefetchBuf
	minutePrefetch *colPrefetchBuf
	sevTxtPrefetch *colPrefetchBuf
	sevNumPrefetch *colPrefetchBuf
	scopePrefetch  *colPrefetchBuf
	bodyPrefetch   *colPrefetchBuf
	sevTxtFlatBase uint32
	sevTxtFlatU8   []uint8
	sevTxtFlatU16  []uint16
	scopeFlatBase  uint32
	scopeFlatU8    []uint8
	scopeFlatU16   []uint16
	err            error
}

func (r *ColsReader) NewQuerySession() *ColsQuerySession {
	return &ColsQuerySession{r: r}
}

func (s *ColsQuerySession) Err() error { return s.err }

func (s *ColsQuerySession) readBlock(ref BlockRef) ([]byte, error) {
	comp := make([]byte, ref.Length)
	if _, err := s.r.ra.ReadAt(comp, ref.Offset); err != nil {
		return nil, err
	}
	return sharedZDec.DecodeAll(comp, nil)
}

func (s *ColsQuerySession) readBlockPrefetched(p *colPrefetchBuf, blkIdx int, ref BlockRef) ([]byte, error) {
	if comp, ok := p.slice(blkIdx, ref); ok {
		return sharedZDec.DecodeAll(comp, nil)
	}
	return s.readBlock(ref)
}

func (s *ColsQuerySession) blockRowCount(blkIdx int, blkSize uint32) int {
	start := uint32(blkIdx) * blkSize
	if start >= s.r.Footer.RowCount {
		return 0
	}
	rem := s.r.Footer.RowCount - start
	if rem > blkSize {
		return int(blkSize)
	}
	return int(rem)
}

func (s *ColsQuerySession) Timestamp(docID uint32) (int64, bool) {
	if s.err != nil {
		return 0, false
	}
	blkSize := s.r.Footer.FastBlockRows
	blkIdx := int(docID / blkSize)
	off := int(docID % blkSize)
	if s.tsBlocks == nil {
		s.tsBlocks = make(map[int][]int64, 4)
	}
	arr, ok := s.tsBlocks[blkIdx]
	if !ok {
		if blkIdx >= len(s.r.Footer.TsBlocks) {
			s.err = fmt.Errorf("ts block %d out of range", blkIdx)
			return 0, false
		}
		raw, err := s.readBlockPrefetched(s.tsPrefetch, blkIdx, s.r.Footer.TsBlocks[blkIdx])
		if err != nil {
			s.err = err
			return 0, false
		}
		cnt := s.blockRowCount(blkIdx, blkSize)
		arr = make([]int64, cnt)
		if cnt > 0 {
			if len(raw) < 8 {
				s.err = errors.New("corrupt ts block")
				return 0, false
			}
			prev := int64(binary.LittleEndian.Uint64(raw[:8]))
			arr[0] = prev
			pos := 8
			for i := 1; i < cnt; i++ {
				d, n := binary.Varint(raw[pos:])
				if n <= 0 {
					s.err = errors.New("corrupt ts varint")
					return 0, false
				}
				pos += n
				prev += d
				arr[i] = prev
			}
		}
		s.tsBlocks[blkIdx] = arr
	}
	if off >= len(arr) {
		return 0, false
	}
	return arr[off], true
}

func (s *ColsQuerySession) MinuteBucket(docID uint32) (uint32, bool) {
	if s.err != nil {
		return 0, false
	}
	if len(s.r.Footer.MinuteBlocks) == 0 {
		ts, ok := s.Timestamp(docID)
		if !ok {
			return 0, false
		}
		return uint32(tsToMinute(ts)), true
	}
	blkSize := s.r.Footer.FastBlockRows
	blkIdx := int(docID / blkSize)
	off := int(docID % blkSize)
	if s.minuteBlocks == nil {
		s.minuteBlocks = make(map[int][]uint16, 4)
	}
	arr, ok := s.minuteBlocks[blkIdx]
	if !ok {
		if blkIdx >= len(s.r.Footer.MinuteBlocks) {
			s.err = fmt.Errorf("minute block %d out of range", blkIdx)
			return 0, false
		}
		raw, err := s.readBlockPrefetched(s.minutePrefetch, blkIdx, s.r.Footer.MinuteBlocks[blkIdx])
		if err != nil {
			s.err = err
			return 0, false
		}
		cnt := s.blockRowCount(blkIdx, blkSize)
		if len(raw) < cnt*2 {
			s.err = errors.New("corrupt minute block")
			return 0, false
		}
		arr = make([]uint16, cnt)
		for i := 0; i < cnt; i++ {
			arr[i] = binary.LittleEndian.Uint16(raw[i*2 : i*2+2])
		}
		s.minuteBlocks[blkIdx] = arr
	}
	if off >= len(arr) {
		return 0, false
	}
	return uint32(s.r.Footer.BaseMinute + int64(arr[off])), true
}

func (s *ColsQuerySession) SeverityTextID(docID uint32) (uint32, bool) {
	if s.err != nil {
		return 0, false
	}
	if s.sevTxtFlatU8 != nil {
		if docID >= s.sevTxtFlatBase {
			idx := docID - s.sevTxtFlatBase
			if int(idx) < len(s.sevTxtFlatU8) {
				return uint32(s.sevTxtFlatU8[idx]), true
			}
		}
	} else if s.sevTxtFlatU16 != nil {
		if docID >= s.sevTxtFlatBase {
			idx := docID - s.sevTxtFlatBase
			if int(idx) < len(s.sevTxtFlatU16) {
				return uint32(s.sevTxtFlatU16[idx]), true
			}
		}
	}
	blkSize := s.r.dictBlockRows()
	blkIdx := int(docID / blkSize)
	off := int(docID % blkSize)
	if s.sevTxtBlocks == nil {
		s.sevTxtBlocks = make(map[int][]uint32, 4)
	}
	arr, ok := s.sevTxtBlocks[blkIdx]
	if !ok {
		raw, err := s.readBlockPrefetched(s.sevTxtPrefetch, blkIdx, s.r.Footer.SevTextBlocks[blkIdx])
		if err != nil {
			s.err = err
			return 0, false
		}
		cnt := s.blockRowCount(blkIdx, blkSize)
		arr = make([]uint32, cnt)
		if s.r.Footer.SevTextWidth == 1 {
			for i := 0; i < cnt; i++ {
				arr[i] = uint32(raw[i])
			}
		} else {
			for i := 0; i < cnt; i++ {
				arr[i] = uint32(binary.LittleEndian.Uint16(raw[i*2 : i*2+2]))
			}
		}
		s.sevTxtBlocks[blkIdx] = arr
	}
	return arr[off], true
}

func (s *ColsQuerySession) SeverityNumber(docID uint32) (uint8, bool) {
	if s.err != nil {
		return 0, false
	}
	blkSize := s.r.Footer.FastBlockRows
	blkIdx := int(docID / blkSize)
	off := int(docID % blkSize)
	if s.sevNumBlocks == nil {
		s.sevNumBlocks = make(map[int][]uint8, 4)
	}
	arr, ok := s.sevNumBlocks[blkIdx]
	if !ok {
		raw, err := s.readBlockPrefetched(s.sevNumPrefetch, blkIdx, s.r.Footer.SevNumBlocks[blkIdx])
		if err != nil {
			s.err = err
			return 0, false
		}
		s.sevNumBlocks[blkIdx] = raw
		arr = raw
	}
	return arr[off], true
}

func (s *ColsQuerySession) ScopeNameID(docID uint32) (uint32, bool) {
	if s.err != nil {
		return 0, false
	}
	if s.scopeFlatU8 != nil {
		if docID >= s.scopeFlatBase {
			idx := docID - s.scopeFlatBase
			if int(idx) < len(s.scopeFlatU8) {
				return uint32(s.scopeFlatU8[idx]), true
			}
		}
	} else if s.scopeFlatU16 != nil {
		if docID >= s.scopeFlatBase {
			idx := docID - s.scopeFlatBase
			if int(idx) < len(s.scopeFlatU16) {
				return uint32(s.scopeFlatU16[idx]), true
			}
		}
	}
	blkSize := s.r.dictBlockRows()
	blkIdx := int(docID / blkSize)
	off := int(docID % blkSize)
	if s.scopeBlocks == nil {
		s.scopeBlocks = make(map[int][]uint16, 4)
	}
	arr, ok := s.scopeBlocks[blkIdx]
	if !ok {
		raw, err := s.readBlockPrefetched(s.scopePrefetch, blkIdx, s.r.Footer.ScopeBlocks[blkIdx])
		if err != nil {
			s.err = err
			return 0, false
		}
		cnt := s.blockRowCount(blkIdx, blkSize)
		arr = make([]uint16, cnt)
		if s.r.scopeWidth() == 1 {
			for i := 0; i < cnt; i++ {
				arr[i] = uint16(raw[i])
			}
		} else {
			for i := 0; i < cnt; i++ {
				arr[i] = binary.LittleEndian.Uint16(raw[i*2 : i*2+2])
			}
		}
		s.scopeBlocks[blkIdx] = arr
	}
	return uint32(arr[off]), true
}

func (s *ColsQuerySession) Body(docID uint32) (string, error) {
	if s.err != nil {
		return "", s.err
	}
	blkSize := s.r.Footer.BodyBlockRows
	blkIdx := int(docID / blkSize)
	off := int(docID % blkSize)
	if s.bodyBlocks == nil {
		s.bodyBlocks = make(map[int][]string, 4)
	}
	arr, ok := s.bodyBlocks[blkIdx]
	if !ok {
		raw, err := s.readBlockPrefetched(s.bodyPrefetch, blkIdx, s.r.Footer.BodyBlocks[blkIdx])
		if err != nil {
			s.err = err
			return "", err
		}
		cnt := s.blockRowCount(blkIdx, blkSize)
		arr = make([]string, cnt)
		pos := 0
		for i := 0; i < cnt; i++ {
			l, n := binary.Uvarint(raw[pos:])
			if n <= 0 {
				s.err = errors.New("corrupt body varint")
				return "", s.err
			}
			pos += n
			end := pos + int(l)
			if end > len(raw) {
				s.err = errors.New("corrupt body length")
				return "", s.err
			}
			arr[i] = string(raw[pos:end])
			pos = end
		}
		s.bodyBlocks[blkIdx] = arr
	}
	return arr[off], nil
}
