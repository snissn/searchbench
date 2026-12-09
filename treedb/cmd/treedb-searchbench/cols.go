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
	"github.com/minio/minlz"
	"github.com/snissn/gomap/TreeDB/collections"
)

const (
	colsMagic     = "TDBCOL01"
	fastBlockRows        = 65536
	dictBlockRows        = 524288
	bodyBlockRows        = 512
	noIndexBodyBlockRows = 4096

	codecZSTD  uint8 = 0
	codecMinLZ uint8 = 1

	colsSortModeClustered       = "svc_min_sev_scope_ts"
	maxScopeRunsCompressedBytes = 256 << 10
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

func encodeBlock(codec uint8, raw, dst []byte, minlzLevel int) ([]byte, error) {
	if codec == codecMinLZ {
		return minlz.Encode(dst[:cap(dst)], raw, minlzLevel)
	}
	return sharedZBetterEnc.EncodeAll(raw, dst[:0]), nil
}

func decodeBlock(codec uint8, comp, dst []byte) ([]byte, error) {
	if codec == codecMinLZ {
		return minlz.AppendDecoded(dst[:0], comp)
	}
	return sharedZDec.DecodeAll(comp, dst[:0])
}

func appendDecodedBlock(codec uint8, dst, comp []byte) ([]byte, error) {
	if codec == codecMinLZ {
		return minlz.AppendDecoded(dst, comp)
	}
	return sharedZDec.DecodeAll(comp, dst)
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

type MinuteRun struct {
	MinOffset uint16 `json:"m"`
	EndDoc    uint32 `json:"e"`
}

type DictRun struct {
	DictID uint16 `json:"d"`
	EndDoc uint32 `json:"e"`
}

type ColsFooter struct {
	RowCount         uint32         `json:"row_count"`
	SortMode         string         `json:"sort_mode,omitempty"`
	MinTimestamp     int64          `json:"min_timestamp"`
	MaxTimestamp     int64          `json:"max_timestamp"`
	FastBlockRows    uint32         `json:"fast_block_rows"`
	DictBlockRows    uint32         `json:"dict_block_rows,omitempty"`
	BodyBlockRows    uint32         `json:"body_block_rows"`
	SevTextWidth     uint8          `json:"sev_text_width"`          // 1 = uint8, 2 = uint16
	ScopeWidth       uint8          `json:"scope_width,omitempty"`   // 1 = uint8, 2 = uint16 (0 => 2)
	TsCodec          uint8          `json:"ts_codec,omitempty"`      // 0 = ZSTD, 1 = MinLZ
	MinuteCodec      uint8          `json:"minute_codec,omitempty"`  // 0 = ZSTD, 1 = MinLZ
	SevTextCodec     uint8          `json:"sev_text_codec,omitempty"`
	SevNumCodec      uint8          `json:"sev_num_codec,omitempty"`
	ScopeCodec       uint8          `json:"scope_codec,omitempty"`
	BodyCodec        uint8          `json:"body_codec,omitempty"`
	Services         []ServiceRange `json:"services"`
	SeverityTextDict []string       `json:"severity_text_dict"`
	SevTextMinNum    []uint8        `json:"sev_text_min_num,omitempty"`
	SevTextMaxNum    []uint8        `json:"sev_text_max_num,omitempty"`
	ScopeNameDict    []string       `json:"scope_name_dict"`
	BaseMinute       int64          `json:"base_minute,omitempty"`
	MinuteRuns       []MinuteRun    `json:"minute_runs,omitempty"`
	SeverityRuns     []DictRun      `json:"severity_runs,omitempty"`
	ScopeRuns        []DictRun      `json:"scope_runs,omitempty"`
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
	return writeColsAndExtraWithOpts(sb, false)
}

func writeColsAndExtraWithOpts(sb *splitBuffer, noIndex bool) (colsBytes []byte, extraBytes []byte, services []string, minTs, maxTs int64, err error) {
	rows := sb.rows
	n := len(rows)
	var cbuf bytes.Buffer
	cbuf.WriteString(colsMagic)

	bodyBlkSize := bodyBlockRows
	if noIndex {
		bodyBlkSize = noIndexBodyBlockRows
	}
	footer := ColsFooter{
		RowCount:         uint32(n),
		SortMode:         colsSortModeClustered,
		FastBlockRows:    fastBlockRows,
		DictBlockRows:    dictBlockRows,
		BodyBlockRows:    uint32(bodyBlkSize),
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

	var sevMinNum, sevMaxNum []uint8
	var sevSeen []bool
	if len(footer.SeverityTextDict) > 0 {
		sevMinNum = make([]uint8, len(footer.SeverityTextDict))
		sevMaxNum = make([]uint8, len(footer.SeverityTextDict))
		sevSeen = make([]bool, len(footer.SeverityTextDict))
	}

	for i := 0; i < n; i++ {
		r := &rows[i]
		if sevID := int(r.SevTextID); sevID < len(sevSeen) {
			if !sevSeen[sevID] {
				sevSeen[sevID] = true
				sevMinNum[sevID] = r.SeverityNumber
				sevMaxNum[sevID] = r.SeverityNumber
			} else {
				if r.SeverityNumber < sevMinNum[sevID] {
					sevMinNum[sevID] = r.SeverityNumber
				}
				if r.SeverityNumber > sevMaxNum[sevID] {
					sevMaxNum[sevID] = r.SeverityNumber
				}
			}
		}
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
	footer.SevTextMinNum = sevMinNum
	footer.SevTextMaxNum = sevMaxNum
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

	footer.TsCodec = codecMinLZ
	footer.SevTextCodec = codecMinLZ
	footer.SevNumCodec = codecMinLZ
	footer.ScopeCodec = codecMinLZ
	if noIndex {
		footer.BodyCodec = codecMinLZ
	} else {
		footer.BodyCodec = codecZSTD
	}

	// 1. Timestamp blocks (delta zig-zag varint + MinLZ LevelBalancedSIMD).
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
		comp, err = encodeBlock(footer.TsCodec, scratch, comp, minlz.LevelBalancedSIMD)
		if err != nil {
			return nil, nil, nil, 0, 0, fmt.Errorf("encode ts block: %w", err)
		}
		off := int64(cbuf.Len())
		cbuf.Write(comp)
		footer.TsBlocks = append(footer.TsBlocks, BlockRef{
			Offset: off,
			Length: int32(len(comp)),
			MinTs:  bMin,
			MaxTs:  bMax,
		})
	}

	// 1b. RLE-encoded minute runs in footer (0 S3 GETs for GROUP BY minute).
	minMin := tsToMinute(minTs)
	maxMin := tsToMinute(maxTs)
	if minMin >= 0 && maxMin >= minMin && (maxMin-minMin) <= 65535 {
		footer.BaseMinute = minMin
		curOff := uint16(tsToMinute(rows[0].Timestamp) - minMin)
		for i := 1; i < n; i++ {
			off := uint16(tsToMinute(rows[i].Timestamp) - minMin)
			if off != curOff {
				footer.MinuteRuns = append(footer.MinuteRuns, MinuteRun{
					MinOffset: curOff,
					EndDoc:    uint32(i),
				})
				curOff = off
			}
		}
		footer.MinuteRuns = append(footer.MinuteRuns, MinuteRun{
			MinOffset: curOff,
			EndDoc:    uint32(n),
		})
	}

	// 1c. RLE-encoded SeverityRuns in footer (0 S3 GETs for GROUP BY SeverityText & recent).
	{
		curSev := rows[0].SevTextID
		for i := 1; i < n; i++ {
			if rows[i].SevTextID != curSev {
				footer.SeverityRuns = append(footer.SeverityRuns, DictRun{
					DictID: curSev,
					EndDoc: uint32(i),
				})
				curSev = rows[i].SevTextID
			}
		}
		footer.SeverityRuns = append(footer.SeverityRuns, DictRun{
			DictID: curSev,
			EndDoc: uint32(n),
		})
	}

	// 1d. RLE-encoded ScopeRuns in footer (0 S3 GETs for GROUP BY ScopeName & monotonic recent).
	// Guard compressed footer contribution at 256 KiB/split; fall back cleanly to MinLZ ScopeBlocks if larger.
	{
		scopeRuns := make([]DictRun, 0, 256)
		curScope := rows[0].ScopeID
		for i := 1; i < n; i++ {
			if rows[i].ScopeID != curScope {
				scopeRuns = append(scopeRuns, DictRun{
					DictID: curScope,
					EndDoc: uint32(i),
				})
				curScope = rows[i].ScopeID
			}
		}
		scopeRuns = append(scopeRuns, DictRun{
			DictID: curScope,
			EndDoc: uint32(n),
		})
		if rawSR, merr := json.Marshal(scopeRuns); merr == nil {
			if len(sharedZEnc.EncodeAll(rawSR, nil)) <= maxScopeRunsCompressedBytes {
				footer.ScopeRuns = scopeRuns
			}
		}
	}

	// 2. SeverityText dictID blocks (large 512K-row blocks + MinLZ LevelSmallestSIMD).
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
		comp, err = encodeBlock(footer.SevTextCodec, scratch, comp, minlz.LevelSmallestSIMD)
		if err != nil {
			return nil, nil, nil, 0, 0, fmt.Errorf("encode sev_text block: %w", err)
		}
		off := int64(cbuf.Len())
		cbuf.Write(comp)
		footer.SevTextBlocks = append(footer.SevTextBlocks, BlockRef{
			Offset: off,
			Length: int32(len(comp)),
		})
	}

	// 3. SeverityNumber blocks (MinLZ LevelSmallestSIMD).
	for start := 0; start < n; start += fastBlockRows {
		end := start + fastBlockRows
		if end > n {
			end = n
		}
		scratch = scratch[:0]
		for i := start; i < end; i++ {
			scratch = append(scratch, rows[i].SeverityNumber)
		}
		comp, err = encodeBlock(footer.SevNumCodec, scratch, comp, minlz.LevelSmallestSIMD)
		if err != nil {
			return nil, nil, nil, 0, 0, fmt.Errorf("encode sev_num block: %w", err)
		}
		off := int64(cbuf.Len())
		cbuf.Write(comp)
		footer.SevNumBlocks = append(footer.SevNumBlocks, BlockRef{
			Offset: off,
			Length: int32(len(comp)),
		})
	}

	// 4. ScopeName dictID blocks (large 512K-row blocks, uint8 when <=256 + MinLZ LevelSmallestSIMD).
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
		comp, err = encodeBlock(footer.ScopeCodec, scratch, comp, minlz.LevelSmallestSIMD)
		if err != nil {
			return nil, nil, nil, 0, 0, fmt.Errorf("encode scope block: %w", err)
		}
		off := int64(cbuf.Len())
		cbuf.Write(comp)
		footer.ScopeBlocks = append(footer.ScopeBlocks, BlockRef{
			Offset: off,
			Length: int32(len(comp)),
		})
	}

	// 5. Body blocks (512 rows + ZSTD for indexed LIMIT 100; 4096 rows + MinLZ LevelSmallestSIMD for --no-index streaming scan).
	for start := 0; start < n; start += bodyBlkSize {
		end := start + bodyBlkSize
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
		comp, err = encodeBlock(footer.BodyCodec, scratch, comp, minlz.LevelSmallestSIMD)
		if err != nil {
			return nil, nil, nil, 0, 0, fmt.Errorf("encode body block: %w", err)
		}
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
	ra              io.ReaderAt
	size            int64
	Footer          ColsFooter
	serviceMap      map[string]ServiceRange
	minuteDocRuns   []collections.TextV3DocRun
	minuteNumBucket int
	severityDocRuns []collections.TextV3DocRun
	scopeDocRuns    []collections.TextV3DocRun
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
	var minDocRuns []collections.TextV3DocRun
	var minNumBuckets int
	if len(f.MinuteRuns) > 0 {
		minDocRuns = make([]collections.TextV3DocRun, len(f.MinuteRuns))
		var maxOff uint32
		for i, r := range f.MinuteRuns {
			b := uint32(r.MinOffset)
			if b > maxOff {
				maxOff = b
			}
			minDocRuns[i] = collections.TextV3DocRun{Bucket: b, EndDoc: r.EndDoc}
		}
		minNumBuckets = int(maxOff) + 1
	}
	var sevDocRuns []collections.TextV3DocRun
	if len(f.SeverityRuns) > 0 {
		sevDocRuns = make([]collections.TextV3DocRun, len(f.SeverityRuns))
		for i, r := range f.SeverityRuns {
			sevDocRuns[i] = collections.TextV3DocRun{Bucket: uint32(r.DictID), EndDoc: r.EndDoc}
		}
	}
	var scopeDocRuns []collections.TextV3DocRun
	if len(f.ScopeRuns) > 0 {
		scopeDocRuns = make([]collections.TextV3DocRun, len(f.ScopeRuns))
		for i, r := range f.ScopeRuns {
			scopeDocRuns[i] = collections.TextV3DocRun{Bucket: uint32(r.DictID), EndDoc: r.EndDoc}
		}
	}
	return &ColsReader{
		ra:              ra,
		size:            size,
		Footer:          f,
		serviceMap:      smap,
		minuteDocRuns:   minDocRuns,
		minuteNumBucket: minNumBuckets,
		severityDocRuns: sevDocRuns,
		scopeDocRuns:    scopeDocRuns,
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

// tsBlockMatch classifies a TsBlock against [minTs, maxTs] using only footer
// metadata (0 S3 GETs):
//   -1: no doc in blkIdx can satisfy [minTs, maxTs]
//   +1: every doc in blkIdx satisfies [minTs, maxTs]
//    0: blkIdx partially overlaps and per-doc Timestamp check is needed.
func (r *ColsReader) tsBlockMatch(blkIdx int, hasMinTs bool, minTs int64, hasMaxTs bool, maxTs int64) int {
	if !hasMinTs && !hasMaxTs {
		return 1
	}
	if blkIdx < 0 || blkIdx >= len(r.Footer.TsBlocks) {
		return 0
	}
	blk := r.Footer.TsBlocks[blkIdx]
	if (hasMinTs && blk.MaxTs < minTs) || (hasMaxTs && blk.MinTs > maxTs) {
		return -1
	}
	if (!hasMinTs || blk.MinTs >= minTs) && (!hasMaxTs || blk.MaxTs <= maxTs) {
		return 1
	}
	return 0
}

// tightenRangeByTsBlocks narrows [minDoc, maxDoc) to only the TsBlocks
// overlapping [minTs, maxTs] using footer metadata (0 S3 GETs). It also
// returns the tight upper bound on MaxTs from the first overlapping block
// (valid because each service slice is sorted by Timestamp DESC).
func (r *ColsReader) tightenRangeByTsBlocks(minDoc, maxDoc uint32, hasMinTs bool, minTs int64, hasMaxTs bool, maxTs int64) (newMin, newMax uint32, firstBlkMaxTs int64, hasFirstMax bool, ok bool) {
	if maxDoc <= minDoc {
		return 0, 0, 0, false, false
	}
	if (!hasMinTs && !hasMaxTs) || len(r.Footer.TsBlocks) == 0 || r.Footer.FastBlockRows == 0 {
		return minDoc, maxDoc, 0, false, true
	}
	blkSize := r.Footer.FastBlockRows
	firstBlk := int(minDoc / blkSize)
	lastDoc := maxDoc - 1
	if r.Footer.RowCount > 0 && lastDoc >= r.Footer.RowCount {
		lastDoc = r.Footer.RowCount - 1
	}
	lastBlk := int(lastDoc / blkSize)
	if firstBlk >= len(r.Footer.TsBlocks) {
		return 0, 0, 0, false, false
	}
	if lastBlk >= len(r.Footer.TsBlocks) {
		lastBlk = len(r.Footer.TsBlocks) - 1
	}
	ovFirst := -1
	ovLast := -1
	for b := firstBlk; b <= lastBlk; b++ {
		if r.tsBlockMatch(b, hasMinTs, minTs, hasMaxTs, maxTs) >= 0 {
			if ovFirst == -1 {
				ovFirst = b
			}
			ovLast = b
		}
	}
	if ovFirst == -1 {
		return 0, 0, 0, false, false
	}
	newMin = minDoc
	if start := uint32(ovFirst) * blkSize; start > newMin {
		newMin = start
	}
	newMax = maxDoc
	if end := uint32(ovLast+1) * blkSize; end < newMax {
		newMax = end
	}
	if newMax <= newMin {
		return 0, 0, 0, false, false
	}
	return newMin, newMax, r.Footer.TsBlocks[ovFirst].MaxTs, true, true
}

func (r *ColsReader) hasSevNumBounds() bool {
	n := len(r.Footer.SeverityTextDict)
	return n > 0 && len(r.Footer.SevTextMinNum) == n && len(r.Footer.SevTextMaxNum) == n
}

// tightenRangeBySeverity narrows [minDoc, maxDoc) using footer SeverityRuns and
// per-SeverityText [SevTextMinNum, SevTextMaxNum] bounds (0 S3 GETs).
//   - exactAll: true when every doc in [newMin, newMax) is guaranteed >= minSev.
//   - needNumBlocks: true when at least one overlapping run spans across minSev
//     (SevTextMinNum < minSev <= SevTextMaxNum) or severity bounds are absent.
//   - ok: false when NO doc in [minDoc, maxDoc) can satisfy SeverityNumber >= minSev.
func (r *ColsReader) tightenRangeBySeverity(minDoc, maxDoc uint32, minSev uint8) (newMin, newMax uint32, exactAll, needNumBlocks, ok bool) {
	if maxDoc <= minDoc {
		return 0, 0, true, false, false
	}
	if minSev == 0 {
		return minDoc, maxDoc, true, false, true
	}
	if !r.hasSevNumBounds() {
		return minDoc, maxDoc, false, true, true
	}
	sevMin := r.Footer.SevTextMinNum
	sevMax := r.Footer.SevTextMaxNum
	runs := r.Footer.SeverityRuns
	if len(runs) == 0 {
		anyPossible := false
		allExact := true
		for i := range sevMax {
			if sevMax[i] >= minSev {
				anyPossible = true
			}
			if sevMin[i] < minSev {
				allExact = false
			}
		}
		if !anyPossible {
			return 0, 0, true, false, false
		}
		if allExact {
			return minDoc, maxDoc, true, false, true
		}
		return minDoc, maxDoc, false, true, true
	}

	firstRun := 0
	if len(runs) > 1 && minDoc > 0 {
		firstRun = sort.Search(len(runs), func(i int) bool {
			return runs[i].EndDoc > minDoc
		})
	}
	foundMatch := false
	sawRejectedAfterMatch := false
	hasInteriorRejected := false
	for i := firstRun; i < len(runs); i++ {
		var rStart uint32
		if i > 0 {
			rStart = runs[i-1].EndDoc
		}
		if rStart >= maxDoc {
			break
		}
		if rStart < minDoc {
			rStart = minDoc
		}
		rEnd := runs[i].EndDoc
		if rEnd > maxDoc {
			rEnd = maxDoc
		}
		if rEnd <= rStart {
			continue
		}
		id := int(runs[i].DictID)
		if id >= len(sevMax) {
			if !foundMatch {
				foundMatch = true
				newMin = rStart
			} else if sawRejectedAfterMatch {
				hasInteriorRejected = true
			}
			newMax = rEnd
			needNumBlocks = true
			continue
		}
		if sevMax[id] < minSev {
			if foundMatch {
				sawRejectedAfterMatch = true
			}
			continue
		}
		if !foundMatch {
			foundMatch = true
			newMin = rStart
		} else if sawRejectedAfterMatch {
			hasInteriorRejected = true
		}
		newMax = rEnd
		if sevMin[id] < minSev {
			needNumBlocks = true
		}
	}
	if !foundMatch {
		return 0, 0, true, false, false
	}
	exactAll = !hasInteriorRejected && !needNumBlocks
	return newMin, newMax, exactAll, needNumBlocks, true
}

// BuildMonotonicSlices constructs contiguous docID slices for Timestamp DESC
// top-K queries.
//   - For legacy splits (SortMode == ""), each ServiceRange is already strictly
//     Timestamp DESC, so 1 slice per matching service is returned with monotonic=true.
//   - For clustered splits (SortMode == "svc_min_sev_scope_ts"):
//     * If SeverityRuns and ScopeRuns are both present, we intersect
//       ServiceRange x MinuteRuns x SeverityRuns x ScopeRuns to emit exact
//       (Service, Minute, Severity, Scope) sub-slices where Timestamp is strictly
//       non-increasing (monotonic=true), skipping minutes outside [minTs, maxTs]
//       and SeverityRuns where SevTextMaxNum[DictID] < minSeverity.
//     * If ScopeRuns is absent (fallback), we emit (Service, Minute[, Severity])
//       slices with exact minute upper-bound MaxScore and monotonic=false so
//       callers do NOT early-exit mid-minute.
//   - sevExactSatisfied is true when minSeverity == 0 or every emitted slice is
//     guaranteed to have SeverityNumber >= minSeverity (allowing callers to skip
//     PrefetchSeverityNumberForSlices and per-doc SeverityNumber checks).
func (r *ColsReader) BuildMonotonicSlices(service string, hasMinTs bool, minTs int64, hasMaxTs bool, maxTs int64, minSeverity uint8) ([]collections.TextV3SortedSlice, bool, bool) {
	hasSevStats := minSeverity > 0 && r.hasSevNumBounds()
	sevMinNum := r.Footer.SevTextMinNum
	sevMaxNum := r.Footer.SevTextMaxNum
	allSevExact := minSeverity == 0
	if hasSevStats {
		anySevPossible := false
		allSevExact = true
		for i := range sevMaxNum {
			if sevMaxNum[i] >= minSeverity {
				anySevPossible = true
			}
			if sevMinNum[i] < minSeverity {
				allSevExact = false
			}
		}
		if !anySevPossible {
			return nil, true, true
		}
	}

	var candidates []ServiceRange
	if service != "" {
		sr, ok := r.ServiceRange(service)
		if !ok {
			return nil, true, true
		}
		candidates = []ServiceRange{sr}
	} else {
		candidates = r.Footer.Services
	}

	if r.Footer.SortMode != colsSortModeClustered {
		slices := make([]collections.TextV3SortedSlice, 0, len(candidates))
		for _, sr := range candidates {
			if (hasMinTs && sr.MaxTs < minTs) || (hasMaxTs && sr.MinTs > maxTs) {
				continue
			}
			minDoc, maxDoc := sr.MinDoc, sr.MaxDoc
			maxScore := sr.MaxTs
			if hasMinTs || hasMaxTs {
				newMin, newMax, firstMaxTs, hasFirstMax, ok := r.tightenRangeByTsBlocks(minDoc, maxDoc, hasMinTs, minTs, hasMaxTs, maxTs)
				if !ok {
					continue
				}
				minDoc, maxDoc = newMin, newMax
				if hasFirstMax && firstMaxTs < maxScore {
					maxScore = firstMaxTs
				}
			}
			if hasMaxTs && maxScore > maxTs {
				maxScore = maxTs
			}
			slices = append(slices, collections.TextV3SortedSlice{
				MinDoc:      minDoc,
				MaxDoc:      maxDoc,
				MaxScore:    maxScore,
				HasMaxScore: true,
			})
		}
		return slices, true, allSevExact
	}

	minRuns := r.Footer.MinuteRuns
	sevRuns := r.Footer.SeverityRuns
	scopeRuns := r.Footer.ScopeRuns
	baseMin := r.Footer.BaseMinute
	hasExactSubRuns := len(sevRuns) > 0 && len(scopeRuns) > 0
	canFilterSevRuns := hasSevStats && len(sevRuns) > 0
	fastBlkRows := r.Footer.FastBlockRows
	tsBlocks := r.Footer.TsBlocks
	sevExactSatisfied := allSevExact || (canFilterSevRuns && len(minRuns) > 0)

	slices := make([]collections.TextV3SortedSlice, 0, len(candidates)*4)
	for _, sr := range candidates {
		if (hasMinTs && sr.MaxTs < minTs) || (hasMaxTs && sr.MinTs > maxTs) {
			continue
		}
		if len(minRuns) == 0 {
			maxScore := sr.MaxTs
			if hasMaxTs && maxScore > maxTs {
				maxScore = maxTs
			}
			if !allSevExact {
				sevExactSatisfied = false
			}
			slices = append(slices, collections.TextV3SortedSlice{
				MinDoc:      sr.MinDoc,
				MaxDoc:      sr.MaxDoc,
				MaxScore:    maxScore,
				HasMaxScore: true,
			})
			continue
		}

		// Find first MinuteRun overlapping sr.MinDoc.
		mi := sort.Search(len(minRuns), func(i int) bool {
			return minRuns[i].EndDoc > sr.MinDoc
		})
		var si, sci int
		if hasExactSubRuns || canFilterSevRuns {
			si = sort.Search(len(sevRuns), func(i int) bool {
				return sevRuns[i].EndDoc > sr.MinDoc
			})
		}
		if hasExactSubRuns {
			sci = sort.Search(len(scopeRuns), func(i int) bool {
				return scopeRuns[i].EndDoc > sr.MinDoc
			})
		}

		for ; mi < len(minRuns); mi++ {
			var mStart uint32
			if mi > 0 {
				mStart = minRuns[mi-1].EndDoc
			}
			if mStart >= sr.MaxDoc {
				break
			}
			if mStart < sr.MinDoc {
				mStart = sr.MinDoc
			}
			mEnd := minRuns[mi].EndDoc
			if mEnd > sr.MaxDoc {
				mEnd = sr.MaxDoc
			}
			if mEnd <= mStart {
				continue
			}

			mEpoch := baseMin + int64(minRuns[mi].MinOffset)
			minuteMinTs := mEpoch * 60 * 1_000_000_000
			minuteMaxTs := (mEpoch+1)*60*1_000_000_000 - 1
			if (hasMinTs && minuteMaxTs < minTs) || (hasMaxTs && minuteMinTs > maxTs) {
				continue
			}

			mMaxScore := sr.MaxTs
			if minuteMaxTs < mMaxScore {
				mMaxScore = minuteMaxTs
			}
			if hasMaxTs && maxTs < mMaxScore {
				mMaxScore = maxTs
			}

			if !hasExactSubRuns {
				if canFilterSevRuns {
					for si < len(sevRuns) && sevRuns[si].EndDoc <= mStart {
						si++
					}
					cur := mStart
					for cur < mEnd && si < len(sevRuns) {
						nextEnd := mEnd
						if sevRuns[si].EndDoc < nextEnd {
							nextEnd = sevRuns[si].EndDoc
						}
						sevID := int(sevRuns[si].DictID)
						if sevID < len(sevMaxNum) && sevMaxNum[sevID] < minSeverity {
							cur = nextEnd
							if sevRuns[si].EndDoc <= cur {
								si++
							}
							continue
						}
						if nextEnd > cur {
							if sevID >= len(sevMinNum) || sevMinNum[sevID] < minSeverity {
								sevExactSatisfied = false
							}
							slices = append(slices, collections.TextV3SortedSlice{
								MinDoc:      cur,
								MaxDoc:      nextEnd,
								MaxScore:    mMaxScore,
								HasMaxScore: true,
							})
						}
						cur = nextEnd
						if sevRuns[si].EndDoc <= cur {
							si++
						}
					}
					continue
				}
				if !allSevExact {
					sevExactSatisfied = false
				}
				slices = append(slices, collections.TextV3SortedSlice{
					MinDoc:      mStart,
					MaxDoc:      mEnd,
					MaxScore:    mMaxScore,
					HasMaxScore: true,
				})
				continue
			}

			// Advance si and sci to cover mStart.
			for si < len(sevRuns) && sevRuns[si].EndDoc <= mStart {
				si++
			}
			for sci < len(scopeRuns) && scopeRuns[sci].EndDoc <= mStart {
				sci++
			}

			cur := mStart
			for cur < mEnd && si < len(sevRuns) && sci < len(scopeRuns) {
				sevID := int(sevRuns[si].DictID)
				if canFilterSevRuns && sevID < len(sevMaxNum) && sevMaxNum[sevID] < minSeverity {
					skipEnd := mEnd
					if sevRuns[si].EndDoc < skipEnd {
						skipEnd = sevRuns[si].EndDoc
					}
					cur = skipEnd
					if sevRuns[si].EndDoc <= cur {
						si++
					}
					for sci < len(scopeRuns) && scopeRuns[sci].EndDoc <= cur {
						sci++
					}
					continue
				}
				nextEnd := mEnd
				if sevRuns[si].EndDoc < nextEnd {
					nextEnd = sevRuns[si].EndDoc
				}
				if scopeRuns[sci].EndDoc < nextEnd {
					nextEnd = scopeRuns[sci].EndDoc
				}
				if nextEnd > cur {
					if minSeverity > 0 && (!canFilterSevRuns || sevID >= len(sevMinNum) || sevMinNum[sevID] < minSeverity) {
						sevExactSatisfied = false
					}
					sMax := mMaxScore
					if fastBlkRows > 0 && len(tsBlocks) > 0 {
						blk := int(cur / fastBlkRows)
						if blk < len(tsBlocks) && tsBlocks[blk].MaxTs < sMax {
							sMax = tsBlocks[blk].MaxTs
						}
					}
					slices = append(slices, collections.TextV3SortedSlice{
						MinDoc:      cur,
						MaxDoc:      nextEnd,
						MaxScore:    sMax,
						HasMaxScore: true,
					})
				}
				cur = nextEnd
				if si < len(sevRuns) && sevRuns[si].EndDoc <= cur {
					si++
				}
				if sci < len(scopeRuns) && scopeRuns[sci].EndDoc <= cur {
					sci++
				}
			}
		}
	}
	return slices, hasExactSubRuns && len(minRuns) > 0, sevExactSatisfied
}

func resolveDictRun(runs []DictRun, docID uint32, cursor *int) (uint32, bool) {
	if len(runs) == 1 {
		if docID >= runs[0].EndDoc {
			return 0, false
		}
		return uint32(runs[0].DictID), true
	}
	cur := *cursor
	if cur < len(runs) && (cur == 0 || docID >= runs[cur-1].EndDoc) {
		for cur < len(runs) && docID >= runs[cur].EndDoc {
			cur++
		}
		if cur < len(runs) {
			*cursor = cur
			return uint32(runs[cur].DictID), true
		}
		return 0, false
	}
	idx := sort.Search(len(runs), func(i int) bool {
		return runs[i].EndDoc > docID
	})
	if idx >= len(runs) {
		return 0, false
	}
	*cursor = idx
	return uint32(runs[idx].DictID), true
}

type ColsQuerySession struct {
	r               *ColsReader
	tsBlocks        map[int][]int64
	minuteBlocks    map[int][]uint16
	sevTxtBlocks    map[int][]uint32
	sevNumBlocks    map[int][]uint8
	scopeBlocks     map[int][]uint16
	bodyBlocks      map[int][]string
	tsPrefetch      *colPrefetchBuf
	minutePrefetch  *colPrefetchBuf
	sevTxtPrefetch  *colPrefetchBuf
	sevNumPrefetch  *colPrefetchBuf
	scopePrefetch   *colPrefetchBuf
	bodyPrefetch    *colPrefetchBuf
	sevTxtFlatBase  uint32
	sevTxtFlatU8    []uint8
	sevTxtFlatU16   []uint16
	scopeFlatBase   uint32
	scopeFlatU8     []uint8
	scopeFlatU16    []uint16
	minuteRunCursor int
	sevRunCursor    int
	scopeRunCursor  int
	err             error
}

func (r *ColsReader) NewQuerySession() *ColsQuerySession {
	return &ColsQuerySession{r: r}
}

// Close returns pooled flat column buffers back to sync.Pool.
// Callers using async prefetch must wait for prefetch completion before Close.
func (s *ColsQuerySession) Close() {
	if s == nil {
		return
	}
	if s.sevTxtFlatU8 != nil {
		putFlatU8(s.sevTxtFlatU8)
		s.sevTxtFlatU8 = nil
	}
	if s.sevTxtFlatU16 != nil {
		putFlatU16(s.sevTxtFlatU16)
		s.sevTxtFlatU16 = nil
	}
	if s.scopeFlatU8 != nil {
		putFlatU8(s.scopeFlatU8)
		s.scopeFlatU8 = nil
	}
	if s.scopeFlatU16 != nil {
		putFlatU16(s.scopeFlatU16)
		s.scopeFlatU16 = nil
	}
}

func (s *ColsQuerySession) Err() error { return s.err }

func (s *ColsQuerySession) readBlock(codec uint8, ref BlockRef) ([]byte, error) {
	comp := make([]byte, ref.Length)
	if _, err := s.r.ra.ReadAt(comp, ref.Offset); err != nil {
		return nil, err
	}
	return decodeBlock(codec, comp, nil)
}

func (s *ColsQuerySession) readBlockPrefetched(codec uint8, p *colPrefetchBuf, blkIdx int, ref BlockRef) ([]byte, error) {
	if comp, ok := p.slice(blkIdx, ref); ok {
		return decodeBlock(codec, comp, nil)
	}
	return s.readBlock(codec, ref)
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
		raw, err := s.readBlockPrefetched(s.r.Footer.TsCodec, s.tsPrefetch, blkIdx, s.r.Footer.TsBlocks[blkIdx])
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
	if runs := s.r.Footer.MinuteRuns; len(runs) > 0 {
		if len(runs) == 1 {
			if docID >= runs[0].EndDoc {
				return 0, false
			}
			return uint32(s.r.Footer.BaseMinute + int64(runs[0].MinOffset)), true
		}
		cur := s.minuteRunCursor
		if cur < len(runs) && (cur == 0 || docID >= runs[cur-1].EndDoc) {
			for cur < len(runs) && docID >= runs[cur].EndDoc {
				cur++
			}
			if cur < len(runs) {
				s.minuteRunCursor = cur
				return uint32(s.r.Footer.BaseMinute + int64(runs[cur].MinOffset)), true
			}
			return 0, false
		}
		idx := sort.Search(len(runs), func(i int) bool {
			return runs[i].EndDoc > docID
		})
		if idx >= len(runs) {
			return 0, false
		}
		s.minuteRunCursor = idx
		return uint32(s.r.Footer.BaseMinute + int64(runs[idx].MinOffset)), true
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
		raw, err := s.readBlockPrefetched(s.r.Footer.MinuteCodec, s.minutePrefetch, blkIdx, s.r.Footer.MinuteBlocks[blkIdx])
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
	if runs := s.r.Footer.SeverityRuns; len(runs) > 0 {
		return resolveDictRun(runs, docID, &s.sevRunCursor)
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
		raw, err := s.readBlockPrefetched(s.r.Footer.SevTextCodec, s.sevTxtPrefetch, blkIdx, s.r.Footer.SevTextBlocks[blkIdx])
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
		raw, err := s.readBlockPrefetched(s.r.Footer.SevNumCodec, s.sevNumPrefetch, blkIdx, s.r.Footer.SevNumBlocks[blkIdx])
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
	if runs := s.r.Footer.ScopeRuns; len(runs) > 0 {
		return resolveDictRun(runs, docID, &s.scopeRunCursor)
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
		raw, err := s.readBlockPrefetched(s.r.Footer.ScopeCodec, s.scopePrefetch, blkIdx, s.r.Footer.ScopeBlocks[blkIdx])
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
		raw, err := s.readBlockPrefetched(s.r.Footer.BodyCodec, s.bodyPrefetch, blkIdx, s.r.Footer.BodyBlocks[blkIdx])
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
