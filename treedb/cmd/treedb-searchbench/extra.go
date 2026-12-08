package main

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"sort"
	"unsafe"
)

const (
	extraMagic   = "TDBEXT02"
	extraBlkRows = 262144

	hexTagEmpty = 0
	hexTag16    = 1 // 32-char lowercase hex -> 16 binary bytes
	hexTag8     = 2 // 16-char lowercase hex -> 8 binary bytes
	hexTagRaw   = 3 // arbitrary string: uvarint len + raw bytes

	colModeDirect = 0
	colModeDict   = 1
)

type ExtraFooter struct {
	RowCount          uint32     `json:"row_count"`
	BlockRows         uint32     `json:"block_rows"`
	DictBlock         BlockRef   `json:"dict_block"`
	ResSchemaWidth    uint8      `json:"res_schema_width"`
	ResAttrsWidth     uint8      `json:"res_attrs_width"`
	ScopeSchemaWidth  uint8      `json:"scope_schema_width"`
	ScopeVersionWidth uint8      `json:"scope_version_width"`
	ScopeAttrsWidth   uint8      `json:"scope_attrs_width"`
	TsTimeBlocks      []BlockRef `json:"ts_time_blocks"`
	TraceIDBlocks     []BlockRef `json:"trace_id_blocks"`
	SpanIDBlocks      []BlockRef `json:"span_id_blocks"`
	TraceFlagsBlocks  []BlockRef `json:"trace_flags_blocks"`
	ResSchemaBlocks   []BlockRef `json:"res_schema_blocks"`
	ResAttrsBlocks    []BlockRef `json:"res_attrs_blocks"`
	ScopeSchemaBlocks []BlockRef `json:"scope_schema_blocks"`
	ScopeVerBlocks    []BlockRef `json:"scope_ver_blocks"`
	ScopeAttrsBlocks  []BlockRef `json:"scope_attrs_blocks"`
	LogAttrsBlocks    []BlockRef `json:"log_attrs_blocks"`
}

type ExtraRow struct {
	TimestampTime      int64
	TraceId            string
	SpanId             string
	TraceFlags         uint8
	ResourceSchemaUrl  string
	ResourceAttributes map[string]string
	ScopeSchemaUrl     string
	ScopeVersion       string
	ScopeAttributes    map[string]string
	LogAttributes      map[string]string
}

func isLowerHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func appendHexOrRaw(dst []byte, s string) []byte {
	if len(s) == 0 {
		return append(dst, hexTagEmpty)
	}
	if len(s) == 32 && isLowerHex(s) {
		dst = append(dst, hexTag16)
		var bin [16]byte
		_, _ = hex.Decode(bin[:], []byte(s))
		return append(dst, bin[:]...)
	}
	if len(s) == 16 && isLowerHex(s) {
		dst = append(dst, hexTag8)
		var bin [8]byte
		_, _ = hex.Decode(bin[:], []byte(s))
		return append(dst, bin[:]...)
	}
	dst = append(dst, hexTagRaw)
	return appendUvarintStr(dst, s)
}

func readHexOrRawSlice(src []byte, pos int) (slice []byte, nextPos int, err error) {
	if pos >= len(src) {
		return nil, pos, errors.New("truncated hex/raw tag")
	}
	tag := src[pos]
	switch tag {
	case hexTagEmpty:
		return src[pos : pos+1], pos + 1, nil
	case hexTag16:
		if pos+17 > len(src) {
			return nil, pos, errors.New("truncated hex16")
		}
		return src[pos : pos+17], pos + 17, nil
	case hexTag8:
		if pos+9 > len(src) {
			return nil, pos, errors.New("truncated hex8")
		}
		return src[pos : pos+9], pos + 9, nil
	case hexTagRaw:
		l, n := binary.Uvarint(src[pos+1:])
		if n <= 0 {
			return nil, pos, errors.New("corrupt hexRaw len")
		}
		end := pos + 1 + n + int(l)
		if end > len(src) {
			return nil, pos, errors.New("truncated hexRaw")
		}
		return src[pos:end], end, nil
	default:
		return nil, pos, fmt.Errorf("unknown hex/raw tag %d", tag)
	}
}

func decodeHexOrRaw(blob []byte) (string, error) {
	if len(blob) == 0 {
		return "", errors.New("empty hex/raw blob")
	}
	switch blob[0] {
	case hexTagEmpty:
		return "", nil
	case hexTag16:
		if len(blob) != 17 {
			return "", errors.New("invalid hex16 length")
		}
		return hex.EncodeToString(blob[1:17]), nil
	case hexTag8:
		if len(blob) != 9 {
			return "", errors.New("invalid hex8 length")
		}
		return hex.EncodeToString(blob[1:9]), nil
	case hexTagRaw:
		l, n := binary.Uvarint(blob[1:])
		if n <= 0 || 1+n+int(l) != len(blob) {
			return "", errors.New("invalid hexRaw blob")
		}
		return string(blob[1+n : 1+n+int(l)]), nil
	default:
		return "", fmt.Errorf("unknown hex/raw tag %d", blob[0])
	}
}

func appendKeyInternedMap(dst []byte, m map[string]string, keyBuf []string, internKey func(string) uint32) ([]byte, []string) {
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
		kid := internKey(mk)
		k = binary.PutUvarint(tmp[:], uint64(kid))
		dst = append(dst, tmp[:k]...)
		dst = appendUvarintStr(dst, m[mk])
	}
	return dst, keyBuf
}

func decodeSortedMap(raw []byte) (map[string]string, error) {
	cnt, n := binary.Uvarint(raw)
	if n <= 0 {
		return nil, errors.New("corrupt map count")
	}
	if cnt == 0 {
		return map[string]string{}, nil
	}
	pos := n
	out := make(map[string]string, int(cnt))
	for i := uint64(0); i < cnt; i++ {
		kl, kn := binary.Uvarint(raw[pos:])
		if kn <= 0 || pos+kn+int(kl) > len(raw) {
			return nil, errors.New("corrupt map key")
		}
		pos += kn
		key := string(raw[pos : pos+int(kl)])
		pos += int(kl)

		vl, vn := binary.Uvarint(raw[pos:])
		if vn <= 0 || pos+vn+int(vl) > len(raw) {
			return nil, errors.New("corrupt map val")
		}
		pos += vn
		val := string(raw[pos : pos+int(vl)])
		pos += int(vl)
		out[key] = val
	}
	return out, nil
}

func decodeKeyInternedMap(raw []byte, keyDict []string) (map[string]string, error) {
	cnt, n := binary.Uvarint(raw)
	if n <= 0 {
		return nil, errors.New("corrupt key-interned map count")
	}
	if cnt == 0 {
		return map[string]string{}, nil
	}
	pos := n
	out := make(map[string]string, int(cnt))
	for i := uint64(0); i < cnt; i++ {
		kid, kn := binary.Uvarint(raw[pos:])
		if kn <= 0 || int(kid) >= len(keyDict) {
			return nil, errors.New("corrupt map key id")
		}
		pos += kn
		vl, vn := binary.Uvarint(raw[pos:])
		if vn <= 0 || pos+vn+int(vl) > len(raw) {
			return nil, errors.New("corrupt map val")
		}
		pos += vn
		val := string(raw[pos : pos+int(vl)])
		pos += int(vl)
		out[keyDict[kid]] = val
	}
	return out, nil
}

func dictWidth(n int) uint8 {
	switch {
	case n <= 256:
		return 1
	case n <= 65536:
		return 2
	default:
		return 4
	}
}

func appendDictID(dst []byte, id uint32, width uint8) []byte {
	switch width {
	case 1:
		return append(dst, byte(id))
	case 2:
		return binary.LittleEndian.AppendUint16(dst, uint16(id))
	default:
		return binary.LittleEndian.AppendUint32(dst, id)
	}
}

func readDictID(raw []byte, idx int, width uint8) (uint32, error) {
	switch width {
	case 1:
		if idx >= len(raw) {
			return 0, errors.New("dict id u8 out of bounds")
		}
		return uint32(raw[idx]), nil
	case 2:
		if idx*2+2 > len(raw) {
			return 0, errors.New("dict id u16 out of bounds")
		}
		return uint32(binary.LittleEndian.Uint16(raw[idx*2 : idx*2+2])), nil
	default:
		if idx*4+4 > len(raw) {
			return 0, errors.New("dict id u32 out of bounds")
		}
		return binary.LittleEndian.Uint32(raw[idx*4 : idx*4+4]), nil
	}
}

func appendStringSlice(dst []byte, ss []string) []byte {
	var tmp [10]byte
	k := binary.PutUvarint(tmp[:], uint64(len(ss)))
	dst = append(dst, tmp[:k]...)
	for _, s := range ss {
		dst = appendUvarintStr(dst, s)
	}
	return dst
}

func readStringSlice(raw []byte, pos int) ([]string, int, error) {
	cnt, n := binary.Uvarint(raw[pos:])
	if n <= 0 {
		return nil, pos, errors.New("corrupt string slice count")
	}
	pos += n
	out := make([]string, int(cnt))
	for i := range out {
		l, ln := binary.Uvarint(raw[pos:])
		if ln <= 0 || pos+ln+int(l) > len(raw) {
			return nil, pos, errors.New("corrupt string slice entry")
		}
		pos += ln
		out[i] = string(raw[pos : pos+int(l)])
		pos += int(l)
	}
	return out, pos, nil
}

// encodeBlobColumn encodes a slice of variable-length byte blobs (either
// hex-packed TraceId/SpanId or key-interned LogAttributes) using a per-block
// dictionary when unique count <= 75% of rows, or direct length-prefixed encoding.
func encodeBlobColumn(dst []byte, blobs [][]byte) []byte {
	cnt := len(blobs)
	dst = dst[:0]
	if cnt == 0 {
		return append(dst, colModeDirect)
	}
	dictMap := make(map[string]uint32, min(cnt, 65536))
	dictVals := make([][]byte, 0, min(cnt, 65536))
	ids := make([]uint32, cnt)
	useDict := true
	maxUniq := (cnt * 3) / 4
	if maxUniq < 16 {
		maxUniq = 16
	}
	for i, b := range blobs {
		key := unsafe.String(unsafe.SliceData(b), len(b))
		id, ok := dictMap[key]
		if !ok {
			if len(dictVals) >= maxUniq {
				useDict = false
				break
			}
			id = uint32(len(dictVals))
			dictMap[key] = id
			dictVals = append(dictVals, b)
		}
		ids[i] = id
	}

	var tmp [10]byte
	if !useDict {
		dst = append(dst, colModeDirect)
		for _, b := range blobs {
			k := binary.PutUvarint(tmp[:], uint64(len(b)))
			dst = append(dst, tmp[:k]...)
			dst = append(dst, b...)
		}
		return dst
	}

	dst = append(dst, colModeDict)
	k := binary.PutUvarint(tmp[:], uint64(len(dictVals)))
	dst = append(dst, tmp[:k]...)
	w := dictWidth(len(dictVals))
	dst = append(dst, w)
	for _, b := range dictVals {
		k = binary.PutUvarint(tmp[:], uint64(len(b)))
		dst = append(dst, tmp[:k]...)
		dst = append(dst, b...)
	}
	for _, id := range ids {
		dst = appendDictID(dst, id, w)
	}
	return dst
}

func decodeBlobColumn(raw []byte, rowCount int) ([][]byte, error) {
	if len(raw) == 0 {
		return nil, errors.New("empty blob column")
	}
	mode := raw[0]
	pos := 1
	if mode == colModeDirect {
		out := make([][]byte, rowCount)
		for i := 0; i < rowCount; i++ {
			l, n := binary.Uvarint(raw[pos:])
			if n <= 0 || pos+n+int(l) > len(raw) {
				return nil, errors.New("corrupt direct blob column")
			}
			pos += n
			out[i] = raw[pos : pos+int(l)]
			pos += int(l)
		}
		return out, nil
	}
	if mode != colModeDict {
		return nil, fmt.Errorf("unknown blob column mode %d", mode)
	}
	dictCount, n := binary.Uvarint(raw[pos:])
	if n <= 0 {
		return nil, errors.New("corrupt dict count")
	}
	pos += n
	if pos >= len(raw) {
		return nil, errors.New("truncated dict width")
	}
	w := raw[pos]
	pos++
	dict := make([][]byte, int(dictCount))
	for i := range dict {
		l, ln := binary.Uvarint(raw[pos:])
		if ln <= 0 || pos+ln+int(l) > len(raw) {
			return nil, errors.New("corrupt dict entry")
		}
		pos += ln
		dict[i] = raw[pos : pos+int(l)]
		pos += int(l)
	}
	idBytes := raw[pos:]
	out := make([][]byte, rowCount)
	for i := 0; i < rowCount; i++ {
		id, err := readDictID(idBytes, i, w)
		if err != nil || int(id) >= len(dict) {
			return nil, errors.New("corrupt dict id in blob column")
		}
		out[i] = dict[id]
	}
	return out, nil
}

func writeExtraAsset(sb *splitBuffer) ([]byte, error) {
	rows := sb.rows
	n := len(rows)
	var ebuf bytes.Buffer
	ebuf.WriteString(extraMagic)

	ef := ExtraFooter{
		RowCount:          uint32(n),
		BlockRows:         extraBlkRows,
		ResSchemaWidth:    dictWidth(len(sb.resSchemas)),
		ResAttrsWidth:     dictWidth(len(sb.resAttrs)),
		ScopeSchemaWidth:  dictWidth(len(sb.scopeSchemas)),
		ScopeVersionWidth: dictWidth(len(sb.scopeVersions)),
		ScopeAttrsWidth:   dictWidth(len(sb.scopeAttrs)),
	}
	if n == 0 {
		return finishAsset(&ebuf, extraMagic, &ef)
	}

	var scratch []byte
	var comp []byte
	writeCompressed := func(data []byte) BlockRef {
		comp = sharedZBetterEnc.EncodeAll(data, comp[:0])
		off := int64(ebuf.Len())
		ebuf.Write(comp)
		return BlockRef{Offset: off, Length: int32(len(comp))}
	}

	// Write split-level dictionaries in one compressed block.
	scratch = scratch[:0]
	scratch = appendStringSlice(scratch, sb.resSchemas)
	scratch = appendStringSlice(scratch, sb.resAttrs)
	scratch = appendStringSlice(scratch, sb.scopeSchemas)
	scratch = appendStringSlice(scratch, sb.scopeVersions)
	scratch = appendStringSlice(scratch, sb.scopeAttrs)
	scratch = appendStringSlice(scratch, sb.logAttrKeys)
	ef.DictBlock = writeCompressed(scratch)

	// Reusable per-block column buffers.
	var (
		tsTimeBuf   []byte
		traceFlags  []byte
		resSchemaB  []byte
		resAttrsB   []byte
		scopeSchB   []byte
		scopeVerB   []byte
		scopeAttrsB []byte
		traceBlobs  = make([][]byte, 0, extraBlkRows)
		spanBlobs   = make([][]byte, 0, extraBlkRows)
		logAttrBlb  = make([][]byte, 0, extraBlkRows)
	)
	var tmp [10]byte

	for start := 0; start < n; start += extraBlkRows {
		end := start + extraBlkRows
		if end > n {
			end = n
		}
		tsTimeBuf = tsTimeBuf[:0]
		traceFlags = traceFlags[:0]
		resSchemaB = resSchemaB[:0]
		resAttrsB = resAttrsB[:0]
		scopeSchB = scopeSchB[:0]
		scopeVerB = scopeVerB[:0]
		scopeAttrsB = scopeAttrsB[:0]
		traceBlobs = traceBlobs[:0]
		spanBlobs = spanBlobs[:0]
		logAttrBlb = logAttrBlb[:0]

		var prevTs int64
		for i := start; i < end; i++ {
			r := &rows[i]
			raw := sb.extraArena[r.ExtraOff : r.ExtraOff+uint64(r.ExtraLen)]
			if len(raw) < 8 {
				return nil, fmt.Errorf("corrupt extraArena row %d", i)
			}
			tsTime := int64(binary.LittleEndian.Uint64(raw[:8]))
			pos := 8
			if i == start {
				tsTimeBuf = binary.LittleEndian.AppendUint64(tsTimeBuf, uint64(tsTime))
			} else {
				k := binary.PutVarint(tmp[:], tsTime-prevTs)
				tsTimeBuf = append(tsTimeBuf, tmp[:k]...)
			}
			prevTs = tsTime

			tBlob, nextPos, err := readHexOrRawSlice(raw, pos)
			if err != nil {
				return nil, fmt.Errorf("row %d traceId: %w", i, err)
			}
			traceBlobs = append(traceBlobs, tBlob)
			pos = nextPos

			sBlob, nextPos, err := readHexOrRawSlice(raw, pos)
			if err != nil {
				return nil, fmt.Errorf("row %d spanId: %w", i, err)
			}
			spanBlobs = append(spanBlobs, sBlob)
			pos = nextPos

			if pos >= len(raw) {
				return nil, fmt.Errorf("row %d truncated traceFlags", i)
			}
			traceFlags = append(traceFlags, raw[pos])
			pos++

			rsID, rn := binary.Uvarint(raw[pos:])
			if rn <= 0 {
				return nil, fmt.Errorf("row %d resSchemaID", i)
			}
			pos += rn
			resSchemaB = appendDictID(resSchemaB, uint32(rsID), ef.ResSchemaWidth)

			raID, rn := binary.Uvarint(raw[pos:])
			if rn <= 0 {
				return nil, fmt.Errorf("row %d resAttrsID", i)
			}
			pos += rn
			resAttrsB = appendDictID(resAttrsB, uint32(raID), ef.ResAttrsWidth)

			ssID, rn := binary.Uvarint(raw[pos:])
			if rn <= 0 {
				return nil, fmt.Errorf("row %d scopeSchemaID", i)
			}
			pos += rn
			scopeSchB = appendDictID(scopeSchB, uint32(ssID), ef.ScopeSchemaWidth)

			svID, rn := binary.Uvarint(raw[pos:])
			if rn <= 0 {
				return nil, fmt.Errorf("row %d scopeVersionID", i)
			}
			pos += rn
			scopeVerB = appendDictID(scopeVerB, uint32(svID), ef.ScopeVersionWidth)

			saID, rn := binary.Uvarint(raw[pos:])
			if rn <= 0 {
				return nil, fmt.Errorf("row %d scopeAttrsID", i)
			}
			pos += rn
			scopeAttrsB = appendDictID(scopeAttrsB, uint32(saID), ef.ScopeAttrsWidth)

			logAttrBlb = append(logAttrBlb, raw[pos:])
		}

		ef.TsTimeBlocks = append(ef.TsTimeBlocks, writeCompressed(tsTimeBuf))
		scratch = encodeBlobColumn(scratch, traceBlobs)
		ef.TraceIDBlocks = append(ef.TraceIDBlocks, writeCompressed(scratch))
		scratch = encodeBlobColumn(scratch, spanBlobs)
		ef.SpanIDBlocks = append(ef.SpanIDBlocks, writeCompressed(scratch))
		ef.TraceFlagsBlocks = append(ef.TraceFlagsBlocks, writeCompressed(traceFlags))
		ef.ResSchemaBlocks = append(ef.ResSchemaBlocks, writeCompressed(resSchemaB))
		ef.ResAttrsBlocks = append(ef.ResAttrsBlocks, writeCompressed(resAttrsB))
		ef.ScopeSchemaBlocks = append(ef.ScopeSchemaBlocks, writeCompressed(scopeSchB))
		ef.ScopeVerBlocks = append(ef.ScopeVerBlocks, writeCompressed(scopeVerB))
		ef.ScopeAttrsBlocks = append(ef.ScopeAttrsBlocks, writeCompressed(scopeAttrsB))
		scratch = encodeBlobColumn(scratch, logAttrBlb)
		ef.LogAttrsBlocks = append(ef.LogAttrsBlocks, writeCompressed(scratch))
	}

	return finishAsset(&ebuf, extraMagic, &ef)
}

type ExtraReader struct {
	ra            io.ReaderAt
	size          int64
	Footer        ExtraFooter
	resSchemas    []string
	resAttrs      []string
	scopeSchemas  []string
	scopeVersions []string
	scopeAttrs    []string
	logAttrKeys   []string
}

func OpenExtraReader(ra io.ReaderAt, size int64) (*ExtraReader, error) {
	if size < 32 {
		return nil, fmt.Errorf("extra.tca too small: %d", size)
	}
	var trailer [24]byte
	if _, err := ra.ReadAt(trailer[:], size-24); err != nil {
		return nil, fmt.Errorf("read extra.tca trailer: %w", err)
	}
	if string(trailer[16:24]) != extraMagic {
		return nil, fmt.Errorf("invalid extra.tca magic %q", string(trailer[16:24]))
	}
	footOff := int64(binary.LittleEndian.Uint64(trailer[0:8]))
	footLen := int64(binary.LittleEndian.Uint32(trailer[8:12]))
	wantCRC := binary.LittleEndian.Uint32(trailer[12:16])
	if footOff < 8 || footLen <= 0 || footOff+footLen != size-24 {
		return nil, fmt.Errorf("invalid extra.tca footer bounds")
	}
	comp := make([]byte, footLen)
	if _, err := ra.ReadAt(comp, footOff); err != nil {
		return nil, err
	}
	if got := crc32.Checksum(comp, crc32cTable); got != wantCRC {
		return nil, fmt.Errorf("extra.tca footer crc mismatch")
	}
	raw, err := sharedZDec.DecodeAll(comp, nil)
	if err != nil {
		return nil, err
	}
	var f ExtraFooter
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, err
	}
	er := &ExtraReader{ra: ra, size: size, Footer: f}
	if f.RowCount == 0 {
		return er, nil
	}
	dictRaw, err := er.readBlock(f.DictBlock)
	if err != nil {
		return nil, fmt.Errorf("read extra dict block: %w", err)
	}
	pos := 0
	if er.resSchemas, pos, err = readStringSlice(dictRaw, pos); err != nil {
		return nil, err
	}
	if er.resAttrs, pos, err = readStringSlice(dictRaw, pos); err != nil {
		return nil, err
	}
	if er.scopeSchemas, pos, err = readStringSlice(dictRaw, pos); err != nil {
		return nil, err
	}
	if er.scopeVersions, pos, err = readStringSlice(dictRaw, pos); err != nil {
		return nil, err
	}
	if er.scopeAttrs, pos, err = readStringSlice(dictRaw, pos); err != nil {
		return nil, err
	}
	if er.logAttrKeys, pos, err = readStringSlice(dictRaw, pos); err != nil {
		return nil, err
	}
	return er, nil
}

func (r *ExtraReader) readBlock(ref BlockRef) ([]byte, error) {
	comp := make([]byte, ref.Length)
	if _, err := r.ra.ReadAt(comp, ref.Offset); err != nil {
		return nil, err
	}
	return sharedZDec.DecodeAll(comp, nil)
}

func (r *ExtraReader) blockRowCount(blkIdx int) int {
	start := uint32(blkIdx) * r.Footer.BlockRows
	if start >= r.Footer.RowCount {
		return 0
	}
	rem := r.Footer.RowCount - start
	if rem > r.Footer.BlockRows {
		return int(r.Footer.BlockRows)
	}
	return int(rem)
}

// ReadRow decodes all 10 extra OTel columns for docID (verifying 100% lossless storage).
func (r *ExtraReader) ReadRow(docID uint32) (ExtraRow, error) {
	if docID >= r.Footer.RowCount {
		return ExtraRow{}, fmt.Errorf("docID %d out of range [0,%d)", docID, r.Footer.RowCount)
	}
	blkIdx := int(docID / r.Footer.BlockRows)
	off := int(docID % r.Footer.BlockRows)
	cnt := r.blockRowCount(blkIdx)

	var out ExtraRow

	// 1. TimestampTime
	tsRaw, err := r.readBlock(r.Footer.TsTimeBlocks[blkIdx])
	if err != nil {
		return out, err
	}
	prev := int64(binary.LittleEndian.Uint64(tsRaw[:8]))
	if off == 0 {
		out.TimestampTime = prev
	} else {
		pos := 8
		for i := 1; i <= off; i++ {
			d, n := binary.Varint(tsRaw[pos:])
			if n <= 0 {
				return out, errors.New("corrupt tsTime varint")
			}
			pos += n
			prev += d
		}
		out.TimestampTime = prev
	}

	// 2. TraceId
	trRaw, err := r.readBlock(r.Footer.TraceIDBlocks[blkIdx])
	if err != nil {
		return out, err
	}
	trBlobs, err := decodeBlobColumn(trRaw, cnt)
	if err != nil {
		return out, err
	}
	if out.TraceId, err = decodeHexOrRaw(trBlobs[off]); err != nil {
		return out, err
	}

	// 3. SpanId
	spRaw, err := r.readBlock(r.Footer.SpanIDBlocks[blkIdx])
	if err != nil {
		return out, err
	}
	spBlobs, err := decodeBlobColumn(spRaw, cnt)
	if err != nil {
		return out, err
	}
	if out.SpanId, err = decodeHexOrRaw(spBlobs[off]); err != nil {
		return out, err
	}

	// 4. TraceFlags
	tfRaw, err := r.readBlock(r.Footer.TraceFlagsBlocks[blkIdx])
	if err != nil {
		return out, err
	}
	out.TraceFlags = tfRaw[off]

	// 5. ResourceSchemaUrl
	rsRaw, err := r.readBlock(r.Footer.ResSchemaBlocks[blkIdx])
	if err != nil {
		return out, err
	}
	rsID, err := readDictID(rsRaw, off, r.Footer.ResSchemaWidth)
	if err != nil {
		return out, err
	}
	out.ResourceSchemaUrl = r.resSchemas[rsID]

	// 6. ResourceAttributes
	raRaw, err := r.readBlock(r.Footer.ResAttrsBlocks[blkIdx])
	if err != nil {
		return out, err
	}
	raID, err := readDictID(raRaw, off, r.Footer.ResAttrsWidth)
	if err != nil {
		return out, err
	}
	if out.ResourceAttributes, err = decodeSortedMap([]byte(r.resAttrs[raID])); err != nil {
		return out, err
	}

	// 7. ScopeSchemaUrl
	ssRaw, err := r.readBlock(r.Footer.ScopeSchemaBlocks[blkIdx])
	if err != nil {
		return out, err
	}
	ssID, err := readDictID(ssRaw, off, r.Footer.ScopeSchemaWidth)
	if err != nil {
		return out, err
	}
	out.ScopeSchemaUrl = r.scopeSchemas[ssID]

	// 8. ScopeVersion
	svRaw, err := r.readBlock(r.Footer.ScopeVerBlocks[blkIdx])
	if err != nil {
		return out, err
	}
	svID, err := readDictID(svRaw, off, r.Footer.ScopeVersionWidth)
	if err != nil {
		return out, err
	}
	out.ScopeVersion = r.scopeVersions[svID]

	// 9. ScopeAttributes
	saRaw, err := r.readBlock(r.Footer.ScopeAttrsBlocks[blkIdx])
	if err != nil {
		return out, err
	}
	saID, err := readDictID(saRaw, off, r.Footer.ScopeAttrsWidth)
	if err != nil {
		return out, err
	}
	if out.ScopeAttributes, err = decodeSortedMap([]byte(r.scopeAttrs[saID])); err != nil {
		return out, err
	}

	// 10. LogAttributes
	laRaw, err := r.readBlock(r.Footer.LogAttrsBlocks[blkIdx])
	if err != nil {
		return out, err
	}
	laBlobs, err := decodeBlobColumn(laRaw, cnt)
	if err != nil {
		return out, err
	}
	if out.LogAttributes, err = decodeKeyInternedMap(laBlobs[off], r.logAttrKeys); err != nil {
		return out, err
	}

	return out, nil
}
