package main

import (
	"fmt"
	"io"

	"github.com/snissn/gomap/TreeDB/collections"
)

// ExtraRow holds the 10 cold OTel columns stored in extra.tcs.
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

// ExtraReader is a thin adapter over TreeDB's native collections.ColumnSplitReader
// for the 10 cold OTel columns in extra.tcs.
type ExtraReader struct {
	cs              *collections.ColumnSplitReader
	tsTimeColIdx    int
	traceIDColIdx   int
	spanIDColIdx    int
	traceFlagsIdx   int
	resSchemaIdx    int
	resAttrsIdx     int
	scopeSchemaIdx  int
	scopeVersionIdx int
	scopeAttrsIdx   int
	logAttrsIdx     int
}

func OpenExtraReader(ra io.ReaderAt, size int64) (*ExtraReader, error) {
	cs, err := collections.OpenColumnSplitReader(ra, size)
	if err != nil {
		return nil, fmt.Errorf("open extra.tcs: %w", err)
	}
	require := func(name string) (int, error) {
		idx, ok := cs.ColumnIndex(name)
		if !ok {
			return -1, fmt.Errorf("extra.tcs missing column %q", name)
		}
		return idx, nil
	}
	er := &ExtraReader{cs: cs}
	if er.tsTimeColIdx, err = require(colNameTimestampTime); err != nil {
		return nil, err
	}
	if er.traceIDColIdx, err = require(colNameTraceId); err != nil {
		return nil, err
	}
	if er.spanIDColIdx, err = require(colNameSpanId); err != nil {
		return nil, err
	}
	if er.traceFlagsIdx, err = require(colNameTraceFlags); err != nil {
		return nil, err
	}
	if er.resSchemaIdx, err = require(colNameResourceSchemaUrl); err != nil {
		return nil, err
	}
	if er.resAttrsIdx, err = require(colNameResourceAttributes); err != nil {
		return nil, err
	}
	if er.scopeSchemaIdx, err = require(colNameScopeSchemaUrl); err != nil {
		return nil, err
	}
	if er.scopeVersionIdx, err = require(colNameScopeVersion); err != nil {
		return nil, err
	}
	if er.scopeAttrsIdx, err = require(colNameScopeAttributes); err != nil {
		return nil, err
	}
	if er.logAttrsIdx, err = require(colNameLogAttributes); err != nil {
		return nil, err
	}
	return er, nil
}

func nonNilMap(m map[string]string) map[string]string {
	if m == nil {
		return map[string]string{}
	}
	return m
}

// ReadRow decodes all 10 cold OTel columns for docID (verifying 100% lossless storage).
func (r *ExtraReader) ReadRow(docID uint32) (ExtraRow, error) {
	sess := r.cs.NewSession()
	return r.ReadRowWithSession(sess, docID)
}

// ReadRowWithSession decodes all 10 cold OTel columns for docID reusing an
// existing ColumnSplitSession's decoded block cache.
func (r *ExtraReader) ReadRowWithSession(sess *collections.ColumnSplitSession, docID uint32) (ExtraRow, error) {
	var out ExtraRow
	var err error
	if out.TimestampTime, err = sess.Int64At(r.tsTimeColIdx, docID); err != nil {
		return out, err
	}
	if out.TraceId, err = sess.StringAt(r.traceIDColIdx, docID); err != nil {
		return out, err
	}
	if out.SpanId, err = sess.StringAt(r.spanIDColIdx, docID); err != nil {
		return out, err
	}
	if out.TraceFlags, err = sess.Uint8At(r.traceFlagsIdx, docID); err != nil {
		return out, err
	}
	if out.ResourceSchemaUrl, err = sess.StringAt(r.resSchemaIdx, docID); err != nil {
		return out, err
	}
	if out.ResourceAttributes, err = sess.StringMapAt(r.resAttrsIdx, docID); err != nil {
		return out, err
	}
	out.ResourceAttributes = nonNilMap(out.ResourceAttributes)
	if out.ScopeSchemaUrl, err = sess.StringAt(r.scopeSchemaIdx, docID); err != nil {
		return out, err
	}
	if out.ScopeVersion, err = sess.StringAt(r.scopeVersionIdx, docID); err != nil {
		return out, err
	}
	if out.ScopeAttributes, err = sess.StringMapAt(r.scopeAttrsIdx, docID); err != nil {
		return out, err
	}
	out.ScopeAttributes = nonNilMap(out.ScopeAttributes)
	if out.LogAttributes, err = sess.StringMapAt(r.logAttrsIdx, docID); err != nil {
		return out, err
	}
	out.LogAttributes = nonNilMap(out.LogAttributes)
	return out, nil
}
