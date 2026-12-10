package main

import (
	"bytes"
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math/bits"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/objstore"
)

// asciiLowerAlnum maps ASCII alphanumeric bytes to their lowercase byte and
// all other bytes (including '_') to 0, matching TextAnalyzerSplitByNonAlpha.
var asciiLowerAlnum [256]byte

func init() {
	for b := byte('0'); b <= '9'; b++ {
		asciiLowerAlnum[b] = b
	}
	for b := byte('a'); b <= 'z'; b++ {
		asciiLowerAlnum[b] = b
	}
	for b := byte('A'); b <= 'Z'; b++ {
		asciiLowerAlnum[b] = b + ('a' - 'A')
	}
}

// Pooled buffers for zero-allocation streaming BodyBlock scans.
var (
	noIdxRawPool   sync.Pool
	noIdxLowerPool sync.Pool
	noIdxChunkPool sync.Pool
)

func getPooledBytes(pool *sync.Pool, minCap int) []byte {
	if v := pool.Get(); v != nil {
		p := v.(*[]byte)
		if cap(*p) >= minCap {
			return (*p)[:0]
		}
	}
	return make([]byte, 0, minCap)
}

func putPooledBytes(pool *sync.Pool, b []byte, maxCap int) {
	if cap(b) == 0 || cap(b) > maxCap {
		return
	}
	b = b[:0]
	pool.Put(&b)
}

// toLowerASCIIBlock copies src into dst[:len(src)] converting ASCII 'A'..'Z'
// to 'a'..'z' using 8-byte SWAR (64-bit) operations. Bytes >= 0x80 are copied
// verbatim and cause hasHighByte=true.
func toLowerASCIIBlock(dst, src []byte) ([]byte, bool) {
	n := len(src)
	if cap(dst) < n {
		dst = make([]byte, n)
	} else {
		dst = dst[:n]
	}
	hasHigh := false
	i := 0
	for ; i+8 <= n; i += 8 {
		w := binary.LittleEndian.Uint64(src[i : i+8])
		if (w & 0x8080808080808080) == 0 {
			// Pure ASCII word: set bit 5 (0x20) on bytes in ['A'..'Z'].
			upper := ((w + 0x3f3f3f3f3f3f3f3f) &^ (w + 0x2525252525252525)) & 0x8080808080808080
			binary.LittleEndian.PutUint64(dst[i:i+8], w|(upper>>2))
		} else {
			hasHigh = true
			for j := i; j < i+8; j++ {
				b := src[j]
				if b >= 'A' && b <= 'Z' {
					b += 'a' - 'A'
				}
				dst[j] = b
			}
		}
	}
	for ; i < n; i++ {
		b := src[i]
		if b >= 0x80 {
			hasHigh = true
		} else if b >= 'A' && b <= 'Z' {
			b += 'a' - 'A'
		}
		dst[i] = b
	}
	return dst, hasHigh
}

func sliceHasHighByte(b []byte) bool {
	i := 0
	for ; i+8 <= len(b); i += 8 {
		if (binary.LittleEndian.Uint64(b[i:i+8]) & 0x8080808080808080) != 0 {
			return true
		}
	}
	for ; i < len(b); i++ {
		if b[i] >= 0x80 {
			return true
		}
	}
	return false
}

func isAllASCIIAlnum(b []byte) bool {
	if len(b) == 0 {
		return false
	}
	for _, c := range b {
		if asciiLowerAlnum[c] == 0 {
			return false
		}
	}
	return true
}

type noIndexLeafKind uint8

const (
	leafTerm noIndexLeafKind = iota
	leafPrefix
	leafSuffix
	leafInfix
	leafDotPattern // fixed-length ASCII pattern with '.' single-char wildcards (e.g. "c.che")
	leafRegexp
	leafPhrase
)

type noIndexLeaf struct {
	kind      noIndexLeafKind
	lit       []byte
	re        *regexp.Regexp
	terms     [][]byte
	slop      int
	bitIdx    uint8
	anchor    []byte // longest literal substring for SIMD prefiltering
	anchorOff int    // byte offset of anchor inside lit (for leafDotPattern)
	asciiFast bool   // true if leaf can be evaluated directly via bytes.Index on lowercased ASCII row
}

type noIndexNodeKind uint8

const (
	nodeMatchAll noIndexNodeKind = iota
	nodeLeaf
	nodeAnd
	nodeOr
	nodeNot
	nodeMinMatch
)

type noIndexNode struct {
	kind      noIndexNodeKind
	leafIdx   int
	leafBit   uint64
	children  []*noIndexNode
	include   *noIndexNode
	exclude   *noIndexNode
	minMatch  int
	asciiFast bool
	prefLen   int // heuristic selectivity score (higher = check first in AND)
}

type noIndexMatcher struct {
	matchAll      bool
	hasNot        bool
	asciiFast     bool
	root          *noIndexNode
	leaves        []noIndexLeaf
	hasPhrases    bool
	earlyOr       bool
	earlyAndMask  uint64
	earlyMinMatch int
	earlyMinMask  uint64
	prefilterReq  [][]byte // ALL must appear in lowerBlock (sorted longest-first)
	prefilterAny  [][]byte // if non-empty, AT LEAST ONE must appear in lowerBlock
}

type noIndexScanState struct {
	tokBuf        [collections.DefaultSimpleTextMaxTokenBytes]byte
	phraseActive  []uint64
	phraseLastPos [][]int
	rawBuf        []byte
	lowerBuf      []byte
}

func (m *noIndexMatcher) initState(st *noIndexScanState) {
	if !m.hasPhrases {
		return
	}
	if cap(st.phraseActive) < len(m.leaves) {
		st.phraseActive = make([]uint64, len(m.leaves))
	} else {
		st.phraseActive = st.phraseActive[:len(m.leaves)]
	}
	for i := range m.leaves {
		if m.leaves[i].kind == leafPhrase && m.leaves[i].slop > 0 {
			if st.phraseLastPos == nil {
				st.phraseLastPos = make([][]int, len(m.leaves))
			}
			if cap(st.phraseLastPos[i]) < len(m.leaves[i].terms) {
				st.phraseLastPos[i] = make([]int, len(m.leaves[i].terms))
			} else {
				st.phraseLastPos[i] = st.phraseLastPos[i][:len(m.leaves[i].terms)]
			}
		}
	}
}

func longestDotAnchor(pat []byte) ([]byte, int) {
	bestStart, bestLen := 0, 0
	curStart := 0
	for i := 0; i <= len(pat); i++ {
		if i == len(pat) || pat[i] == '.' {
			if i-curStart > bestLen {
				bestStart = curStart
				bestLen = i - curStart
			}
			curStart = i + 1
		}
	}
	if bestLen == 0 {
		return nil, 0
	}
	return pat[bestStart : bestStart+bestLen], bestStart
}

func compileNoIndexMatcher(spec *ExprSpec) (*noIndexMatcher, error) {
	m := &noIndexMatcher{}
	if spec == nil || spec.Op == "" || strings.EqualFold(spec.Op, "match_all") {
		m.matchAll = true
		m.asciiFast = true
		m.root = &noIndexNode{kind: nodeMatchAll, asciiFast: true}
		return m, nil
	}
	node, err := m.compileNode(spec)
	if err != nil {
		return nil, err
	}
	m.root = node
	m.asciiFast = node.asciiFast
	if node.kind == nodeMatchAll {
		m.matchAll = true
		return m, nil
	}

	// Build block-level SIMD prefilters.
	m.extractBlockPrefilters(node)

	if !m.hasNot {
		switch node.kind {
		case nodeLeaf:
			m.earlyOr = true
		case nodeOr:
			allLeaves := true
			for _, c := range node.children {
				if c.kind != nodeLeaf {
					allLeaves = false
					break
				}
			}
			if allLeaves {
				m.earlyOr = true
			}
		case nodeAnd:
			var mask uint64
			allLeaves := true
			for _, c := range node.children {
				if c.kind != nodeLeaf {
					allLeaves = false
					break
				}
				mask |= c.leafBit
			}
			if allLeaves && mask != 0 {
				m.earlyAndMask = mask
			}
		case nodeMinMatch:
			var mask uint64
			allLeaves := true
			for _, c := range node.children {
				if c.kind != nodeLeaf {
					allLeaves = false
					break
				}
				mask |= c.leafBit
			}
			if allLeaves && node.minMatch > 0 {
				m.earlyMinMatch = node.minMatch
				m.earlyMinMask = mask
			}
		}
	}
	return m, nil
}

func (m *noIndexMatcher) nodeAnchor(n *noIndexNode) ([]byte, bool) {
	switch n.kind {
	case nodeLeaf:
		lf := &m.leaves[n.leafIdx]
		if lf.asciiFast && len(lf.anchor) > 0 {
			return lf.anchor, true
		}
		return nil, false
	case nodeAnd:
		var best []byte
		for _, c := range n.children {
			if a, ok := m.nodeAnchor(c); ok && len(a) > len(best) {
				best = a
			}
		}
		return best, len(best) > 0
	case nodeNot:
		return m.nodeAnchor(n.include)
	default:
		return nil, false
	}
}

func (m *noIndexMatcher) extractBlockPrefilters(root *noIndexNode) {
	var req [][]byte
	var collectReq func(n *noIndexNode)
	collectReq = func(n *noIndexNode) {
		switch n.kind {
		case nodeLeaf:
			lf := &m.leaves[n.leafIdx]
			if lf.asciiFast && len(lf.anchor) > 0 {
				req = append(req, lf.anchor)
			}
		case nodeAnd:
			for _, c := range n.children {
				collectReq(c)
			}
		case nodeNot:
			collectReq(n.include)
		}
	}
	collectReq(root)
	if len(req) > 0 {
		sort.Slice(req, func(i, j int) bool {
			return len(req[i]) > len(req[j])
		})
		// Deduplicate.
		uniq := req[:0]
		for _, r := range req {
			dup := false
			for _, u := range uniq {
				if bytes.Equal(u, r) {
					dup = true
					break
				}
			}
			if !dup {
				uniq = append(uniq, r)
			}
		}
		m.prefilterReq = uniq
		return
	}

	// For OR or MIN_MATCH where every child has an ASCII anchor, require at least one anchor in the block.
	if root.kind == nodeOr || root.kind == nodeMinMatch {
		any := make([][]byte, 0, len(root.children))
		for _, c := range root.children {
			a, ok := m.nodeAnchor(c)
			if !ok {
				return
			}
			any = append(any, a)
		}
		if len(any) > 0 {
			m.prefilterAny = any
		}
	}
}

// blockPrefilter runs AVX2/NEON bytes.Index prefilters across the entire
// lowercased BodyBlock (~400 KB) to reject non-matching blocks in ~10 µs.
// For root OR / MIN_MATCH queries with ASCII anchors, it also returns the
// bitmask of children present in this block so dead children are skipped per row.
func (m *noIndexMatcher) blockPrefilter(lowerBlock []byte) (mayMatch bool, activeChildMask uint64) {
	for _, lit := range m.prefilterReq {
		if bytes.Index(lowerBlock, lit) < 0 {
			return false, 0
		}
	}
	if len(m.prefilterAny) > 0 {
		var mask uint64
		cnt := 0
		for i, lit := range m.prefilterAny {
			if bytes.Index(lowerBlock, lit) >= 0 {
				mask |= uint64(1) << uint(i)
				cnt++
			}
		}
		if m.root.kind == nodeMinMatch {
			if cnt < m.root.minMatch {
				return false, 0
			}
		} else if cnt == 0 {
			return false, 0
		}
		return true, mask
	}
	return true, ^uint64(0)
}

func isSimplePrefixRegexp(pat string) (string, bool) {
	if !strings.HasSuffix(pat, ".*") || len(pat) <= 2 {
		return "", false
	}
	prefix := pat[:len(pat)-2]
	for i := 0; i < len(prefix); i++ {
		if asciiLowerAlnum[prefix[i]] == 0 {
			return "", false
		}
	}
	return strings.ToLower(prefix), true
}

func isASCIIFixedDotPattern(pat string) (string, bool) {
	if len(pat) == 0 {
		return "", false
	}
	hasDot := false
	for i := 0; i < len(pat); i++ {
		c := pat[i]
		if c == '.' {
			hasDot = true
			continue
		}
		if asciiLowerAlnum[c] == 0 {
			return "", false
		}
	}
	if !hasDot {
		return "", false
	}
	return strings.ToLower(pat), true
}

func (m *noIndexMatcher) addLeaf(leaf noIndexLeaf) (*noIndexNode, error) {
	if len(m.leaves) >= 64 {
		return nil, fmt.Errorf("no-index matcher supports at most 64 leaf predicates")
	}
	idx := len(m.leaves)
	leaf.bitIdx = uint8(idx)
	if leaf.kind == leafPhrase {
		m.hasPhrases = true
	}

	switch leaf.kind {
	case leafTerm, leafPrefix, leafSuffix, leafInfix:
		if isAllASCIIAlnum(leaf.lit) {
			leaf.asciiFast = true
			leaf.anchor = leaf.lit
		}
	case leafDotPattern:
		anc, off := longestDotAnchor(leaf.lit)
		if len(anc) > 0 {
			leaf.asciiFast = true
			leaf.anchor = anc
			leaf.anchorOff = off
		}
	case leafPhrase:
		if leaf.slop == 0 && len(leaf.terms) > 0 {
			allASCII := true
			var best []byte
			for _, t := range leaf.terms {
				if !isAllASCIIAlnum(t) {
					allASCII = false
					break
				}
				if len(t) > len(best) {
					best = t
				}
			}
			if allASCII && len(best) > 0 {
				leaf.asciiFast = true
				leaf.anchor = best
			}
		}
	}

	m.leaves = append(m.leaves, leaf)
	return &noIndexNode{
		kind:      nodeLeaf,
		leafIdx:   idx,
		leafBit:   uint64(1) << uint(idx),
		asciiFast: leaf.asciiFast,
		prefLen:   len(leaf.anchor),
	}, nil
}

func (m *noIndexMatcher) compileNode(spec *ExprSpec) (*noIndexNode, error) {
	if spec == nil {
		return &noIndexNode{kind: nodeMatchAll, asciiFast: true}, nil
	}
	switch strings.ToLower(spec.Op) {
	case "", "match_all":
		return &noIndexNode{kind: nodeMatchAll, asciiFast: true}, nil
	case "term":
		return m.addLeaf(noIndexLeaf{
			kind: leafTerm,
			lit:  []byte(strings.ToLower(spec.Term)),
		})
	case "prefix":
		p := spec.Pattern
		if p == "" {
			p = spec.Term
		}
		return m.addLeaf(noIndexLeaf{
			kind: leafPrefix,
			lit:  []byte(strings.ToLower(p)),
		})
	case "suffix":
		p := spec.Pattern
		if p == "" {
			p = spec.Term
		}
		return m.addLeaf(noIndexLeaf{
			kind: leafSuffix,
			lit:  []byte(strings.ToLower(p)),
		})
	case "infix":
		p := spec.Pattern
		if p == "" {
			p = spec.Term
		}
		return m.addLeaf(noIndexLeaf{
			kind: leafInfix,
			lit:  []byte(strings.ToLower(p)),
		})
	case "regexp":
		p := spec.Pattern
		if p == "" {
			p = spec.Term
		}
		if pfx, ok := isSimplePrefixRegexp(p); ok {
			return m.addLeaf(noIndexLeaf{
				kind: leafPrefix,
				lit:  []byte(pfx),
			})
		}
		if dotPat, ok := isASCIIFixedDotPattern(p); ok {
			return m.addLeaf(noIndexLeaf{
				kind: leafDotPattern,
				lit:  []byte(dotPat),
			})
		}
		re, err := regexp.Compile("^(?:" + strings.ToLower(p) + ")$")
		if err != nil {
			return nil, fmt.Errorf("invalid regexp %q: %w", p, err)
		}
		return m.addLeaf(noIndexLeaf{
			kind: leafRegexp,
			re:   re,
		})
	case "phrase":
		terms := make([][]byte, len(spec.Terms))
		for i, t := range spec.Terms {
			terms[i] = []byte(strings.ToLower(t))
		}
		if len(terms) == 1 {
			return m.addLeaf(noIndexLeaf{
				kind: leafTerm,
				lit:  terms[0],
			})
		}
		return m.addLeaf(noIndexLeaf{
			kind:  leafPhrase,
			terms: terms,
			slop:  spec.Slop,
		})
	case "and":
		ch, err := m.compileChildren(spec)
		if err != nil {
			return nil, err
		}
		// Sort AND children so longest/most selective literals are evaluated first!
		sort.SliceStable(ch, func(i, j int) bool {
			return ch[i].prefLen > ch[j].prefLen
		})
		fast := true
		bestLen := 0
		for _, c := range ch {
			if !c.asciiFast {
				fast = false
			}
			if c.prefLen > bestLen {
				bestLen = c.prefLen
			}
		}
		return &noIndexNode{kind: nodeAnd, children: ch, asciiFast: fast, prefLen: bestLen}, nil
	case "or":
		ch, err := m.compileChildren(spec)
		if err != nil {
			return nil, err
		}
		fast := true
		for _, c := range ch {
			if !c.asciiFast {
				fast = false
			}
		}
		return &noIndexNode{kind: nodeOr, children: ch, asciiFast: fast}, nil
	case "min_match":
		ch, err := m.compileChildren(spec)
		if err != nil {
			return nil, err
		}
		fast := true
		for _, c := range ch {
			if !c.asciiFast {
				fast = false
			}
		}
		return &noIndexNode{kind: nodeMinMatch, children: ch, minMatch: spec.MinMatch, asciiFast: fast}, nil
	case "not":
		m.hasNot = true
		inc, err := m.compileNode(spec.Include)
		if err != nil {
			return nil, err
		}
		exc, err := m.compileNode(spec.Exclude)
		if err != nil {
			return nil, err
		}
		return &noIndexNode{
			kind:      nodeNot,
			include:   inc,
			exclude:   exc,
			asciiFast: inc.asciiFast && exc.asciiFast,
			prefLen:   inc.prefLen,
		}, nil
	default:
		return nil, fmt.Errorf("unsupported expr op %q", spec.Op)
	}
}

func (m *noIndexMatcher) compileChildren(spec *ExprSpec) ([]*noIndexNode, error) {
	if len(spec.Children) > 0 {
		out := make([]*noIndexNode, len(spec.Children))
		for i, c := range spec.Children {
			n, err := m.compileNode(c)
			if err != nil {
				return nil, err
			}
			out[i] = n
		}
		return out, nil
	}
	out := make([]*noIndexNode, len(spec.Terms))
	for i, t := range spec.Terms {
		n, err := m.addLeaf(noIndexLeaf{
			kind: leafTerm,
			lit:  []byte(strings.ToLower(t)),
		})
		if err != nil {
			return nil, err
		}
		out[i] = n
	}
	return out, nil
}

// --- Zero-tokenization direct bytes.Index ASCII row matchers ---

func matchTermASCII(row, lit []byte) bool {
	n := len(lit)
	if n == 0 || len(row) < n {
		return false
	}
	off := 0
	for {
		idx := bytes.Index(row[off:], lit)
		if idx < 0 {
			return false
		}
		pos := off + idx
		if (pos == 0 || asciiLowerAlnum[row[pos-1]] == 0) &&
			(pos+n == len(row) || asciiLowerAlnum[row[pos+n]] == 0) {
			return true
		}
		off = pos + 1
		if off+n > len(row) {
			return false
		}
	}
}

func matchPrefixASCII(row, lit []byte) bool {
	n := len(lit)
	if n == 0 || len(row) < n {
		return false
	}
	off := 0
	for {
		idx := bytes.Index(row[off:], lit)
		if idx < 0 {
			return false
		}
		pos := off + idx
		if pos == 0 || asciiLowerAlnum[row[pos-1]] == 0 {
			return true
		}
		off = pos + 1
		if off+n > len(row) {
			return false
		}
	}
}

func matchSuffixASCII(row, lit []byte) bool {
	n := len(lit)
	if n == 0 || len(row) < n {
		return false
	}
	off := 0
	for {
		idx := bytes.Index(row[off:], lit)
		if idx < 0 {
			return false
		}
		pos := off + idx
		if pos+n == len(row) || asciiLowerAlnum[row[pos+n]] == 0 {
			return true
		}
		off = pos + 1
		if off+n > len(row) {
			return false
		}
	}
}

func matchDotPatternASCII(row, pat, anchor []byte, anchorOff int) bool {
	plen := len(pat)
	if plen == 0 || len(row) < plen {
		return false
	}
	off := anchorOff
	for off+len(anchor) <= len(row) {
		idx := bytes.Index(row[off:], anchor)
		if idx < 0 {
			return false
		}
		start := off + idx - anchorOff
		if start >= 0 && start+plen <= len(row) {
			if (start == 0 || asciiLowerAlnum[row[start-1]] == 0) &&
				(start+plen == len(row) || asciiLowerAlnum[row[start+plen]] == 0) {
				ok := true
				for i := 0; i < plen; i++ {
					if pat[i] == '.' {
						if asciiLowerAlnum[row[start+i]] == 0 {
							ok = false
							break
						}
					} else if row[start+i] != pat[i] {
						ok = false
						break
					}
				}
				if ok {
					return true
				}
			}
		}
		off = off + idx + 1
	}
	return false
}

func matchPhraseSlop0ASCII(row []byte, terms [][]byte, anchor []byte) bool {
	// Fast AVX2 reject on longest term in phrase.
	if len(anchor) > 0 && bytes.Index(row, anchor) < 0 {
		return false
	}
	t0 := terms[0]
	n0 := len(t0)
	if n0 == 0 || len(row) < n0 {
		return false
	}
	off := 0
	for {
		idx := bytes.Index(row[off:], t0)
		if idx < 0 {
			return false
		}
		pos := off + idx
		if (pos == 0 || asciiLowerAlnum[row[pos-1]] == 0) &&
			(pos+n0 == len(row) || asciiLowerAlnum[row[pos+n0]] == 0) {
			cur := pos + n0
			matchedAll := true
			for k := 1; k < len(terms); k++ {
				// Skip non-alnum separators between tokens.
				for cur < len(row) && asciiLowerAlnum[row[cur]] == 0 {
					cur++
				}
				tk := terms[k]
				nk := len(tk)
				if cur+nk > len(row) || !bytes.Equal(row[cur:cur+nk], tk) ||
					(cur+nk < len(row) && asciiLowerAlnum[row[cur+nk]] != 0) {
					matchedAll = false
					break
				}
				cur += nk
			}
			if matchedAll {
				return true
			}
		}
		off = pos + 1
		if off+n0 > len(row) {
			return false
		}
	}
}

func (m *noIndexMatcher) evalLeafASCII(lf *noIndexLeaf, lowerRow []byte) bool {
	switch lf.kind {
	case leafTerm:
		return matchTermASCII(lowerRow, lf.lit)
	case leafPrefix:
		return matchPrefixASCII(lowerRow, lf.lit)
	case leafSuffix:
		return matchSuffixASCII(lowerRow, lf.lit)
	case leafInfix:
		return bytes.Index(lowerRow, lf.lit) >= 0
	case leafDotPattern:
		return matchDotPatternASCII(lowerRow, lf.lit, lf.anchor, lf.anchorOff)
	case leafPhrase:
		return matchPhraseSlop0ASCII(lowerRow, lf.terms, lf.anchor)
	default:
		return false
	}
}

func (m *noIndexMatcher) evalNodeASCII(n *noIndexNode, lowerRow []byte) bool {
	switch n.kind {
	case nodeMatchAll:
		return true
	case nodeLeaf:
		return m.evalLeafASCII(&m.leaves[n.leafIdx], lowerRow)
	case nodeAnd:
		for _, c := range n.children {
			if !m.evalNodeASCII(c, lowerRow) {
				return false
			}
		}
		return true
	case nodeOr:
		for _, c := range n.children {
			if m.evalNodeASCII(c, lowerRow) {
				return true
			}
		}
		return false
	case nodeMinMatch:
		cnt := 0
		rem := len(n.children)
		for _, c := range n.children {
			if m.evalNodeASCII(c, lowerRow) {
				cnt++
				if cnt >= n.minMatch {
					return true
				}
			}
			rem--
			if cnt+rem < n.minMatch {
				return false
			}
		}
		return cnt >= n.minMatch
	case nodeNot:
		if !m.evalNodeASCII(n.include, lowerRow) {
			return false
		}
		return !m.evalNodeASCII(n.exclude, lowerRow)
	default:
		return false
	}
}

// MatchPrelowered evaluates a row using the zero-tokenization bytes.Index fast
// path when possible, falling back to exact Unicode/general tokenization only
// when the row contains bytes >= 0x80 or the query uses general regexp / slop>0.
func (m *noIndexMatcher) evalRootASCIIMasked(lowerRow []byte, activeChildMask uint64) bool {
	if activeChildMask == ^uint64(0) {
		return m.evalNodeASCII(m.root, lowerRow)
	}
	switch m.root.kind {
	case nodeOr:
		for mask := activeChildMask; mask != 0; mask &= mask - 1 {
			idx := bits.TrailingZeros64(mask)
			if m.evalNodeASCII(m.root.children[idx], lowerRow) {
				return true
			}
		}
		return false
	case nodeMinMatch:
		cnt := 0
		rem := bits.OnesCount64(activeChildMask)
		for mask := activeChildMask; mask != 0; mask &= mask - 1 {
			idx := bits.TrailingZeros64(mask)
			if m.evalNodeASCII(m.root.children[idx], lowerRow) {
				cnt++
				if cnt >= m.root.minMatch {
					return true
				}
			}
			rem--
			if cnt+rem < m.root.minMatch {
				return false
			}
		}
		return cnt >= m.root.minMatch
	default:
		return m.evalNodeASCII(m.root, lowerRow)
	}
}

func (m *noIndexMatcher) MatchPrelowered(rawRow, lowerRow []byte, blockHasHighByte bool, st *noIndexScanState) bool {
	return m.MatchPreloweredMasked(rawRow, lowerRow, blockHasHighByte, ^uint64(0), st)
}

func (m *noIndexMatcher) MatchPreloweredMasked(rawRow, lowerRow []byte, blockHasHighByte bool, activeChildMask uint64, st *noIndexScanState) bool {
	if m.matchAll {
		return true
	}
	if m.asciiFast && (!blockHasHighByte || !sliceHasHighByte(rawRow)) {
		if len(lowerRow) == 0 {
			return evalNode(m.root, 0)
		}
		return m.evalRootASCIIMasked(lowerRow, activeChildMask)
	}
	return m.Match(rawRow, st)
}

// --- General / Unicode token-scanning fallback ---

func evalNode(n *noIndexNode, mask uint64) bool {
	switch n.kind {
	case nodeMatchAll:
		return true
	case nodeLeaf:
		return (mask & n.leafBit) != 0
	case nodeAnd:
		for _, c := range n.children {
			if !evalNode(c, mask) {
				return false
			}
		}
		return true
	case nodeOr:
		for _, c := range n.children {
			if evalNode(c, mask) {
				return true
			}
		}
		return false
	case nodeMinMatch:
		cnt := 0
		for _, c := range n.children {
			if evalNode(c, mask) {
				cnt++
				if cnt >= n.minMatch {
					return true
				}
			}
		}
		return cnt >= n.minMatch
	case nodeNot:
		return evalNode(n.include, mask) && !evalNode(n.exclude, mask)
	default:
		return false
	}
}

func matchDotPattern(tok, pat []byte) bool {
	if len(tok) != len(pat) {
		return false
	}
	for i := 0; i < len(pat); i++ {
		if pat[i] != '.' && tok[i] != pat[i] {
			return false
		}
	}
	return true
}

func (m *noIndexMatcher) processToken(tok []byte, tokPos int, matched *uint64, st *noIndexScanState) bool {
	for i := range m.leaves {
		lf := &m.leaves[i]
		bit := uint64(1) << lf.bitIdx
		if (*matched & bit) != 0 {
			continue
		}
		switch lf.kind {
		case leafTerm:
			if len(tok) == len(lf.lit) && bytes.Equal(tok, lf.lit) {
				*matched |= bit
			}
		case leafPrefix:
			if bytes.HasPrefix(tok, lf.lit) {
				*matched |= bit
			}
		case leafSuffix:
			if bytes.HasSuffix(tok, lf.lit) {
				*matched |= bit
			}
		case leafInfix:
			if bytes.Contains(tok, lf.lit) {
				*matched |= bit
			}
		case leafDotPattern:
			if matchDotPattern(tok, lf.lit) {
				*matched |= bit
			}
		case leafRegexp:
			if lf.re.Match(tok) {
				*matched |= bit
			}
		case leafPhrase:
			terms := lf.terms
			if len(terms) == 0 {
				continue
			}
			if lf.slop == 0 {
				var next uint64
				if len(tok) == len(terms[0]) && bytes.Equal(tok, terms[0]) {
					next |= 1
				}
				active := st.phraseActive[i]
				for active != 0 {
					tz := bits.TrailingZeros64(active)
					active &= active - 1
					k := tz + 1
					if k < len(terms) && len(tok) == len(terms[k]) && bytes.Equal(tok, terms[k]) {
						if k == len(terms)-1 {
							*matched |= bit
							next = 0
							break
						}
						next |= uint64(1) << uint(k)
					}
				}
				st.phraseActive[i] = next
			} else {
				lp := st.phraseLastPos[i]
				for k := len(terms) - 1; k >= 1; k-- {
					if lp[k-1] >= 0 && tokPos-lp[k-1] <= lf.slop+1 && len(tok) == len(terms[k]) && bytes.Equal(tok, terms[k]) {
						lp[k] = tokPos
						if k == len(terms)-1 {
							*matched |= bit
						}
					}
				}
				if len(tok) == len(terms[0]) && bytes.Equal(tok, terms[0]) {
					lp[0] = tokPos
				}
			}
		}
	}
	if m.earlyOr && *matched != 0 {
		return true
	}
	if m.earlyAndMask != 0 && (*matched&m.earlyAndMask) == m.earlyAndMask {
		return true
	}
	if m.earlyMinMatch > 0 && bits.OnesCount64(*matched&m.earlyMinMask) >= m.earlyMinMatch {
		return true
	}
	return false
}

// Match evaluates the compiled expression against a raw UTF-8 Body byte slice.
func (m *noIndexMatcher) Match(body []byte, st *noIndexScanState) bool {
	if m.matchAll {
		return true
	}
	if len(body) == 0 {
		return evalNode(m.root, 0)
	}
	if m.asciiFast && !sliceHasHighByte(body) {
		lower, _ := toLowerASCIIBlock(st.lowerBuf[:0], body)
		st.lowerBuf = lower
		return m.evalNodeASCII(m.root, lower)
	}
	if m.hasPhrases {
		for i := range m.leaves {
			if m.leaves[i].kind == leafPhrase {
				st.phraseActive[i] = 0
				if m.leaves[i].slop > 0 {
					lp := st.phraseLastPos[i]
					for j := range lp {
						lp[j] = -1
					}
				}
			}
		}
	}

	var matched uint64
	tokPos := 0
	n := len(body)
	i := 0
	for i < n {
		b := body[i]
		if b < 0x80 {
			lb := asciiLowerAlnum[b]
			if lb == 0 {
				i++
				continue
			}
			tlen := 0
			for i < n {
				c := body[i]
				if c >= 0x80 {
					return m.matchUnicode(body, st)
				}
				lc := asciiLowerAlnum[c]
				if lc == 0 {
					break
				}
				if tlen < len(st.tokBuf) {
					st.tokBuf[tlen] = lc
					tlen++
				}
				i++
			}
			if m.processToken(st.tokBuf[:tlen], tokPos, &matched, st) {
				return true
			}
			tokPos++
		} else {
			return m.matchUnicode(body, st)
		}
	}
	return evalNode(m.root, matched)
}

func (m *noIndexMatcher) matchUnicode(body []byte, st *noIndexScanState) bool {
	if m.hasPhrases {
		for i := range m.leaves {
			if m.leaves[i].kind == leafPhrase {
				st.phraseActive[i] = 0
				if m.leaves[i].slop > 0 {
					lp := st.phraseLastPos[i]
					for j := range lp {
						lp[j] = -1
					}
				}
			}
		}
	}
	var matched uint64
	tokPos := 0
	var rbuf [4]byte
	tlen := 0
	inTok := false
	for i := 0; i < len(body); {
		r, sz := utf8.DecodeRune(body[i:])
		i += sz
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			inTok = true
			lr := unicode.ToLower(r)
			n := utf8.EncodeRune(rbuf[:], lr)
			if tlen+n <= len(st.tokBuf) {
				copy(st.tokBuf[tlen:], rbuf[:n])
				tlen += n
			}
		} else if inTok {
			if m.processToken(st.tokBuf[:tlen], tokPos, &matched, st) {
				return true
			}
			tokPos++
			tlen = 0
			inTok = false
		}
	}
	if inTok && tlen > 0 {
		if m.processToken(st.tokBuf[:tlen], tokPos, &matched, st) {
			return true
		}
	}
	return evalNode(m.root, matched)
}

// --- Chunked BodyBlock streaming with SWAR lowercasing & SIMD block prefilter ---

var bodyBlockCRC32CTable = crc32.MakeTable(crc32.Castagnoli)

// decodeBodySplitBlock verifies per-block CRC32C and decodes a ColumnSplitString
// Body block via AutoCodec into dst, checks plain length-prefixed encoding
// (encMode == 0), and returns both the full backing buffer (for pool reuse) and
// the uvarint-prefixed payload slice raw[1:].
func decodeBodySplitBlock(dst []byte, bm collections.ColumnSplitBlockMeta, comp []byte) (backing, payload []byte, err error) {
	if got := crc32.Checksum(comp, bodyBlockCRC32CTable); got != bm.CRC32C {
		return dst, nil, fmt.Errorf("body block crc32c mismatch: got 0x%08x want 0x%08x", got, bm.CRC32C)
	}
	raw, err := collections.DecodeAutoBlock(dst[:0], bm.Codec, int(bm.RawLen), comp, collections.DefaultAutoCodecMaxDecodeBytes)
	if err != nil {
		return dst, nil, err
	}
	if len(raw) < 1 {
		return raw, nil, errors.New("empty body column block")
	}
	if raw[0] != 0 {
		return raw, nil, fmt.Errorf("unsupported body string encoding mode %d", raw[0])
	}
	return raw, raw[1:], nil
}

// scanBodyBlocksChunked reads contiguous BodyBlocks covering [minDoc, maxDoc)
// in <= 4 MiB coalesced ReadAt chunks, skips TsBlocks with tsBlockMatch < 0,
// decodes + SWAR-lowercases each block into pooled buffers, applies the
// block-level SIMD prefilter, and invokes fn per surviving block.
func scanBodyBlocksChunked(
	cols *ColsReader,
	matcher *noIndexMatcher,
	minDoc, maxDoc uint32,
	hasMinTs bool, minTs int64,
	hasMaxTs bool, maxTs int64,
	fn func(blkStart uint32, blkCnt int, raw, lower []byte, tsMatch int, blockHasHighByte bool, activeMask uint64) (bool, error),
) error {
	if maxDoc <= minDoc || cols.rowCount == 0 {
		return nil
	}
	if maxDoc > cols.rowCount {
		maxDoc = cols.rowCount
	}
	blkRows := cols.blockRows
	bodyBlocks := cols.bodyBlocks
	if blkRows == 0 || len(bodyBlocks) == 0 {
		return nil
	}

	firstBlk := int(minDoc / blkRows)
	lastBlk := int((maxDoc - 1) / blkRows)
	if lastBlk >= len(bodyBlocks) {
		lastBlk = len(bodyBlocks) - 1
	}

	const maxChunkBytes = 4 << 20
	chunkBuf := getPooledBytes(&noIdxChunkPool, maxChunkBytes)
	defer putPooledBytes(&noIdxChunkPool, chunkBuf, 8<<20)

	rawBuf := getPooledBytes(&noIdxRawPool, 512<<10)
	defer func() { putPooledBytes(&noIdxRawPool, rawBuf, 4<<20) }()

	lowerBuf := getPooledBytes(&noIdxLowerPool, 512<<10)
	defer func() { putPooledBytes(&noIdxLowerPool, lowerBuf, 4<<20) }()

	needPrefilter := len(matcher.prefilterReq) > 0 || len(matcher.prefilterAny) > 0

	b := firstBlk
	for b <= lastBlk {
		if (hasMinTs || hasMaxTs) && len(cols.tsBlocks) > 0 {
			if cols.tsBlockMatch(b, hasMinTs, minTs, hasMaxTs, maxTs) < 0 {
				b++
				continue
			}
		}
		chunkStart := b
		baseOff := int64(bodyBlocks[b].Offset)
		endOff := baseOff + int64(bodyBlocks[b].Length)
		b++
		for b <= lastBlk {
			if (hasMinTs || hasMaxTs) && len(cols.tsBlocks) > 0 {
				if cols.tsBlockMatch(b, hasMinTs, minTs, hasMaxTs, maxTs) < 0 {
					break
				}
			}
			ref := bodyBlocks[b]
			refOff := int64(ref.Offset)
			if refOff != endOff || (refOff+int64(ref.Length)-baseOff) > maxChunkBytes {
				break
			}
			endOff = refOff + int64(ref.Length)
			b++
		}
		chunkEnd := b
		spanLen := int(endOff - baseOff)
		if cap(chunkBuf) < spanLen {
			chunkBuf = make([]byte, spanLen)
		} else {
			chunkBuf = chunkBuf[:spanLen]
		}
		if _, err := cols.ra.ReadAt(chunkBuf, baseOff); err != nil {
			return fmt.Errorf("read body chunk [%d..%d): %w", chunkStart, chunkEnd, err)
		}

		for bi := chunkStart; bi < chunkEnd; bi++ {
			ref := bodyBlocks[bi]
			rel := int(int64(ref.Offset) - baseOff)
			comp := chunkBuf[rel : rel+int(ref.Length)]
			blkStart := uint32(bi) * blkRows
			blkCnt := int(blkRows)
			if blkStart+uint32(blkCnt) > cols.rowCount {
				blkCnt = int(cols.rowCount - blkStart)
			}
			tsMatch := 1
			if (hasMinTs || hasMaxTs) && len(cols.tsBlocks) > 0 {
				tsMatch = cols.tsBlockMatch(bi, hasMinTs, minTs, hasMaxTs, maxTs)
				if tsMatch < 0 {
					continue
				}
			}

			var payload []byte
			var err error
			rawBuf, payload, err = decodeBodySplitBlock(rawBuf, ref, comp)
			if err != nil {
				return err
			}
			var hasHigh bool
			activeMask := ^uint64(0)
			if matcher.asciiFast {
				lowerBuf, hasHigh = toLowerASCIIBlock(lowerBuf, payload)
				if needPrefilter {
					var ok bool
					ok, activeMask = matcher.blockPrefilter(lowerBuf)
					if !ok {
						continue
					}
				}
			}
			cont, err := fn(blkStart, blkCnt, payload, lowerBuf, tsMatch, hasHigh, activeMask)
			if err != nil {
				return err
			}
			if !cont {
				return nil
			}
		}
	}
	return nil
}

func (m *noIndexMatcher) blockJumpAnchor(activeMask uint64) []byte {
	if !m.asciiFast {
		return nil
	}
	if len(m.prefilterReq) > 0 {
		return m.prefilterReq[0]
	}
	if len(m.prefilterAny) > 0 && bits.OnesCount64(activeMask) == 1 {
		idx := bits.TrailingZeros64(activeMask)
		if idx < len(m.prefilterAny) {
			return m.prefilterAny[idx]
		}
	}
	return nil
}

// countMatchesInBlock counts matching rows in a decoded BodyBlock for [minDoc, maxDoc).
func countMatchesInBlock(
	matcher *noIndexMatcher,
	blkStart uint32,
	blkCnt int,
	minDoc, maxDoc uint32,
	raw, lower []byte,
	blockHasHighByte bool,
	activeMask uint64,
	st *noIndexScanState,
) (uint64, error) {
	var hits uint64
	rawLen := len(raw)

	// Block-wide AVX2 bytes.Index jumping when a single required ASCII literal exists.
	if jumpLit := matcher.blockJumpAnchor(activeMask); len(jumpLit) > 0 {
		rowIdx := 0
		rowPos := 0
		rowStart := 0
		rowEnd := 0
		searchPos := 0
		for searchPos+len(jumpLit) <= rawLen {
			hit := bytes.Index(lower[searchPos:], jumpLit)
			if hit < 0 {
				break
			}
			hitPos := searchPos + hit
			for rowEnd <= hitPos {
				if rowIdx >= blkCnt {
					return hits, nil
				}
				var l uint64
				if rowPos >= rawLen {
					return 0, errors.New("corrupt body block")
				}
				if b := raw[rowPos]; b < 0x80 {
					l = uint64(b)
					rowPos++
				} else {
					var n int
					l, n = binary.Uvarint(raw[rowPos:])
					if n <= 0 {
						return 0, errors.New("corrupt body varint")
					}
					rowPos += n
				}
				rowStart = rowPos
				rowEnd = rowStart + int(l)
				if rowEnd > rawLen {
					return 0, errors.New("corrupt body length")
				}
				rowPos = rowEnd
				rowIdx++
			}
			if hitPos < rowStart {
				searchPos = rowStart
				continue
			}
			docID := blkStart + uint32(rowIdx-1)
			if docID >= minDoc && docID < maxDoc {
				if matcher.MatchPreloweredMasked(raw[rowStart:rowEnd], lower[rowStart:rowEnd], blockHasHighByte, activeMask, st) {
					hits++
				}
			}
			searchPos = rowEnd
		}
		return hits, nil
	}

	pos := 0
	if blkStart >= minDoc && blkStart+uint32(blkCnt) <= maxDoc {
		for i := 0; i < blkCnt; i++ {
			var l uint64
			if pos >= rawLen {
				return 0, errors.New("corrupt body block")
			}
			if b := raw[pos]; b < 0x80 {
				l = uint64(b)
				pos++
			} else {
				var n int
				l, n = binary.Uvarint(raw[pos:])
				if n <= 0 {
					return 0, errors.New("corrupt body varint")
				}
				pos += n
			}
			end := pos + int(l)
			if end > rawLen {
				return 0, errors.New("corrupt body length")
			}
			if matcher.MatchPreloweredMasked(raw[pos:end], lower[pos:end], blockHasHighByte, activeMask, st) {
				hits++
			}
			pos = end
		}
		return hits, nil
	}

	for i := 0; i < blkCnt; i++ {
		var l uint64
		if pos >= rawLen {
			return 0, errors.New("corrupt body block")
		}
		if b := raw[pos]; b < 0x80 {
			l = uint64(b)
			pos++
		} else {
			var n int
			l, n = binary.Uvarint(raw[pos:])
			if n <= 0 {
				return 0, errors.New("corrupt body varint")
			}
			pos += n
		}
		end := pos + int(l)
		if end > rawLen {
			return 0, errors.New("corrupt body length")
		}
		docID := blkStart + uint32(i)
		if docID >= minDoc && docID < maxDoc {
			if matcher.MatchPreloweredMasked(raw[pos:end], lower[pos:end], blockHasHighByte, activeMask, st) {
				hits++
			}
		}
		pos = end
	}
	return hits, nil
}

func (s *Server) execNoIndex(
	ctx context.Context,
	splits []*objstore.SplitEntry,
	q *QuerySpec,
	hasMinTs bool, minTs int64,
	hasMaxTs bool, maxTs int64,
	res *QueryResult,
) error {
	matcher, err := compileNoIndexMatcher(q.Expr)
	if err != nil {
		return err
	}
	switch q.Task {
	case "count":
		return s.execCountNoIndex(ctx, splits, matcher, q, hasMinTs, minTs, hasMaxTs, maxTs, res)
	case "group_by":
		return s.execGroupByNoIndex(ctx, splits, matcher, q, hasMinTs, minTs, hasMaxTs, maxTs, res)
	case "recent":
		return s.execRecentNoIndex(ctx, splits, matcher, q, hasMinTs, minTs, hasMaxTs, maxTs, res)
	default:
		return fmt.Errorf("unsupported task %q", q.Task)
	}
}

func pruneSplitDocRange(
	cols *ColsReader,
	q *QuerySpec,
	hasMinTs bool, minTs int64,
	hasMaxTs bool, maxTs int64,
) (minDoc, maxDoc uint32, needTsCheck bool, ok bool) {
	minDoc = 0
	maxDoc = cols.rowCount
	rangeMinTs := cols.minTimestamp
	rangeMaxTs := cols.maxTimestamp

	if q.Service != "" {
		sr, found := cols.ServiceRange(q.Service)
		if !found {
			return 0, 0, false, false
		}
		if (hasMinTs && sr.MaxTs < minTs) || (hasMaxTs && sr.MinTs > maxTs) {
			return 0, 0, false, false
		}
		minDoc = sr.MinDoc
		maxDoc = sr.MaxDoc
		rangeMinTs = sr.MinTs
		rangeMaxTs = sr.MaxTs
	}
	if (hasMinTs || hasMaxTs) && cols.rowCount > 0 && len(cols.tsBlocks) > 0 {
		newMin, newMax, _, _, found := cols.tightenRangeByTsBlocks(minDoc, maxDoc, hasMinTs, minTs, hasMaxTs, maxTs)
		if !found {
			return 0, 0, false, false
		}
		minDoc = newMin
		maxDoc = newMax
	}
	if maxDoc <= minDoc {
		return 0, 0, false, false
	}
	needTsCheck = (hasMinTs && rangeMinTs < minTs) || (hasMaxTs && rangeMaxTs > maxTs)
	return minDoc, maxDoc, needTsCheck, true
}

func (s *Server) execCountNoIndex(
	ctx context.Context,
	splits []*objstore.SplitEntry,
	matcher *noIndexMatcher,
	q *QuerySpec,
	hasMinTs bool, minTs int64,
	hasMaxTs bool, maxTs int64,
	res *QueryResult,
) error {
	var mu sync.Mutex
	var total uint64

	err := s.splitSet.ForEachSplitParallel(ctx, splits, s.concurrency, func(_ context.Context, e *objstore.SplitEntry) error {
		sp := s.opened[e.Descriptor.SplitID]
		minDoc, maxDoc, needTsCheck, ok := pruneSplitDocRange(sp.cols, q, hasMinTs, minTs, hasMaxTs, maxTs)
		if !ok {
			return nil
		}
		needSevCheck := q.MinSeverity > 0
		minSev := uint8(q.MinSeverity)

		if matcher.matchAll && !needTsCheck && !needSevCheck {
			mu.Lock()
			total += uint64(maxDoc - minDoc)
			mu.Unlock()
			return nil
		}

		sess := sp.cols.NewQuerySession()
		defer sess.Close()
		var st noIndexScanState
		matcher.initState(&st)

		var localCount uint64
		if matcher.matchAll {
			blkRows := sp.cols.blockRows
			for docID := minDoc; docID < maxDoc; docID++ {
				if needSevCheck {
					sev, ok := sess.SeverityNumber(docID)
					if !ok || sev < minSev {
						continue
					}
				}
				if needTsCheck {
					m := sp.cols.tsBlockMatch(int(docID/blkRows), hasMinTs, minTs, hasMaxTs, maxTs)
					if m < 0 {
						nextDoc := (docID/blkRows + 1) * blkRows
						if nextDoc > docID {
							docID = nextDoc - 1
						}
						continue
					}
					if m == 0 {
						ts, ok := sess.Timestamp(docID)
						if !ok || (hasMinTs && ts < minTs) || (hasMaxTs && ts > maxTs) {
							continue
						}
					}
				}
				localCount++
			}
		} else {
			err := scanBodyBlocksChunked(sp.cols, matcher, minDoc, maxDoc, hasMinTs, minTs, hasMaxTs, maxTs,
				func(blkStart uint32, blkCnt int, raw, lower []byte, tsMatch int, blockHasHighByte bool, activeMask uint64) (bool, error) {
					if !needSevCheck && (!needTsCheck || tsMatch > 0) {
						hits, err := countMatchesInBlock(matcher, blkStart, blkCnt, minDoc, maxDoc, raw, lower, blockHasHighByte, activeMask, &st)
						if err != nil {
							return false, err
						}
						localCount += hits
						return true, nil
					}
					pos := 0
					rawLen := len(raw)
					for i := 0; i < blkCnt; i++ {
						var l uint64
						if b := raw[pos]; b < 0x80 {
							l = uint64(b)
							pos++
						} else {
							var n int
							l, n = binary.Uvarint(raw[pos:])
							if n <= 0 {
								return false, errors.New("corrupt body varint")
							}
							pos += n
						}
						end := pos + int(l)
						if end > rawLen {
							return false, errors.New("corrupt body length")
						}
						docID := blkStart + uint32(i)
						if docID >= minDoc && docID < maxDoc {
							if matcher.MatchPreloweredMasked(raw[pos:end], lower[pos:end], blockHasHighByte, activeMask, &st) {
								if needSevCheck {
									sev, ok := sess.SeverityNumber(docID)
									if !ok || sev < minSev {
										pos = end
										continue
									}
								}
								if needTsCheck && tsMatch == 0 {
									ts, ok := sess.Timestamp(docID)
									if !ok || (hasMinTs && ts < minTs) || (hasMaxTs && ts > maxTs) {
										pos = end
										continue
									}
								}
								localCount++
							}
						}
						pos = end
					}
					return true, nil
				})
			if err != nil {
				return err
			}
		}
		if err := sess.Err(); err != nil {
			return err
		}
		mu.Lock()
		total += localCount
		mu.Unlock()
		return nil
	})
	if err != nil {
		return err
	}
	res.Count = total
	return nil
}

// accumulateDictRunBlock accumulates matches in a decoded BodyBlock into counts[]
// using RLE TextV3DocRuns, taking the single-run fast path whenever the block
// lies entirely inside one run.
func accumulateDictRunBlock(
	matcher *noIndexMatcher,
	runs []collections.TextV3DocRun,
	runCur *int,
	counts []uint64,
	blkStart uint32,
	blkCnt int,
	minDoc, maxDoc uint32,
	raw, lower []byte,
	blockHasHighByte bool,
	activeMask uint64,
	st *noIndexScanState,
) error {
	effStart := blkStart
	if minDoc > effStart {
		effStart = minDoc
	}
	effEnd := blkStart + uint32(blkCnt)
	if maxDoc < effEnd {
		effEnd = maxDoc
	}
	if effEnd <= effStart {
		return nil
	}

	cur := *runCur
	for cur < len(runs) && runs[cur].EndDoc <= effStart {
		cur++
	}
	if cur >= len(runs) {
		*runCur = cur
		return nil
	}
	// Single-run fast path: entire active block falls inside runs[cur]!
	if effEnd <= runs[cur].EndDoc {
		*runCur = cur
		hits, err := countMatchesInBlock(matcher, blkStart, blkCnt, minDoc, maxDoc, raw, lower, blockHasHighByte, activeMask, st)
		if err != nil {
			return err
		}
		if hits > 0 {
			id := runs[cur].Bucket
			if int(id) < len(counts) {
				counts[id] += hits
			}
		}
		return nil
	}

	// Block straddles run boundaries: advance local run cursor inline.
	pos := 0
	rawLen := len(raw)
	runEnd := runs[cur].EndDoc
	runID := runs[cur].Bucket
	for i := 0; i < blkCnt; i++ {
		var l uint64
		if b := raw[pos]; b < 0x80 {
			l = uint64(b)
			pos++
		} else {
			var n int
			l, n = binary.Uvarint(raw[pos:])
			if n <= 0 {
				return errors.New("corrupt body varint")
			}
			pos += n
		}
		end := pos + int(l)
		if end > rawLen {
			return errors.New("corrupt body length")
		}
		docID := blkStart + uint32(i)
		if docID >= minDoc && docID < maxDoc {
			for docID >= runEnd {
				cur++
				if cur >= len(runs) {
					*runCur = cur
					return nil
				}
				runEnd = runs[cur].EndDoc
				runID = runs[cur].Bucket
			}
			if matcher.MatchPreloweredMasked(raw[pos:end], lower[pos:end], blockHasHighByte, activeMask, st) {
				if int(runID) < len(counts) {
					counts[runID]++
				}
			}
		}
		pos = end
	}
	*runCur = cur
	return nil
}

func (s *Server) execGroupByNoIndex(
	ctx context.Context,
	splits []*objstore.SplitEntry,
	matcher *noIndexMatcher,
	q *QuerySpec,
	hasMinTs bool, minTs int64,
	hasMaxTs bool, maxTs int64,
	res *QueryResult,
) error {
	if len(q.GroupBy) == 0 {
		return fmt.Errorf("group_by requires at least one key")
	}

	var mu sync.Mutex
	merged := make(map[string]uint64, 64)
	isMinute := len(q.GroupBy) == 1 && q.GroupBy[0] == "minute"
	mergedMin := make(map[uint32]uint64, 256)

	err := s.splitSet.ForEachSplitParallel(ctx, splits, s.concurrency, func(_ context.Context, e *objstore.SplitEntry) error {
		sp := s.opened[e.Descriptor.SplitID]
		minDoc, maxDoc, needTsCheck, ok := pruneSplitDocRange(sp.cols, q, hasMinTs, minTs, hasMaxTs, maxTs)
		if !ok {
			return nil
		}
		needSevCheck := q.MinSeverity > 0
		minSev := uint8(q.MinSeverity)

		sess := sp.cols.NewQuerySession()
		defer sess.Close()
		var st noIndexScanState
		matcher.initState(&st)

		if len(q.GroupBy) == 1 {
			switch q.GroupBy[0] {
			case "SeverityText":
				dict := sp.cols.sevTextDict
				sevRuns := sp.cols.severityDocRuns
				if len(sevRuns) == 0 {
					if err := sess.PrefetchSeverityText(minDoc, maxDoc, true); err != nil {
						return err
					}
				}
				counts := make([]uint64, len(dict))
				runCur := 0
				err := scanBodyBlocksChunked(sp.cols, matcher, minDoc, maxDoc, hasMinTs, minTs, hasMaxTs, maxTs,
					func(blkStart uint32, blkCnt int, raw, lower []byte, tsMatch int, blockHasHighByte bool, activeMask uint64) (bool, error) {
						if len(sevRuns) > 0 && !needSevCheck && (!needTsCheck || tsMatch > 0) {
							if err := accumulateDictRunBlock(matcher, sevRuns, &runCur, counts, blkStart, blkCnt, minDoc, maxDoc, raw, lower, blockHasHighByte, activeMask, &st); err != nil {
								return false, err
							}
							return true, nil
						}
						pos := 0
						rawLen := len(raw)
						for i := 0; i < blkCnt; i++ {
							var l uint64
							if b := raw[pos]; b < 0x80 {
								l = uint64(b)
								pos++
							} else {
								var n int
								l, n = binary.Uvarint(raw[pos:])
								if n <= 0 {
									return false, errors.New("corrupt body varint")
								}
								pos += n
							}
							end := pos + int(l)
							if end > rawLen {
								return false, errors.New("corrupt body length")
							}
							docID := blkStart + uint32(i)
							if docID >= minDoc && docID < maxDoc {
								if matcher.MatchPreloweredMasked(raw[pos:end], lower[pos:end], blockHasHighByte, activeMask, &st) {
									if needSevCheck {
										sev, ok := sess.SeverityNumber(docID)
										if !ok || sev < minSev {
											pos = end
											continue
										}
									}
									if needTsCheck && tsMatch == 0 {
										ts, ok := sess.Timestamp(docID)
										if !ok || (hasMinTs && ts < minTs) || (hasMaxTs && ts > maxTs) {
											pos = end
											continue
										}
									}
									if id, ok := sess.SeverityTextID(docID); ok && int(id) < len(counts) {
										counts[id]++
									}
								}
							}
							pos = end
						}
						return true, nil
					})
				if err != nil {
					return err
				}
				if err := sess.Err(); err != nil {
					return err
				}
				mu.Lock()
				for id, cnt := range counts {
					if cnt > 0 {
						merged[dict[id]] += cnt
					}
				}
				mu.Unlock()
				return nil

			case "ScopeName":
				dict := sp.cols.scopeNameDict
				scopeRuns := sp.cols.scopeDocRuns
				if len(scopeRuns) == 0 {
					if err := sess.PrefetchScopeName(minDoc, maxDoc, true); err != nil {
						return err
					}
				}
				counts := make([]uint64, len(dict))
				runCur := 0
				err := scanBodyBlocksChunked(sp.cols, matcher, minDoc, maxDoc, hasMinTs, minTs, hasMaxTs, maxTs,
					func(blkStart uint32, blkCnt int, raw, lower []byte, tsMatch int, blockHasHighByte bool, activeMask uint64) (bool, error) {
						if len(scopeRuns) > 0 && !needSevCheck && (!needTsCheck || tsMatch > 0) {
							if err := accumulateDictRunBlock(matcher, scopeRuns, &runCur, counts, blkStart, blkCnt, minDoc, maxDoc, raw, lower, blockHasHighByte, activeMask, &st); err != nil {
								return false, err
							}
							return true, nil
						}
						pos := 0
						rawLen := len(raw)
						for i := 0; i < blkCnt; i++ {
							var l uint64
							if b := raw[pos]; b < 0x80 {
								l = uint64(b)
								pos++
							} else {
								var n int
								l, n = binary.Uvarint(raw[pos:])
								if n <= 0 {
									return false, errors.New("corrupt body varint")
								}
								pos += n
							}
							end := pos + int(l)
							if end > rawLen {
								return false, errors.New("corrupt body length")
							}
							docID := blkStart + uint32(i)
							if docID >= minDoc && docID < maxDoc {
								if matcher.MatchPreloweredMasked(raw[pos:end], lower[pos:end], blockHasHighByte, activeMask, &st) {
									if needSevCheck {
										sev, ok := sess.SeverityNumber(docID)
										if !ok || sev < minSev {
											pos = end
											continue
										}
									}
									if needTsCheck && tsMatch == 0 {
										ts, ok := sess.Timestamp(docID)
										if !ok || (hasMinTs && ts < minTs) || (hasMaxTs && ts > maxTs) {
											pos = end
											continue
										}
									}
									if id, ok := sess.ScopeNameID(docID); ok && int(id) < len(counts) {
										counts[id]++
									}
								}
							}
							pos = end
						}
						return true, nil
					})
				if err != nil {
					return err
				}
				if err := sess.Err(); err != nil {
					return err
				}
				mu.Lock()
				for id, cnt := range counts {
					if cnt > 0 {
						merged[dict[id]] += cnt
					}
				}
				mu.Unlock()
				return nil

			case "minute":
				minRuns := sp.cols.minuteDocRuns
				baseMin := sp.cols.baseMinute
				localMin := make(map[uint32]uint64, 32)
				minCur := 0
				err := scanBodyBlocksChunked(sp.cols, matcher, minDoc, maxDoc, hasMinTs, minTs, hasMaxTs, maxTs,
					func(blkStart uint32, blkCnt int, raw, lower []byte, tsMatch int, blockHasHighByte bool, activeMask uint64) (bool, error) {
						if len(minRuns) > 0 && !needSevCheck && (!needTsCheck || tsMatch > 0) {
							effStart := blkStart
							if minDoc > effStart {
								effStart = minDoc
							}
							effEnd := blkStart + uint32(blkCnt)
							if maxDoc < effEnd {
								effEnd = maxDoc
							}
							for minCur < len(minRuns) && minRuns[minCur].EndDoc <= effStart {
								minCur++
							}
							if minCur < len(minRuns) && effEnd <= minRuns[minCur].EndDoc {
								hits, err := countMatchesInBlock(matcher, blkStart, blkCnt, minDoc, maxDoc, raw, lower, blockHasHighByte, activeMask, &st)
								if err != nil {
									return false, err
								}
								if hits > 0 {
									localMin[uint32(baseMin+int64(minRuns[minCur].Bucket))] += hits
								}
								return true, nil
							}
						}
						pos := 0
						rawLen := len(raw)
						for i := 0; i < blkCnt; i++ {
							var l uint64
							if b := raw[pos]; b < 0x80 {
								l = uint64(b)
								pos++
							} else {
								var n int
								l, n = binary.Uvarint(raw[pos:])
								if n <= 0 {
									return false, errors.New("corrupt body varint")
								}
								pos += n
							}
							end := pos + int(l)
							if end > rawLen {
								return false, errors.New("corrupt body length")
							}
							docID := blkStart + uint32(i)
							if docID >= minDoc && docID < maxDoc {
								if matcher.MatchPreloweredMasked(raw[pos:end], lower[pos:end], blockHasHighByte, activeMask, &st) {
									if needSevCheck {
										sev, ok := sess.SeverityNumber(docID)
										if !ok || sev < minSev {
											pos = end
											continue
										}
									}
									if needTsCheck && tsMatch == 0 {
										ts, ok := sess.Timestamp(docID)
										if !ok || (hasMinTs && ts < minTs) || (hasMaxTs && ts > maxTs) {
											pos = end
											continue
										}
									}
									if mb, ok := sess.MinuteBucket(docID); ok {
										localMin[mb]++
									}
								}
							}
							pos = end
						}
						return true, nil
					})
				if err != nil {
					return err
				}
				if err := sess.Err(); err != nil {
					return err
				}
				mu.Lock()
				for k, cnt := range localMin {
					mergedMin[k] += cnt
				}
				mu.Unlock()
				return nil
			default:
				return fmt.Errorf("unsupported group_by key %q", q.GroupBy[0])
			}
		}

		if len(q.GroupBy) == 2 && q.GroupBy[0] == "SeverityText" && q.GroupBy[1] == "ScopeName" {
			sevDict := sp.cols.sevTextDict
			scopeDict := sp.cols.scopeNameDict
			sevRuns := sp.cols.severityDocRuns
			scopeRuns := sp.cols.scopeDocRuns
			if len(sevRuns) == 0 {
				if err := sess.PrefetchSeverityText(minDoc, maxDoc, true); err != nil {
					return err
				}
			}
			if len(scopeRuns) == 0 {
				if err := sess.PrefetchScopeName(minDoc, maxDoc, true); err != nil {
					return err
				}
			}
			scopeLen := uint32(len(scopeDict))
			denseSize := len(sevDict) * len(scopeDict)
			var dense []uint64
			var sparse map[uint32]uint64
			if denseSize > 0 && denseSize <= 65536 {
				dense = make([]uint64, denseSize)
			} else {
				sparse = make(map[uint32]uint64, 64)
			}
			sevCur, scopeCur := 0, 0
			err := scanBodyBlocksChunked(sp.cols, matcher, minDoc, maxDoc, hasMinTs, minTs, hasMaxTs, maxTs,
				func(blkStart uint32, blkCnt int, raw, lower []byte, tsMatch int, blockHasHighByte bool, activeMask uint64) (bool, error) {
					if len(sevRuns) > 0 && len(scopeRuns) > 0 && !needSevCheck && (!needTsCheck || tsMatch > 0) {
						effStart := blkStart
						if minDoc > effStart {
							effStart = minDoc
						}
						effEnd := blkStart + uint32(blkCnt)
						if maxDoc < effEnd {
							effEnd = maxDoc
						}
						for sevCur < len(sevRuns) && sevRuns[sevCur].EndDoc <= effStart {
							sevCur++
						}
						for scopeCur < len(scopeRuns) && scopeRuns[scopeCur].EndDoc <= effStart {
							scopeCur++
						}
						// Single-run pair fast path: entire block has constant (SeverityText, ScopeName)!
						if sevCur < len(sevRuns) && scopeCur < len(scopeRuns) &&
							effEnd <= sevRuns[sevCur].EndDoc && effEnd <= scopeRuns[scopeCur].EndDoc {
							hits, err := countMatchesInBlock(matcher, blkStart, blkCnt, minDoc, maxDoc, raw, lower, blockHasHighByte, activeMask, &st)
							if err != nil {
								return false, err
							}
							if hits > 0 {
								sevID := sevRuns[sevCur].Bucket
								scID := scopeRuns[scopeCur].Bucket
								if dense != nil {
									dense[sevID*scopeLen+scID] += hits
								} else {
									sparse[(sevID<<16)|(scID&0xFFFF)] += hits
								}
							}
							return true, nil
						}
					}

					pos := 0
					rawLen := len(raw)
					for i := 0; i < blkCnt; i++ {
						var l uint64
						if b := raw[pos]; b < 0x80 {
							l = uint64(b)
							pos++
						} else {
							var n int
							l, n = binary.Uvarint(raw[pos:])
							if n <= 0 {
								return false, errors.New("corrupt body varint")
							}
							pos += n
						}
						end := pos + int(l)
						if end > rawLen {
							return false, errors.New("corrupt body length")
						}
						docID := blkStart + uint32(i)
						if docID >= minDoc && docID < maxDoc {
							if matcher.MatchPreloweredMasked(raw[pos:end], lower[pos:end], blockHasHighByte, activeMask, &st) {
								if needSevCheck {
									sev, ok := sess.SeverityNumber(docID)
									if !ok || sev < minSev {
										pos = end
										continue
									}
								}
								if needTsCheck && tsMatch == 0 {
									ts, ok := sess.Timestamp(docID)
									if !ok || (hasMinTs && ts < minTs) || (hasMaxTs && ts > maxTs) {
										pos = end
										continue
									}
								}
								sevID, ok1 := sess.SeverityTextID(docID)
								scID, ok2 := sess.ScopeNameID(docID)
								if ok1 && ok2 {
									if dense != nil {
										dense[sevID*scopeLen+scID]++
									} else {
										sparse[(sevID<<16)|(scID&0xFFFF)]++
									}
								}
							}
						}
						pos = end
					}
					return true, nil
				})
			if err != nil {
				return err
			}
			if err := sess.Err(); err != nil {
				return err
			}
			mu.Lock()
			if dense != nil {
				for k, cnt := range dense {
					if cnt > 0 {
						sevID := uint32(k) / scopeLen
						scID := uint32(k) % scopeLen
						merged[sevDict[sevID]+"\t"+scopeDict[scID]] += cnt
					}
				}
			} else {
				for k, cnt := range sparse {
					sevID := k >> 16
					scID := k & 0xFFFF
					merged[sevDict[sevID]+"\t"+scopeDict[scID]] += cnt
				}
			}
			mu.Unlock()
			return nil
		}

		return fmt.Errorf("unsupported group_by keys %v", q.GroupBy)
	})
	if err != nil {
		return err
	}

	var buckets []GroupBucket
	if isMinute {
		buckets = make([]GroupBucket, 0, len(mergedMin))
		for minEpoch, cnt := range mergedMin {
			k := time.Unix(int64(minEpoch)*60, 0).UTC().Format("2006-01-02 15:04:00")
			buckets = append(buckets, GroupBucket{Key: k, Count: cnt})
		}
	} else {
		buckets = make([]GroupBucket, 0, len(merged))
		for k, cnt := range merged {
			buckets = append(buckets, GroupBucket{Key: k, Count: cnt})
		}
	}

	switch q.OrderBy {
	case "cnt_desc":
		sort.Slice(buckets, func(i, j int) bool {
			if buckets[i].Count != buckets[j].Count {
				return buckets[i].Count > buckets[j].Count
			}
			return buckets[i].Key < buckets[j].Key
		})
	case "key_asc":
		sort.Slice(buckets, func(i, j int) bool {
			return buckets[i].Key < buckets[j].Key
		})
	}
	if q.Limit > 0 && len(buckets) > q.Limit {
		buckets = buckets[:q.Limit]
	}
	res.Groups = buckets
	return nil
}

// recentMinHeap is a min-heap of recentCandidate ordered by (ts ASC, docID DESC)
// so heap[0] is the worst (smallest ts, or largest docID on tie) of the top-K.
type recentMinHeap []recentCandidate

func (h recentMinHeap) Len() int { return len(h) }
func (h recentMinHeap) Less(i, j int) bool {
	if h[i].ts != h[j].ts {
		return h[i].ts < h[j].ts
	}
	return h[i].docID > h[j].docID
}
func (h recentMinHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *recentMinHeap) Push(x any)   { *h = append(*h, x.(recentCandidate)) }
func (h *recentMinHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

func (s *Server) execRecentNoIndex(
	ctx context.Context,
	splits []*objstore.SplitEntry,
	matcher *noIndexMatcher,
	q *QuerySpec,
	hasMinTs bool, minTs int64,
	hasMaxTs bool, maxTs int64,
	res *QueryResult,
) error {
	limit := q.Limit
	if limit <= 0 {
		limit = 100
	}
	needSev := q.MinSeverity > 0
	minSev := uint8(q.MinSeverity)
	needPrefilter := len(matcher.prefilterReq) > 0 || len(matcher.prefilterAny) > 0

	if q.OrderBy == "ts_desc" {
		orderedSplits := make([]*objstore.SplitEntry, len(splits))
		copy(orderedSplits, splits)
		sort.Slice(orderedSplits, func(i, j int) bool {
			if orderedSplits[i].Descriptor.MaxTimestamp != orderedSplits[j].Descriptor.MaxTimestamp {
				return orderedSplits[i].Descriptor.MaxTimestamp > orderedSplits[j].Descriptor.MaxTimestamp
			}
			return orderedSplits[i].Descriptor.SplitID < orderedSplits[j].Descriptor.SplitID
		})

		var mu sync.Mutex
		var all []recentCandidate
		var hasGlobalFloor bool
		var globalFloorTs int64

		runSplit := func(_ context.Context, e *objstore.SplitEntry) error {
			mu.Lock()
			floorSet := hasGlobalFloor
			floorTs := globalFloorTs
			mu.Unlock()
			if floorSet && e.Descriptor.MaxTimestamp < floorTs {
				return nil
			}
			effHasMinTs := hasMinTs
			effMinTs := minTs
			if floorSet && (!effHasMinTs || floorTs > effMinTs) {
				effHasMinTs = true
				effMinTs = floorTs
			}
			sp := s.opened[e.Descriptor.SplitID]
			slices, monotonic, sevExactSatisfied := sp.cols.BuildMonotonicSlices(q.Service, effHasMinTs, effMinTs, hasMaxTs, maxTs, minSev)
			if len(slices) == 0 {
				return nil
			}
			splitNeedSev := needSev && !sevExactSatisfied
			sort.Slice(slices, func(i, j int) bool {
				if slices[i].MaxScore != slices[j].MaxScore {
					return slices[i].MaxScore > slices[j].MaxScore
				}
				return slices[i].MinDoc < slices[j].MinDoc
			})

			sess := sp.cols.NewQuerySession()
			defer sess.Close()
			var st noIndexScanState
			matcher.initState(&st)

			h := make(recentMinHeap, 0, limit+1)
			blkRows := sp.cols.blockRows
			bodyBlocks := sp.cols.bodyBlocks

			cachedBlk := -1
			cachedRaw := getPooledBytes(&noIdxRawPool, 512<<10)
			defer func() { putPooledBytes(&noIdxRawPool, cachedRaw, 4<<20) }()
			var cachedPayload []byte
			cachedLower := getPooledBytes(&noIdxLowerPool, 512<<10)
			defer func() { putPooledBytes(&noIdxLowerPool, cachedLower, 4<<20) }()
			cachedHasHigh := false
			cachedMayMatch := true

			var winBuf []byte
			winFirstBlk, winLastBlk := -1, -1
			var winBaseOff int64

			readBodyBlk := func(bi, maxBlk int) ([]byte, []byte, bool, bool, error) {
				if bi == cachedBlk {
					return cachedPayload, cachedLower, cachedHasHigh, cachedMayMatch, nil
				}
				if bi < winFirstBlk || bi > winLastBlk {
					const maxWinBlks = 16
					const maxWinBytes = 512 << 10
					winFirstBlk = bi
					winBaseOff = int64(bodyBlocks[bi].Offset)
					endOff := winBaseOff + int64(bodyBlocks[bi].Length)
					last := bi
					for nb := bi + 1; nb <= maxBlk && (nb-bi) < maxWinBlks; nb++ {
						nref := bodyBlocks[nb]
						nOff := int64(nref.Offset)
						if nOff != endOff || (nOff+int64(nref.Length)-winBaseOff) > maxWinBytes {
							break
						}
						endOff = nOff + int64(nref.Length)
						last = nb
					}
					winLastBlk = last
					spanLen := int(endOff - winBaseOff)
					if cap(winBuf) < spanLen {
						winBuf = make([]byte, spanLen)
					} else {
						winBuf = winBuf[:spanLen]
					}
					if _, err := sp.cols.ra.ReadAt(winBuf, winBaseOff); err != nil {
						winFirstBlk, winLastBlk = -1, -1
						return nil, nil, false, false, err
					}
				}
				ref := bodyBlocks[bi]
				rel := int(int64(ref.Offset) - winBaseOff)
				comp := winBuf[rel : rel+int(ref.Length)]
				backing, payload, err := decodeBodySplitBlock(cachedRaw, ref, comp)
				if err != nil {
					return nil, nil, false, false, err
				}
				cachedBlk = bi
				cachedRaw = backing
				cachedPayload = payload
				cachedMayMatch = true
				if matcher.asciiFast {
					cachedLower, cachedHasHigh = toLowerASCIIBlock(cachedLower, payload)
					if needPrefilter {
						if ok, _ := matcher.blockPrefilter(cachedLower); !ok {
							cachedMayMatch = false
						}
					}
				}
				return cachedPayload, cachedLower, cachedHasHigh, cachedMayMatch, nil
			}

			for _, sl := range slices {
				if len(h) >= limit && sl.HasMaxScore && sl.MaxScore < h[0].ts {
					break
				}
				if matcher.matchAll {
					for docID := sl.MinDoc; docID < sl.MaxDoc; docID++ {
						if (hasMinTs || hasMaxTs) && blkRows > 0 && len(sp.cols.tsBlocks) > 0 {
							m := sp.cols.tsBlockMatch(int(docID/blkRows), hasMinTs, minTs, hasMaxTs, maxTs)
							if m < 0 {
								nextDoc := (docID/blkRows + 1) * blkRows
								if nextDoc > docID {
									docID = nextDoc - 1
								}
								continue
							}
						}
						ts, ok := sess.Timestamp(docID)
						if !ok {
							break
						}
						if monotonic && len(h) >= limit && ts < h[0].ts {
							break
						}
						if (hasMinTs && ts < minTs) || (hasMaxTs && ts > maxTs) {
							continue
						}
						if splitNeedSev {
							sev, ok := sess.SeverityNumber(docID)
							if !ok || sev < minSev {
								continue
							}
						}
						cand := recentCandidate{
							splitID: e.Descriptor.SplitID,
							docID:   docID,
							ts:      ts,
							hasTs:   true,
						}
						if len(h) < limit {
							heap.Push(&h, cand)
						} else if ts > h[0].ts || (ts == h[0].ts && docID < h[0].docID) {
							h[0] = cand
							heap.Fix(&h, 0)
						}
					}
					continue
				}

				firstBlk := int(sl.MinDoc / blkRows)
				lastBlk := int((sl.MaxDoc - 1) / blkRows)
				if lastBlk >= len(bodyBlocks) {
					lastBlk = len(bodyBlocks) - 1
				}
				sliceDone := false
				for bi := firstBlk; bi <= lastBlk && !sliceDone; bi++ {
					blkStart := uint32(bi) * blkRows
					if (hasMinTs || hasMaxTs) && len(sp.cols.tsBlocks) > 0 {
						if sp.cols.tsBlockMatch(bi, hasMinTs, minTs, hasMaxTs, maxTs) < 0 {
							continue
						}
					}
					firstDocInBlk := blkStart
					if sl.MinDoc > firstDocInBlk {
						firstDocInBlk = sl.MinDoc
					}
					if monotonic && len(h) >= limit {
						tsFirst, ok := sess.Timestamp(firstDocInBlk)
						if !ok {
							break
						}
						if tsFirst < h[0].ts {
							sliceDone = true
							break
						}
					}
					raw, lower, hasHigh, mayMatch, err := readBodyBlk(bi, lastBlk)
					if err != nil {
						return err
					}
					if !mayMatch {
						continue
					}
					blkCnt := int(blkRows)
					if blkStart+uint32(blkCnt) > sp.cols.rowCount {
						blkCnt = int(sp.cols.rowCount - blkStart)
					}
					pos := 0
					rawLen := len(raw)
					for i := 0; i < blkCnt; i++ {
						var l uint64
						if b := raw[pos]; b < 0x80 {
							l = uint64(b)
							pos++
						} else {
							var n int
							l, n = binary.Uvarint(raw[pos:])
							if n <= 0 {
								return errors.New("corrupt body varint")
							}
							pos += n
						}
						end := pos + int(l)
						if end > rawLen {
							return errors.New("corrupt body length")
						}
						docID := blkStart + uint32(i)
						if docID >= sl.MinDoc && docID < sl.MaxDoc {
							if monotonic && len(h) >= limit {
								ts, ok := sess.Timestamp(docID)
								if !ok {
									sliceDone = true
									break
								}
								if ts < h[0].ts {
									sliceDone = true
									break
								}
								if (hasMinTs && ts < minTs) || (hasMaxTs && ts > maxTs) {
									pos = end
									continue
								}
								if splitNeedSev {
									sev, ok := sess.SeverityNumber(docID)
									if !ok || sev < minSev {
										pos = end
										continue
									}
								}
								if matcher.MatchPrelowered(raw[pos:end], lower[pos:end], hasHigh, &st) {
									if ts > h[0].ts || (ts == h[0].ts && docID < h[0].docID) {
										h[0] = recentCandidate{
											splitID: e.Descriptor.SplitID,
											docID:   docID,
											ts:      ts,
											hasTs:   true,
											body:    string(raw[pos:end]),
											hasBody: true,
										}
										heap.Fix(&h, 0)
									}
								}
							} else {
								if matcher.MatchPrelowered(raw[pos:end], lower[pos:end], hasHigh, &st) {
									if splitNeedSev {
										sev, ok := sess.SeverityNumber(docID)
										if !ok || sev < minSev {
											pos = end
											continue
										}
									}
									ts, ok := sess.Timestamp(docID)
									if !ok {
										sliceDone = true
										break
									}
									if (hasMinTs && ts < minTs) || (hasMaxTs && ts > maxTs) {
										pos = end
										continue
									}
									cand := recentCandidate{
										splitID: e.Descriptor.SplitID,
										docID:   docID,
										ts:      ts,
										hasTs:   true,
										body:    string(raw[pos:end]),
										hasBody: true,
									}
									if len(h) < limit {
										heap.Push(&h, cand)
									} else if ts > h[0].ts || (ts == h[0].ts && docID < h[0].docID) {
										h[0] = cand
										heap.Fix(&h, 0)
									}
								}
							}
						}
						pos = end
					}
				}
			}
			if err := sess.Err(); err != nil {
				return err
			}
			if len(h) == 0 {
				return nil
			}
			mu.Lock()
			all = append(all, h...)
			mu.Unlock()
			return nil
		}

		wave1 := len(orderedSplits)
		if wave1 > 2 {
			wave1 = 2
		}
		if err := s.splitSet.ForEachSplitParallel(ctx, orderedSplits[:wave1], s.concurrency, runSplit); err != nil {
			return err
		}
		if len(orderedSplits) > wave1 {
			if len(all) >= limit {
				sort.Slice(all, func(i, j int) bool {
					if all[i].ts != all[j].ts {
						return all[i].ts > all[j].ts
					}
					if all[i].splitID != all[j].splitID {
						return all[i].splitID < all[j].splitID
					}
					return all[i].docID < all[j].docID
				})
				all = all[:limit]
				hasGlobalFloor = true
				globalFloorTs = all[limit-1].ts
			}
			var wave2 []*objstore.SplitEntry
			for _, e := range orderedSplits[wave1:] {
				if hasGlobalFloor && e.Descriptor.MaxTimestamp < globalFloorTs {
					continue
				}
				wave2 = append(wave2, e)
			}
			if len(wave2) > 0 {
				if err := s.splitSet.ForEachSplitParallel(ctx, wave2, s.concurrency, runSplit); err != nil {
					return err
				}
			}
		}

		sort.Slice(all, func(i, j int) bool {
			if all[i].ts != all[j].ts {
				return all[i].ts > all[j].ts
			}
			if all[i].splitID != all[j].splitID {
				return all[i].splitID < all[j].splitID
			}
			return all[i].docID < all[j].docID
		})
		if len(all) > limit {
			all = all[:limit]
		}
		rows, err := s.materializeRecentRows(all)
		if err != nil {
			return err
		}
		res.Rows = rows
		return nil
	}

	// Unordered LIMIT: scan splits sequentially, stopping immediately at limit.
	winners := make([]recentCandidate, 0, limit)
	rawBuf := getPooledBytes(&noIdxRawPool, 512<<10)
	defer func() { putPooledBytes(&noIdxRawPool, rawBuf, 4<<20) }()
	lowerBuf := getPooledBytes(&noIdxLowerPool, 512<<10)
	defer func() { putPooledBytes(&noIdxLowerPool, lowerBuf, 4<<20) }()

	for _, e := range splits {
		if len(winners) >= limit {
			break
		}
		sp := s.opened[e.Descriptor.SplitID]
		minDoc, maxDoc, needTsCheck, ok := pruneSplitDocRange(sp.cols, q, hasMinTs, minTs, hasMaxTs, maxTs)
		if !ok {
			continue
		}
		sess := sp.cols.NewQuerySession()
		var st noIndexScanState
		matcher.initState(&st)

		if matcher.matchAll {
			blkRows := sp.cols.blockRows
			for docID := minDoc; docID < maxDoc && len(winners) < limit; docID++ {
				if needTsCheck {
					m := sp.cols.tsBlockMatch(int(docID/blkRows), hasMinTs, minTs, hasMaxTs, maxTs)
					if m < 0 {
						nextDoc := (docID/blkRows + 1) * blkRows
						if nextDoc > docID {
							docID = nextDoc - 1
						}
						continue
					}
					if m == 0 {
						ts, ok := sess.Timestamp(docID)
						if !ok || (hasMinTs && ts < minTs) || (hasMaxTs && ts > maxTs) {
							continue
						}
					}
				}
				if needSev {
					sev, ok := sess.SeverityNumber(docID)
					if !ok || sev < minSev {
						continue
					}
				}
				winners = append(winners, recentCandidate{
					splitID: e.Descriptor.SplitID,
					docID:   docID,
				})
			}
			serr := sess.Err()
			sess.Close()
			if serr != nil {
				return serr
			}
			continue
		}

		blkRows := sp.cols.blockRows
		bodyBlocks := sp.cols.bodyBlocks
		firstBlk := int(minDoc / blkRows)
		lastBlk := int((maxDoc - 1) / blkRows)
		if lastBlk >= len(bodyBlocks) {
			lastBlk = len(bodyBlocks) - 1
		}
		var winBuf []byte
		winFirstBlk, winLastBlk := -1, -1
		var winBaseOff int64
		var scanErr error
		for bi := firstBlk; bi <= lastBlk && len(winners) < limit; bi++ {
			blkStart := uint32(bi) * blkRows
			tsMatch := 1
			if (hasMinTs || hasMaxTs) && len(sp.cols.tsBlocks) > 0 {
				tsMatch = sp.cols.tsBlockMatch(bi, hasMinTs, minTs, hasMaxTs, maxTs)
				if tsMatch < 0 {
					continue
				}
			}
			if bi < winFirstBlk || bi > winLastBlk {
				const maxWinBlks = 16
				const maxWinBytes = 512 << 10
				winFirstBlk = bi
				winBaseOff = int64(bodyBlocks[bi].Offset)
				endOff := winBaseOff + int64(bodyBlocks[bi].Length)
				last := bi
				for nb := bi + 1; nb <= lastBlk && (nb-bi) < maxWinBlks; nb++ {
					nref := bodyBlocks[nb]
					nOff := int64(nref.Offset)
					if nOff != endOff || (nOff+int64(nref.Length)-winBaseOff) > maxWinBytes {
						break
					}
					endOff = nOff + int64(nref.Length)
					last = nb
				}
				winLastBlk = last
				spanLen := int(endOff - winBaseOff)
				if cap(winBuf) < spanLen {
					winBuf = make([]byte, spanLen)
				} else {
					winBuf = winBuf[:spanLen]
				}
				if _, err := sp.cols.ra.ReadAt(winBuf, winBaseOff); err != nil {
					scanErr = err
					break
				}
			}
			ref := bodyBlocks[bi]
			rel := int(int64(ref.Offset) - winBaseOff)
			comp := winBuf[rel : rel+int(ref.Length)]
			var payload []byte
			var err error
			rawBuf, payload, err = decodeBodySplitBlock(rawBuf, ref, comp)
			if err != nil {
				scanErr = err
				break
			}
			var hasHigh bool
			if matcher.asciiFast {
				lowerBuf, hasHigh = toLowerASCIIBlock(lowerBuf, payload)
				if needPrefilter {
					if ok, _ := matcher.blockPrefilter(lowerBuf); !ok {
						continue
					}
				}
			}
			blkCnt := int(blkRows)
			if blkStart+uint32(blkCnt) > sp.cols.rowCount {
				blkCnt = int(sp.cols.rowCount - blkStart)
			}
			pos := 0
			rawLen := len(payload)
			for i := 0; i < blkCnt && len(winners) < limit; i++ {
				var l uint64
				if b := payload[pos]; b < 0x80 {
					l = uint64(b)
					pos++
				} else {
					var n int
					l, n = binary.Uvarint(payload[pos:])
					if n <= 0 {
						scanErr = errors.New("corrupt body varint")
						break
					}
					pos += n
				}
				end := pos + int(l)
				if end > rawLen {
					scanErr = errors.New("corrupt body length")
					break
				}
				docID := blkStart + uint32(i)
				if docID >= minDoc && docID < maxDoc {
					if matcher.MatchPrelowered(payload[pos:end], lowerBuf[pos:end], hasHigh, &st) {
						if needSev {
							sev, ok := sess.SeverityNumber(docID)
							if !ok || sev < minSev {
								pos = end
								continue
							}
						}
						var ts int64
						var hasTs bool
						if needTsCheck && tsMatch == 0 {
							var ok bool
							ts, ok = sess.Timestamp(docID)
							if !ok || (hasMinTs && ts < minTs) || (hasMaxTs && ts > maxTs) {
								pos = end
								continue
							}
							hasTs = true
						}
						winners = append(winners, recentCandidate{
							splitID: e.Descriptor.SplitID,
							docID:   docID,
							ts:      ts,
							hasTs:   hasTs,
							body:    string(payload[pos:end]),
							hasBody: true,
						})
					}
				}
				pos = end
			}
			if scanErr != nil {
				break
			}
		}
		serr := sess.Err()
		sess.Close()
		if scanErr != nil {
			return scanErr
		}
		if serr != nil {
			return serr
		}
	}

	rows, err := s.materializeRecentRows(winners)
	if err != nil {
		return err
	}
	res.Rows = rows
	return nil
}
