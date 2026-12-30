package marshal

import (
	"fmt"
	"reflect"
	"sync/atomic"

	"github.com/parquet-tools/parquet-go/internal/layout"
	"github.com/parquet-tools/parquet-go/internal/types"
)

var nextJSONRowOwnerID atomic.Uint64

// JSONRow is an immutable, decoded JSON row ready for JSONWriter.Write.
type JSONRow struct {
	ownerID       uint64
	values        []any
	levels        []int32 // DefinitionLevels followed by RepetitionLevels
	offsets       []int32 // nil when every leaf holds one value (flat row)
	bufferedBytes int64
}

type jsonDecodeScratch struct {
	decoder jsonRowDecoder
	nodeBuf *nodePool
	stack   []*jsonNode
	tables  []*layout.Table
}

type jsonEncodeTarget struct {
	tables  []*layout.Table
	marks   []int // nil means index 0 per leaf
	decoder *jsonRowDecoder
	nodeBuf *nodePool
	stack   []*jsonNode
}

func newJSONDecodeScratch(numLeaves int) *jsonDecodeScratch {
	tables := make([]*layout.Table, numLeaves)
	for i := range tables {
		tables[i] = new(layout.Table)
	}
	return &jsonDecodeScratch{
		nodeBuf: newNodePool(16),
		tables:  tables,
	}
}

func (s *jsonDecodeScratch) reset() {
	s.nodeBuf.reset()
	s.stack = s.stack[:0]
	for _, tbl := range s.tables {
		clear(tbl.Values)
		tbl.Values = tbl.Values[:0]
		tbl.DefinitionLevels = tbl.DefinitionLevels[:0]
		tbl.RepetitionLevels = tbl.RepetitionLevels[:0]
	}
}

// encodeJSONInto decodes, validates, and converts one JSON row into dst.tables.
func (re *RowEncoder) encodeJSONInto(src any, dst *jsonEncodeTarget, opts []types.ValueOption) (int64, error) {
	dst.decoder.enforceUTF8 = types.NewValueConfig(opts...).EnforceUTF8
	ui, err := dst.decoder.decode(src)
	if err != nil {
		return 0, fmt.Errorf("decode JSON row: %w", err)
	}

	node := dst.nodeBuf.get()
	node.Val = reflect.ValueOf(ui)
	node.Index = 0
	node.DL = 0
	node.RL = 0
	if dst.stack, err = dst.decoder.processJSONSubtree(node, dst.tables, re.sh, dst.nodeBuf, dst.stack, opts); err != nil {
		return 0, fmt.Errorf("process JSON node: %w", err)
	}

	var addedBytes int64
	for i, tbl := range dst.tables {
		cn := re.leafNodes[i]
		start := 0
		if dst.marks != nil {
			start = dst.marks[i]
		}
		for j := start; j < len(tbl.Values); j++ {
			v := tbl.Values[j]
			if v == nil {
				if cn.isRequired && tbl.DefinitionLevels[j] == cn.maxDL {
					return 0, fmt.Errorf("column [%s]: nil value encountered for REQUIRED field", cn.exPath)
				}
				addedBytes += levelPairOverhead
				continue
			}
			if cn.fixedWidth > 0 {
				if s, ok := v.(string); ok && len(s) != cn.fixedWidth {
					return 0, fmt.Errorf("column [%s]: %s value of length %d does not match column length %d", cn.exPath, cn.elem.GetType(), len(s), cn.fixedWidth)
				}
			}
			addedBytes += physicalValueSize(v) + levelPairOverhead
		}
	}
	if len(dst.tables) == 0 {
		addedBytes++
	}
	return addedBytes, nil
}

// AppendJSON decodes and converts one JSON row into the column buffers, rolling back completely on error.
func (re *RowEncoder) AppendJSON(src any, opts ...types.ValueOption) error {
	if src == nil {
		return fmt.Errorf("cannot write nil row")
	}
	prevBytes := re.saveMarks()
	if re.jsonNodeBuf == nil {
		re.jsonNodeBuf = newNodePool(16)
	}
	// The reusable nodes must release this row, including on conversion errors.
	defer re.jsonNodeBuf.reset()

	target := jsonEncodeTarget{
		tables:  re.tables,
		marks:   re.marks,
		decoder: re.jsonDecoderFor(src),
		nodeBuf: re.jsonNodeBuf,
		stack:   re.jsonStack[:0],
	}
	addedBytes, err := re.encodeJSONInto(src, &target, opts)
	re.jsonStack = target.stack
	if err != nil {
		re.rollback(prevBytes)
		return err
	}
	re.bufferedBytes += addedBytes
	re.numRows++
	return nil
}

// DecodeJSON parses and validates one JSON row into an immutable JSONRow; it is safe for concurrent calls.
func (re *RowEncoder) DecodeJSON(src any, opts ...types.ValueOption) (*JSONRow, error) {
	if src == nil {
		return nil, fmt.Errorf("cannot write nil row")
	}
	var scratch *jsonDecodeScratch
	if jsonInputSize(src) <= jsonReuseLimit {
		scratch = re.jsonPool.Get().(*jsonDecodeScratch)
		defer func() {
			scratch.reset()
			re.jsonPool.Put(scratch)
		}()
	} else {
		scratch = newJSONDecodeScratch(len(re.leafNodes))
		defer scratch.reset()
	}

	target := jsonEncodeTarget{
		tables:  scratch.tables,
		decoder: &scratch.decoder,
		nodeBuf: scratch.nodeBuf,
		stack:   scratch.stack,
	}
	addedBytes, err := re.encodeJSONInto(src, &target, opts)
	scratch.stack = target.stack
	if err != nil {
		return nil, err
	}
	return packJSONRow(re.jsonOwnerID, scratch.tables, addedBytes), nil
}

func packJSONRow(ownerID uint64, tables []*layout.Table, bufferedBytes int64) *JSONRow {
	row := &JSONRow{
		ownerID:       ownerID,
		bufferedBytes: bufferedBytes,
	}
	if len(tables) == 0 {
		return row
	}
	total := 0
	flat := true
	for _, tbl := range tables {
		n := len(tbl.Values)
		total += n
		if n != 1 {
			flat = false
		}
	}
	if total > 0 {
		row.values = make([]any, total)
		row.levels = make([]int32, 2*total)
	}
	dls, rls := row.levels[:total], row.levels[total:]
	if flat {
		for i, tbl := range tables {
			row.values[i] = tbl.Values[0]
			dls[i] = tbl.DefinitionLevels[0]
			rls[i] = tbl.RepetitionLevels[0]
		}
		return row
	}
	row.offsets = make([]int32, len(tables)+1)
	pos := 0
	for i, tbl := range tables {
		n := len(tbl.Values)
		copy(row.values[pos:pos+n], tbl.Values)
		copy(dls[pos:pos+n], tbl.DefinitionLevels)
		copy(rls[pos:pos+n], tbl.RepetitionLevels)
		pos += n
		row.offsets[i+1] = int32(pos)
	}
	return row
}

// AppendDecodedJSON appends a previously decoded JSONRow into the column buffers.
func (re *RowEncoder) AppendDecodedJSON(row *JSONRow) error {
	if row == nil {
		return fmt.Errorf("cannot write nil row")
	}
	if row.ownerID != re.jsonOwnerID {
		return fmt.Errorf("decoded JSON row does not belong to this writer")
	}
	total := len(row.values)
	dls, rls := row.levels[:total], row.levels[total:]
	if row.offsets == nil {
		for i, tbl := range re.tables {
			tbl.Values = append(tbl.Values, row.values[i])
			tbl.DefinitionLevels = append(tbl.DefinitionLevels, dls[i])
			tbl.RepetitionLevels = append(tbl.RepetitionLevels, rls[i])
		}
	} else {
		for i, tbl := range re.tables {
			start, end := row.offsets[i], row.offsets[i+1]
			tbl.Values = append(tbl.Values, row.values[start:end]...)
			tbl.DefinitionLevels = append(tbl.DefinitionLevels, dls[start:end]...)
			tbl.RepetitionLevels = append(tbl.RepetitionLevels, rls[start:end]...)
		}
	}
	re.bufferedBytes += row.bufferedBytes
	re.numRows++
	return nil
}

func jsonInputSize(src any) int {
	switch v := src.(type) {
	case string:
		return len(v)
	case []byte:
		return len(v)
	default:
		return 0
	}
}

// jsonDecoderFor returns the kept decoder, or a new one for a row too large to keep what it grows.
func (re *RowEncoder) jsonDecoderFor(src any) *jsonRowDecoder {
	// A larger row costs far more to decode than a new decoder, and its buffers and MAP key names would outlive it.
	if jsonInputSize(src) > jsonReuseLimit {
		return new(jsonRowDecoder)
	}
	return &re.jsonDecoder
}
