package marshal

import (
	"bytes"
	"fmt"

	"github.com/parquet-tools/parquet-go/internal/layout"
	"github.com/parquet-tools/parquet-go/internal/schema"
	"github.com/parquet-tools/parquet-go/internal/types"
)

func (a *variantAssembler) cursorAt(depth int) *cursorFrame {
	for len(a.frames) <= depth {
		n := len(a.leaves)
		a.frames = append(a.frames, cursorFrame{
			pos:   make([]int, n),
			start: make([]int, n),
			stop:  make([]int, n),
		})
	}
	return &a.frames[depth]
}

// assembleTable builds one logical table of types.Variant (nil when absent) aligned to metadata occurrences.
func (a *variantAssembler) assembleTable(begins, ends leafBounds) (*layout.Table, error) {
	meta := a.leaves[a.metaSlot]
	metaFirst, metaLast := begins[meta.ordinal], ends[meta.ordinal]
	n := len(a.leaves)
	frame := a.cursorAt(0)
	limit := make([]int, n)
	for s, lf := range a.leaves {
		frame.pos[s] = begins[lf.ordinal]
		limit[s] = ends[lf.ordinal]
	}

	out := &layout.Table{
		Path:             schema.ColumnPath(a.sh, a.index),
		DefinitionLevels: meta.table.DefinitionLevels[metaFirst:metaLast],
		RepetitionLevels: meta.table.RepetitionLevels[metaFirst:metaLast],
		Values:           make([]any, metaLast-metaFirst),
	}

	for i, rl := range out.RepetitionLevels {
		if err := a.advanceSlots(0, n, rl, a.groupRL, frame.pos, limit, frame.start, frame.stop); err != nil {
			return nil, err
		}
		if out.DefinitionLevels[i] < a.groupDL {
			continue
		}
		metaBytes, err := toByteSlice(meta.table.Values[frame.start[a.metaSlot]], "metadata")
		if err != nil {
			return nil, err
		}
		if len(metaBytes) == 0 {
			metaBytes = types.EncodeVariantMetadata(nil)
		}
		valBytes, _, err := a.assembleValue(&a.root, frame.start, frame.stop, metaBytes, true, 0)
		if err != nil {
			return nil, err
		}
		out.Values[i] = types.Variant{Metadata: metaBytes, Value: valBytes}
	}
	if err := a.finishSlots(0, n, frame.pos, limit); err != nil {
		return nil, err
	}
	return out, nil
}

// advanceSlots steps each leaf in [first, end) over one logical occurrence at repetition level level.
func (a *variantAssembler) advanceSlots(first, end int, rl, level int32, pos, limit, start, stop []int) error {
	for s := first; s < end; s++ {
		lf := a.leaves[s]
		b := pos[s]
		if b >= limit[s] || lf.table.RepetitionLevels[b] != rl {
			return fmt.Errorf("misaligned VARIANT child %s at offset %d", lf.name, b)
		}
		e := b + 1
		if lf.maxRL > level {
			rls := lf.table.RepetitionLevels
			for e < limit[s] && rls[e] > level {
				e++
			}
		}
		start[s], stop[s], pos[s] = b, e, e
	}
	return nil
}

func (a *variantAssembler) finishSlots(first, end int, pos, limit []int) error {
	for s := first; s < end; s++ {
		if pos[s] != limit[s] {
			return fmt.Errorf("misaligned VARIANT child %s after final element", a.leaves[s].name)
		}
	}
	return nil
}

func (a *variantAssembler) assembleValue(node *variantValueNode, start, stop []int, metaBytes []byte, requiredPos bool, depth int) ([]byte, bool, error) {
	var rawValue []byte
	var hasValue bool
	if node.valueSlot >= 0 {
		lf := a.leaves[node.valueSlot]
		idx := start[node.valueSlot]
		if lf.table.DefinitionLevels[idx] == node.valueDL {
			var err error
			rawValue, err = toByteSlice(lf.table.Values[idx], "value")
			if err != nil {
				return nil, false, err
			}
			hasValue = true
		}
	}

	switch node.typedKind {
	case typedPrimitive:
		lf := a.leaves[node.primSlot]
		idx := start[node.primSlot]
		if lf.table.DefinitionLevels[idx] == node.typedDL {
			b, err := node.prim.Encode(lf.table.Values[idx])
			if err != nil {
				return nil, false, err
			}
			return b, true, nil
		}
	case typedObject:
		if a.leaves[node.firstSlot].table.DefinitionLevels[start[node.firstSlot]] >= node.typedDL {
			b, err := a.assembleObject(node, rawValue, hasValue, start, stop, metaBytes, depth)
			if err != nil {
				return nil, false, err
			}
			return b, true, nil
		}
	case typedArray:
		dl := a.leaves[node.firstSlot].table.DefinitionLevels[start[node.firstSlot]]
		if dl >= node.typedDL {
			b, err := a.assembleArray(node, dl, start, stop, metaBytes, depth)
			if err != nil {
				return nil, false, err
			}
			return b, true, nil
		}
	}

	if hasValue {
		// Normalize a present zero-length value to VARIANT null so enclosing arrays and objects stay valid.
		if len(rawValue) == 0 {
			return types.EncodeVariantNull(), true, nil
		}
		return rawValue, true, nil
	}
	if requiredPos {
		return types.EncodeVariantNull(), true, nil
	}
	return nil, false, nil
}

func (a *variantAssembler) assembleObject(node *variantValueNode, rawValue []byte, hasValue bool, start, stop []int, metaBytes []byte, depth int) ([]byte, error) {
	fields := make([]types.VariantField, 0, len(node.fields))
	for i := range node.fields {
		f := &node.fields[i]
		valBytes, present, err := a.assembleValue(&f.node, start, stop, metaBytes, false, depth)
		if err != nil {
			return nil, err
		}
		if present {
			fields = append(fields, types.VariantField{Name: f.name, Value: valBytes})
		}
	}
	var base []byte
	if hasValue {
		base = rawValue
	}
	if len(base) == 0 && len(fields) == 0 {
		return types.EncodeVariantObject(nil, nil), nil
	}
	dict, err := a.parsedDict(metaBytes)
	if err != nil {
		return nil, err
	}
	return types.AssembleVariantObject(dict, base, fields, node.shreddedNames)
}

func (a *variantAssembler) assembleArray(node *variantValueNode, listDL int32, start, stop []int, metaBytes []byte, depth int) ([]byte, error) {
	if listDL == node.typedDL {
		return types.EncodeVariantArray(nil), nil
	}
	first, end := node.firstSlot, node.endSlot
	frame := a.cursorAt(depth + 1)
	copy(frame.pos[first:end], start[first:end])

	anchor := a.leaves[first]
	var elements [][]byte
	for frame.pos[first] < stop[first] {
		rl := anchor.table.RepetitionLevels[frame.pos[first]]
		if err := a.advanceSlots(first, end, rl, node.elemRL, frame.pos, stop, frame.start, frame.stop); err != nil {
			return nil, err
		}
		elemBytes, _, err := a.assembleValue(node.elemNode, frame.start, frame.stop, metaBytes, true, depth+1)
		if err != nil {
			return nil, err
		}
		elements = append(elements, elemBytes)
	}
	if err := a.finishSlots(first, end, frame.pos, stop); err != nil {
		return nil, err
	}
	return types.EncodeVariantArray(elements), nil
}

func (a *variantAssembler) parsedDict(metaBytes []byte) (*types.VariantMetadataDict, error) {
	if a.lastDict != nil && bytes.Equal(a.lastMeta, metaBytes) {
		return a.lastDict, nil
	}
	dict, err := types.ParseVariantMetadata(metaBytes)
	if err != nil {
		return nil, err
	}
	a.lastMeta = metaBytes
	a.lastDict = dict
	return dict, nil
}

func toByteSlice(val any, label string) ([]byte, error) {
	if val == nil {
		return nil, nil
	}
	switch v := val.(type) {
	case []byte:
		return v, nil
	case string:
		return []byte(v), nil
	default:
		return nil, fmt.Errorf("unexpected %s type: %T", label, v)
	}
}
