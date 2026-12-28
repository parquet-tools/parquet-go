package marshal

import (
	"fmt"

	"github.com/parquet-tools/parquet-go/internal/layout"
	"github.com/parquet-tools/parquet-go/internal/schema"
	"github.com/parquet-tools/parquet-go/internal/types"
)

type typedValueKind uint8

const (
	typedNone typedValueKind = iota
	typedPrimitive
	typedObject
	typedArray
)

// variantLeaf binds one physical Parquet leaf inside a VARIANT group to a compact local slot.
type variantLeaf struct {
	ordinal int
	table   *layout.Table
	maxRL   int32
	name    string
}

type variantObjectField struct {
	name string
	node variantValueNode
}

// variantValueNode mirrors one shredded value position: root VARIANT, object field, or list element.
type variantValueNode struct {
	valueSlot int
	valueDL   int32

	typedKind typedValueKind
	typedDL   int32

	// typedPrimitive:
	primSlot int
	prim     types.ShreddedPrimitive

	// typedObject / typedArray share firstSlot as the anchor leaf for presence checks.
	firstSlot int
	endSlot   int

	// typedObject:
	fields        []variantObjectField
	shreddedNames map[string]struct{}

	// typedArray:
	elemRL   int32
	elemNode *variantValueNode
}

type cursorFrame struct {
	pos   []int
	start []int
	stop  []int
}

// variantAssembler turns one VARIANT group's physical leaf tables into one logical Variant table in O(N).
type variantAssembler struct {
	sh       *schema.SchemaHandler
	index    int32
	groupDL  int32
	groupRL  int32
	metaSlot int
	leaves   []variantLeaf
	root     variantValueNode
	frames   []cursorFrame

	lastMeta []byte
	lastDict *types.VariantMetadataDict
}

func leafTable(tables []*layout.Table, leaf int) *layout.Table {
	if leaf < 0 || leaf >= len(tables) {
		return nil
	}
	return tables[leaf]
}

// newVariantAssembler builds a schema-driven assembler for the VARIANT group at index, or nil if unread.
func newVariantAssembler(index int32, info *schema.VariantSchemaInfo, tables []*layout.Table, sh *schema.SchemaHandler) (*variantAssembler, error) {
	if leafTable(tables, schema.LeafOrdinal(sh, info.MetadataIdx)) == nil {
		return nil, nil
	}
	a := &variantAssembler{sh: sh, index: index}
	a.groupDL, a.groupRL = schema.MaxLevels(sh, index)
	a.metaSlot = a.addLeaf(info.MetadataIdx, tables)
	root, err := a.buildValueNode(info.ValueIdx, info.TypedValueIdx, tables)
	if err != nil {
		return nil, err
	}
	a.root = root
	return a, nil
}

func (a *variantAssembler) addLeaf(elemIdx int32, tables []*layout.Table) int {
	ord := schema.LeafOrdinal(a.sh, elemIdx)
	tbl := leafTable(tables, ord)
	if tbl == nil {
		return -1
	}
	_, maxRL := schema.MaxLevels(a.sh, elemIdx)
	slot := len(a.leaves)
	a.leaves = append(a.leaves, variantLeaf{
		ordinal: ord,
		table:   tbl,
		maxRL:   maxRL,
		name:    schema.Display(a.sh, elemIdx),
	})
	return slot
}

func (a *variantAssembler) buildValueNode(valueIdx, typedIdx int32, tables []*layout.Table) (variantValueNode, error) {
	node := variantValueNode{valueSlot: -1, primSlot: -1, firstSlot: -1}
	if valueIdx >= 0 {
		if slot := a.addLeaf(valueIdx, tables); slot >= 0 {
			node.valueSlot = slot
			node.valueDL, _ = schema.MaxLevels(a.sh, valueIdx)
		}
	}
	if typedIdx < 0 {
		return node, nil
	}
	node.typedDL, _ = schema.MaxLevels(a.sh, typedIdx)

	if schema.IsLeaf(a.sh, typedIdx) {
		slot := a.addLeaf(typedIdx, tables)
		if slot < 0 {
			return node, nil
		}
		prim, err := types.NewShreddedPrimitive(a.sh.SchemaElements[typedIdx])
		if err != nil {
			return variantValueNode{}, fmt.Errorf("typed_value column %s: %w", schema.Display(a.sh, typedIdx), err)
		}
		node.typedKind = typedPrimitive
		node.primSlot = slot
		node.prim = prim
		return node, nil
	}

	if schema.IsListAnnotated(a.sh.SchemaElements[typedIdx]) {
		return a.buildArrayNode(node, typedIdx, tables)
	}
	return a.buildObjectNode(node, typedIdx, tables)
}

func (a *variantAssembler) buildObjectNode(node variantValueNode, typedIdx int32, tables []*layout.Table) (variantValueNode, error) {
	firstSlot := len(a.leaves)
	children := schema.Children(a.sh, typedIdx)
	shreddedNames := make(map[string]struct{}, len(children))
	fields := make([]variantObjectField, 0, len(children))
	for _, fieldIdx := range children {
		name := schema.Infos(a.sh)[fieldIdx].ExName
		shreddedNames[name] = struct{}{}
		valIdx, tvIdx := a.findShreddedChildren(fieldIdx)
		fieldNode, err := a.buildValueNode(valIdx, tvIdx, tables)
		if err != nil {
			return variantValueNode{}, err
		}
		fields = append(fields, variantObjectField{name: name, node: fieldNode})
	}
	if len(a.leaves) == firstSlot {
		return node, nil
	}
	node.typedKind = typedObject
	node.firstSlot = firstSlot
	node.endSlot = len(a.leaves)
	node.fields = fields
	node.shreddedNames = shreddedNames
	return node, nil
}

func (a *variantAssembler) buildArrayNode(node variantValueNode, typedIdx int32, tables []*layout.Table) (variantValueNode, error) {
	elemIdx, ok := schema.ListElement(a.sh, typedIdx)
	var elemRL int32
	if ok {
		_, elemRL = schema.MaxLevels(a.sh, schema.Parent(a.sh, elemIdx))
	} else if elemIdx, ok = schema.LegacyListElement(a.sh, typedIdx); ok {
		_, elemRL = schema.MaxLevels(a.sh, elemIdx)
	} else {
		return node, nil
	}
	firstSlot := len(a.leaves)
	valIdx, tvIdx := a.findShreddedChildren(elemIdx)
	elemNode, err := a.buildValueNode(valIdx, tvIdx, tables)
	if err != nil {
		return variantValueNode{}, err
	}
	if len(a.leaves) == firstSlot {
		return node, nil
	}
	node.typedKind = typedArray
	node.firstSlot = firstSlot
	node.endSlot = len(a.leaves)
	node.elemRL = elemRL
	node.elemNode = &elemNode
	return node, nil
}

// findShreddedChildren locates exact lowercase value and typed_value children of an object field or list element.
func (a *variantAssembler) findShreddedChildren(groupIdx int32) (int32, int32) {
	valueIdx, typedIdx := int32(-1), int32(-1)
	for _, childIdx := range schema.Children(a.sh, groupIdx) {
		switch schema.Infos(a.sh)[childIdx].ExName {
		case "value":
			if schema.IsLeaf(a.sh, childIdx) {
				valueIdx = childIdx
			}
		case "typed_value":
			typedIdx = childIdx
		}
	}
	return valueIdx, typedIdx
}
