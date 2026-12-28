package reader

import (
	"github.com/parquet-tools/parquet-go/format"
	"github.com/parquet-tools/parquet-go/internal/perr"
	"github.com/parquet-tools/parquet-go/internal/schema"
)

// withFileVariants matches each unshredded reader VARIANT group to its file VARIANT group and splices
// the file's subtree, returning the spliced schema and the map from spliced group index to file group index.
func (pr *ParquetReader) withFileVariants(requested *schema.SchemaHandler) (*schema.SchemaHandler, map[int32]int32, error) {
	file := pr.fileSchemaHandler()
	if file == nil || file == requested || len(schema.Variants(requested)) == 0 || len(schema.Variants(file)) == 0 {
		return requested, nil, nil
	}
	groups, err := matchFileVariantGroups(requested, file, pr.caseInsensitive)
	if err != nil || len(groups) == 0 {
		return requested, nil, err
	}
	spliced, bindings := spliceVariants(requested, file, groups)
	return schema.Snapshot(spliced), bindings, nil
}

// variantGroupMatch tracks the file groups that matched one unshredded reader VARIANT group.
type variantGroupMatch struct {
	fileIdx int32
	match   pathMatch
	tied    bool
	hasVar  bool
	varIdx  int32
}

func (m *variantGroupMatch) record(fileIdx int32, rank pathMatch, isVar bool) {
	switch {
	case m.match == matchNone || rank < m.match:
		m.fileIdx, m.match, m.tied = fileIdx, rank, false
	case rank == m.match:
		m.tied = true
	}
	if isVar {
		m.hasVar = true
		if m.varIdx < 0 {
			m.varIdx = fileIdx
		}
	}
}

// matchFileVariantGroups maps each unshredded reader VARIANT group to its matching shredded file VARIANT group.
func matchFileVariantGroups(requested, file *schema.SchemaHandler, caseInsensitive bool) (map[int32]int32, error) {
	unshredded := make(map[int32]bool)
	for _, index := range schema.Variants(requested) {
		if !shreddedLayout(schema.VariantInfo(requested, index)) {
			unshredded[index] = true
		}
	}
	if len(unshredded) == 0 {
		return nil, nil
	}

	resolver := newColumnResolver(requested, func() *schema.SchemaHandler { return file }, caseInsensitive)
	matched := make(map[int32]*variantGroupMatch)
	for fileIdx := int32(1); int(fileIdx) < len(file.SchemaElements); fileIdx++ {
		if schema.IsLeaf(file, fileIdx) {
			continue
		}
		reqIdx, rank := resolver.resolveGroup(schema.ColumnPath(file, fileIdx))
		if rank == matchNone || !unshredded[reqIdx] {
			continue
		}
		gm := matched[reqIdx]
		if gm == nil {
			gm = &variantGroupMatch{match: matchNone, varIdx: -1}
			matched[reqIdx] = gm
		}
		gm.record(fileIdx, rank, schema.VariantInfo(file, fileIdx) != nil)
	}

	groups := make(map[int32]int32)
	for _, reqIdx := range schema.Variants(requested) {
		gm := matched[reqIdx]
		if gm == nil {
			continue
		}
		fileIdx, err := resolveVariantGroupMatch(requested, file, reqIdx, gm)
		if err != nil {
			return nil, err
		}
		if fileIdx >= 0 {
			groups[reqIdx] = fileIdx
		}
	}
	return groups, nil
}

func resolveVariantGroupMatch(requested, file *schema.SchemaHandler, reqIdx int32, gm *variantGroupMatch) (int32, error) {
	if gm.tied {
		if gm.hasVar {
			return -1, perr.Errorf(perr.ErrSchemaMismatch, "VARIANT %s matches several file groups", columnDisplayName(requested, reqIdx))
		}
		return -1, nil
	}
	fileInfo := schema.VariantInfo(file, gm.fileIdx)
	if fileInfo == nil {
		if gm.hasVar {
			return -1, perr.Errorf(perr.ErrSchemaMismatch, "VARIANT %s conflicts with file group %s beside VARIANT %s",
				columnDisplayName(requested, reqIdx), schema.Display(file, gm.fileIdx), schema.Display(file, gm.varIdx))
		}
		return -1, nil
	}
	if !shreddedLayout(fileInfo) {
		return -1, nil
	}
	return gm.fileIdx, nil
}

// spliceVariants copies requested with each VARIANT in groups taking the children of its file group,
// and returns the bindings from each spliced group index to its matched file group index.
func spliceVariants(requested, file *schema.SchemaHandler, groups map[int32]int32) (*schema.SchemaHandler, map[int32]int32) {
	spliced := &schema.SchemaHandler{}
	var splicedInfos []*schema.Tag
	reqInfos := schema.Infos(requested)
	fileInfos := schema.Infos(file)
	bindings := make(map[int32]int32, len(groups))
	for i := 0; i < len(requested.SchemaElements); {
		fileGroup, ok := groups[int32(i)]
		if !ok {
			spliced.SchemaElements = append(spliced.SchemaElements, requested.SchemaElements[i])
			splicedInfos = append(splicedInfos, reqInfos[i])
			i++
			continue
		}
		// The requested group keeps its own names and annotation and takes the file's children.
		bindings[int32(len(spliced.SchemaElements))] = fileGroup
		element := *requested.SchemaElements[i]
		element.NumChildren = file.SchemaElements[fileGroup].NumChildren
		spliced.SchemaElements = append(spliced.SchemaElements, &element)
		splicedInfos = append(splicedInfos, reqInfos[i])
		for j, end := int(fileGroup)+1, subtreeEnd(file.SchemaElements, int(fileGroup)); j < end; j++ {
			child := *file.SchemaElements[j]
			// As in a struct schema, an element carries its internal name.
			child.Name = fileInfos[j].InName
			spliced.SchemaElements = append(spliced.SchemaElements, &child)
			splicedInfos = append(splicedInfos, fileInfos[j])
		}
		i = subtreeEnd(requested.SchemaElements, i)
	}
	schema.SetInfos(spliced, splicedInfos)
	return spliced, bindings
}

// shreddedLayout reports a VARIANT with typed_value columns or without a value column.
func shreddedLayout(info *schema.VariantSchemaInfo) bool {
	return info.IsShredded || info.ValueIdx < 0
}

// subtreeEnd returns the index just past the element at i and all its descendants.
func subtreeEnd(elements []*format.SchemaElement, i int) int {
	for pending := 1; pending > 0 && i < len(elements); i++ {
		pending += int(elements[i].GetNumChildren()) - 1
	}
	return i
}
