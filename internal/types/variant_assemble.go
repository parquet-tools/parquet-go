package types

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
)

// VariantField pairs an object field's name with its already-encoded VARIANT value bytes.
type VariantField struct {
	Name  string
	Value []byte
}

// VariantMetadataDict is a parsed VARIANT metadata dictionary for byte-preserving assembly.
type VariantMetadataDict struct {
	dictionary []string
	sorted     bool
	nameToID   map[string]uint32
}

// ParseVariantMetadata decodes VARIANT metadata bytes into a lookup dictionary.
func ParseVariantMetadata(data []byte) (*VariantMetadataDict, error) {
	meta, err := decodeVariantMetadata(data)
	if err != nil {
		return nil, err
	}
	return &VariantMetadataDict{
		dictionary: meta.dictionary,
		sorted:     meta.sorted,
	}, nil
}

// fieldID returns the dictionary ID for name, or false if name is absent.
func (d *VariantMetadataDict) fieldID(name string) (uint32, bool) {
	if d.sorted {
		if idx, found := slices.BinarySearch(d.dictionary, name); found {
			return uint32(idx), true
		}
	}
	if d.nameToID == nil {
		d.nameToID = make(map[string]uint32, len(d.dictionary))
		for i, s := range d.dictionary {
			// Keep the first ID when an unsorted dictionary repeats a string.
			if _, exists := d.nameToID[s]; !exists {
				d.nameToID[s] = uint32(i)
			}
		}
	}
	id, ok := d.nameToID[name]
	return id, ok
}

type rawObjectField struct {
	name  string
	id    uint32
	value []byte
}

// AssembleVariantObject merges shredded fields and an optional base object directly in VARIANT bytes.
func AssembleVariantObject(dict *VariantMetadataDict, base []byte, fields []VariantField, shreddedNames map[string]struct{}) ([]byte, error) {
	if dict == nil {
		return nil, fmt.Errorf("variant metadata dictionary is nil")
	}
	var baseFields []rawObjectField
	// Treat an empty or VARIANT-null base as absent; reject any other non-object base.
	if len(base) > 0 && (len(base) != 1 || base[0] != 0x00) {
		if base[0]&0x03 != variantBasicTypeObject {
			return nil, fmt.Errorf("base VARIANT value is not an object")
		}
		var err error
		baseFields, err = extractRawObjectFields(base, dict)
		if err != nil {
			return nil, fmt.Errorf("parse base VARIANT object: %w", err)
		}
	}
	if len(baseFields) == 0 && len(fields) == 0 {
		return EncodeVariantObject(nil, nil), nil
	}

	var shadowed map[string]struct{}
	if len(baseFields) > 0 {
		// Drop any base field shadowed by a shredded schema column, even when absent in this row.
		shadowed = shadowedFieldSet(shreddedNames, fields)
	}

	combined := make([]rawObjectField, 0, len(baseFields)+len(fields))
	for _, bf := range baseFields {
		if _, drop := shadowed[bf.name]; drop {
			continue
		}
		combined = append(combined, bf)
	}
	for _, sf := range fields {
		if len(sf.Value) == 0 {
			return nil, fmt.Errorf("shredded field %q has empty VARIANT value", sf.Name)
		}
		id, ok := dict.fieldID(sf.Name)
		if !ok {
			return nil, fmt.Errorf("field %q not found in metadata dictionary", sf.Name)
		}
		combined = append(combined, rawObjectField{name: sf.Name, id: id, value: sf.Value})
	}
	if len(combined) == 0 {
		return EncodeVariantObject(nil, nil), nil
	}

	// Spec requires object field IDs ordered by UTF-8 field name, with no duplicates.
	slices.SortStableFunc(combined, func(a, b rawObjectField) int {
		return cmp.Compare(a.name, b.name)
	})
	for i := 1; i < len(combined); i++ {
		if combined[i].name == combined[i-1].name {
			return nil, fmt.Errorf("duplicate object field %q", combined[i].name)
		}
	}

	fieldIDs := make([]uint32, len(combined))
	values := make([][]byte, len(combined))
	for i, f := range combined {
		fieldIDs[i] = f.id
		values[i] = f.value
	}
	return EncodeVariantObject(fieldIDs, values), nil
}

// shadowedFieldSet returns the union of shreddedNames and fields' names without mutating shreddedNames.
func shadowedFieldSet(shreddedNames map[string]struct{}, fields []VariantField) map[string]struct{} {
	shadowed := shreddedNames
	cloned := false
	for _, sf := range fields {
		if _, ok := shadowed[sf.Name]; ok {
			continue
		}
		if !cloned {
			merged := make(map[string]struct{}, len(shreddedNames)+len(fields))
			maps.Copy(merged, shreddedNames)
			shadowed = merged
			cloned = true
		}
		shadowed[sf.Name] = struct{}{}
	}
	return shadowed
}

// extractRawObjectFields slices out each field's raw encoded bytes from a VARIANT object.
func extractRawObjectFields(data []byte, dict *VariantMetadataDict) ([]rawObjectField, error) {
	valueHeader := data[0] >> 2
	fieldIDSize := int((valueHeader>>2)&0x03) + 1
	fieldOffsetSize := int(valueHeader&0x03) + 1

	fields, err := extractRawObjectSized(data, valueHeader, fieldIDSize, fieldOffsetSize, dict)
	if err != nil && fieldIDSize != fieldOffsetSize {
		// Mirror decodeObjectValue's v3.8.3 swapped-width fallback.
		if legacyFields, legacyErr := extractRawObjectSized(data, valueHeader, fieldOffsetSize, fieldIDSize, dict); legacyErr == nil {
			return legacyFields, nil
		}
	}
	return fields, err
}

func extractRawObjectSized(data []byte, valueHeader uint8, fieldIDSize, fieldOffsetSize int, dict *VariantMetadataDict) ([]rawObjectField, error) {
	layout, err := parseObjectLayout(data, 0, valueHeader, fieldIDSize, fieldOffsetSize)
	if err != nil {
		return nil, err
	}
	if layout.empty {
		return nil, nil
	}

	fields := make([]rawObjectField, len(layout.fieldIDs))
	for i, rawID := range layout.fieldIDs {
		if rawID >= uint64(len(dict.dictionary)) {
			return nil, fmt.Errorf("field ID %d exceeds dictionary size %d", rawID, len(dict.dictionary))
		}
		start, end := layout.valueRange(i)
		fields[i] = rawObjectField{
			name:  dict.dictionary[rawID],
			id:    uint32(rawID),
			value: data[start:end],
		}
	}
	return fields, nil
}
