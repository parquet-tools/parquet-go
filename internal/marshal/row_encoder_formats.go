package marshal

import (
	"fmt"
	"reflect"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/parquet-tools/parquet-go/internal/schema"
	"github.com/parquet-tools/parquet-go/internal/types"
)

// AppendCSV converts one CSV row ([]any) into the column buffers, rolling back completely on error.
func (re *RowEncoder) AppendCSV(row []any) error {
	if len(row) != len(re.tables) {
		return fmt.Errorf("CSV row field count: got %d, want %d", len(row), len(re.tables))
	}
	prevBytes := re.saveMarks()
	for i, tbl := range re.tables {
		cn := re.leafNodes[i]
		v := row[i]
		if cn.isUnknown {
			if v != nil {
				re.rollback(prevBytes)
				return unknownColumnError(re.sh, cn.idx)
			}
			re.appendLeaf(i, nil, 0, 0, 0)
			continue
		}
		if v == nil {
			if tbl.RepetitionType == format.FieldRepetitionType_REQUIRED && tbl.MaxDefinitionLevel == 0 {
				re.rollback(prevBytes)
				return fmt.Errorf("column [%s]: nil value encountered for REQUIRED field", cn.exPath)
			}
			re.appendLeaf(i, nil, 0, 0, 0)
			continue
		}
		pv, err := convertCSVValue(v, cn)
		if err != nil {
			re.rollback(prevBytes)
			return err
		}
		re.appendLeaf(i, pv, tbl.MaxDefinitionLevel, 0, physicalValueSize(pv))
	}
	return re.finishRow(prevBytes)
}

func convertCSVValue(v any, cn *compiledNode) (any, error) {
	if err := schema.ValidateIntegerKind(reflect.ValueOf(v).Kind()); err != nil {
		return nil, fmt.Errorf("column [%s]: %w", cn.exPath, err)
	}
	if cn.elem.Type == nil {
		return v, nil
	}
	switch *cn.elem.Type {
	case format.Type_BOOLEAN:
		if b, ok := v.(bool); ok {
			return b, nil
		}
	case format.Type_INT32:
		if x, ok := v.(int32); ok && cn.plainDirectInt {
			return x, nil
		}
	case format.Type_INT64:
		if x, ok := v.(int64); ok && cn.plainDirectInt {
			return x, nil
		}
	case format.Type_FLOAT:
		if x, ok := v.(float32); ok {
			return x, nil
		}
	case format.Type_DOUBLE:
		if x, ok := v.(float64); ok {
			return x, nil
		}
	case format.Type_BYTE_ARRAY, format.Type_FIXED_LEN_BYTE_ARRAY, format.Type_INT96:
		switch x := v.(type) {
		case string:
			if cn.fixedWidth > 0 && len(x) != cn.fixedWidth {
				return nil, fmt.Errorf("column [%s]: %s value of length %d does not match column length %d", cn.exPath, cn.elem.GetType(), len(x), cn.fixedWidth)
			}
			return x, nil
		case []byte:
			s := string(x)
			if cn.fixedWidth > 0 && len(s) != cn.fixedWidth {
				return nil, fmt.Errorf("column [%s]: %s value of length %d does not match column length %d", cn.exPath, cn.elem.GetType(), len(s), cn.fixedWidth)
			}
			return s, nil
		}
	}
	pv, err := types.WriterValue(v, cn.elem.Type, cn.elem.ConvertedType, cn.elem.LogicalType)
	if err != nil {
		return nil, fmt.Errorf("convert value for %s: %w", cn.exPath, err)
	}
	if cn.fixedWidth > 0 {
		if s, ok := pv.(string); ok && len(s) != cn.fixedWidth {
			return nil, fmt.Errorf("column [%s]: %s value of length %d does not match column length %d", cn.exPath, cn.elem.GetType(), len(s), cn.fixedWidth)
		}
	}
	return pv, nil
}
