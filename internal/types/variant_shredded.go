package types

import (
	"encoding/binary"
	"fmt"
	"math"
	"reflect"

	"github.com/parquet-tools/parquet/format"
)

// ShreddedPrimitive turns the values of one typed_value column into the VARIANT primitive the shredding spec gives its type.
type ShreddedPrimitive struct {
	primitive uint8 // a variantPrimitive* constant
	scale     uint8 // the DECIMAL scale
}

// NewShreddedPrimitive returns the converter for the typed_value column se, or an error if the spec does not allow its type.
func NewShreddedPrimitive(se *format.SchemaElement) (ShreddedPrimitive, error) {
	if se == nil || se.Type == nil {
		return ShreddedPrimitive{}, fmt.Errorf("a typed_value without a physical type is not a type a shredded VARIANT can use")
	}
	lt := shreddedLogicalType(se)
	if p, ok := shreddedPrimitive(se, lt); ok {
		return p, nil
	}
	return ShreddedPrimitive{}, fmt.Errorf("%s is not a type a shredded VARIANT can use", describeShreddedType(se, lt))
}

// shreddedPrimitive maps a physical and logical type to its entry in the spec's table of shredded value types.
func shreddedPrimitive(se *format.SchemaElement, lt *format.LogicalType) (ShreddedPrimitive, bool) {
	if lt != nil && lt.DECIMAL != nil {
		return shreddedDecimal(se.GetType(), lt.DECIMAL)
	}
	signed := func(width int8) bool {
		return lt != nil && lt.INTEGER != nil && lt.INTEGER.IsSigned && lt.INTEGER.BitWidth == width
	}
	switch se.GetType() {
	case format.Type_BOOLEAN:
		return ShreddedPrimitive{primitive: variantPrimitiveTrue}, lt == nil
	case format.Type_FLOAT:
		return ShreddedPrimitive{primitive: variantPrimitiveFloat}, lt == nil
	case format.Type_DOUBLE:
		return ShreddedPrimitive{primitive: variantPrimitiveDouble}, lt == nil
	case format.Type_INT32:
		switch {
		case lt == nil || signed(32):
			return ShreddedPrimitive{primitive: variantPrimitiveInt32}, true
		case signed(8):
			return ShreddedPrimitive{primitive: variantPrimitiveInt8}, true
		case signed(16):
			return ShreddedPrimitive{primitive: variantPrimitiveInt16}, true
		case lt.DATE != nil:
			return ShreddedPrimitive{primitive: variantPrimitiveDate}, true
		}
	case format.Type_INT64:
		switch {
		case lt == nil || signed(64):
			return ShreddedPrimitive{primitive: variantPrimitiveInt64}, true
		case lt.TIME != nil && !lt.TIME.IsAdjustedToUTC && lt.TIME.Unit != nil && lt.TIME.Unit.IsSetMICROS():
			return ShreddedPrimitive{primitive: variantPrimitiveTimeNTZ}, true
		case lt.TIMESTAMP != nil:
			return shreddedTimestamp(lt.TIMESTAMP)
		}
	case format.Type_BYTE_ARRAY:
		switch {
		case lt == nil:
			return ShreddedPrimitive{primitive: variantPrimitiveBinary}, true
		case lt.STRING != nil:
			return ShreddedPrimitive{primitive: variantPrimitiveString}, true
		}
	case format.Type_FIXED_LEN_BYTE_ARRAY:
		return ShreddedPrimitive{primitive: variantPrimitiveUUID}, lt != nil && lt.UUID != nil && se.GetTypeLength() == 16
	}
	return ShreddedPrimitive{}, false
}

// shreddedDecimal also bounds the precision by what the physical type and its VARIANT decimal can hold.
func shreddedDecimal(t format.Type, d *format.DecimalType) (ShreddedPrimitive, bool) {
	p := ShreddedPrimitive{scale: uint8(d.Scale)}
	var maxPrecision int32
	switch t {
	case format.Type_INT32:
		p.primitive, maxPrecision = variantPrimitiveDecimal4, 9
	case format.Type_INT64:
		p.primitive, maxPrecision = variantPrimitiveDecimal8, 18
	case format.Type_BYTE_ARRAY, format.Type_FIXED_LEN_BYTE_ARRAY:
		p.primitive, maxPrecision = variantPrimitiveDecimal16, 38
	default:
		return p, false
	}
	return p, d.Precision >= 1 && d.Precision <= maxPrecision && d.Scale >= 0 && d.Scale <= d.Precision
}

func shreddedTimestamp(ts *format.TimestampType) (ShreddedPrimitive, bool) {
	if ts.Unit == nil {
		return ShreddedPrimitive{}, false
	}
	switch {
	case ts.Unit.IsSetMICROS() && ts.IsAdjustedToUTC:
		return ShreddedPrimitive{primitive: variantPrimitiveTimestampMicro}, true
	case ts.Unit.IsSetMICROS():
		return ShreddedPrimitive{primitive: variantPrimitiveTimestampNTZMicro}, true
	case ts.Unit.IsSetNANOS() && ts.IsAdjustedToUTC:
		return ShreddedPrimitive{primitive: variantPrimitiveTimestampNano}, true
	case ts.Unit.IsSetNANOS():
		return ShreddedPrimitive{primitive: variantPrimitiveTimestampNTZNano}, true
	}
	return ShreddedPrimitive{}, false
}

// shreddedLogicalType returns se's logical type, or the one its converted type stands for when it has none.
func shreddedLogicalType(se *format.SchemaElement) *format.LogicalType {
	if se.LogicalType != nil || se.ConvertedType == nil {
		return se.LogicalType
	}
	// A converted type without a counterpart in the spec's table leaves the type empty, so it is refused.
	lt := format.NewLogicalType()
	switch c := se.GetConvertedType(); c {
	case format.ConvertedType_INT_8, format.ConvertedType_INT_16, format.ConvertedType_INT_32, format.ConvertedType_INT_64:
		lt.INTEGER = &format.IntType{BitWidth: int8(8 << (c - format.ConvertedType_INT_8)), IsSigned: true}
	case format.ConvertedType_DECIMAL:
		lt.DECIMAL = &format.DecimalType{Scale: se.GetScale(), Precision: se.GetPrecision()}
	case format.ConvertedType_DATE:
		lt.DATE = format.NewDateType()
	case format.ConvertedType_TIMESTAMP_MICROS:
		// The converted timestamps stand for UTC-adjusted values.
		lt.TIMESTAMP = &format.TimestampType{IsAdjustedToUTC: true, Unit: &format.TimeUnit{MICROS: format.NewMicroSeconds()}}
	case format.ConvertedType_UTF8:
		lt.STRING = format.NewStringType()
	}
	return lt
}

// describeShreddedType names a typed_value column's type for an error.
func describeShreddedType(se *format.SchemaElement, lt *format.LogicalType) string {
	physical := se.GetType().String()
	if se.GetType() == format.Type_FIXED_LEN_BYTE_ARRAY {
		physical = fmt.Sprintf("%s(%d)", physical, se.GetTypeLength())
	}
	if se.LogicalType == nil && se.ConvertedType != nil {
		return physical + " " + se.GetConvertedType().String()
	}
	if lt != nil {
		v := reflect.ValueOf(lt).Elem()
		for i := range v.NumField() {
			if f := v.Field(i); f.Kind() == reflect.Pointer && !f.IsNil() {
				return fmt.Sprintf("%s %v", physical, f.Interface())
			}
		}
	}
	return physical
}

// Value returns the VARIANT for one physical value: a Go value the encoder maps to it, or the encoded primitive itself.
func (p ShreddedPrimitive) Value(val any) (any, error) {
	if val == nil {
		return nil, nil
	}
	switch p.primitive {
	case variantPrimitiveInt8, variantPrimitiveInt16:
		v, err := p.narrowInt(val)
		if err != nil {
			return nil, err
		}
		if p.primitive == variantPrimitiveInt8 {
			return int8(v), nil
		}
		return int16(v), nil
	case variantPrimitiveBinary:
		return physicalBytes(val, -1)
	case variantPrimitiveDate, variantPrimitiveDecimal4, variantPrimitiveDecimal8, variantPrimitiveDecimal16,
		variantPrimitiveTimeNTZ, variantPrimitiveTimestampMicro, variantPrimitiveTimestampNTZMicro,
		variantPrimitiveTimestampNano, variantPrimitiveTimestampNTZNano, variantPrimitiveUUID:
		b, err := p.Encode(val)
		if err != nil {
			return nil, err
		}
		return Variant{Value: b}, nil
	}
	return val, nil
}

// Encode turns one physical value into encoded VARIANT value bytes, returning nil for nil.
func (p ShreddedPrimitive) Encode(val any) ([]byte, error) {
	if val == nil {
		return nil, nil
	}
	switch p.primitive {
	case variantPrimitiveTrue:
		v, ok := val.(bool)
		if !ok {
			return nil, fmt.Errorf("typed_value %T is not a BOOLEAN", val)
		}
		return EncodeVariantBool(v), nil
	case variantPrimitiveInt8:
		v, err := p.narrowInt(val)
		if err != nil {
			return nil, err
		}
		return EncodeVariantInt8(int8(v)), nil
	case variantPrimitiveInt16:
		v, err := p.narrowInt(val)
		if err != nil {
			return nil, err
		}
		return EncodeVariantInt16(int16(v)), nil
	case variantPrimitiveInt32:
		v, ok := val.(int32)
		if !ok {
			return nil, fmt.Errorf("typed_value %T is not an INT32", val)
		}
		return EncodeVariantInt32(v), nil
	case variantPrimitiveInt64:
		v, ok := val.(int64)
		if !ok {
			return nil, fmt.Errorf("typed_value %T is not an INT64", val)
		}
		return EncodeVariantInt64(v), nil
	case variantPrimitiveFloat:
		v, ok := val.(float32)
		if !ok {
			return nil, fmt.Errorf("typed_value %T is not a FLOAT", val)
		}
		return EncodeVariantFloat(v), nil
	case variantPrimitiveDouble:
		v, ok := val.(float64)
		if !ok {
			return nil, fmt.Errorf("typed_value %T is not a DOUBLE", val)
		}
		return EncodeVariantDouble(v), nil
	case variantPrimitiveString:
		return p.encodeString(val)
	case variantPrimitiveBinary:
		b, err := physicalBytes(val, -1)
		if err != nil {
			return nil, err
		}
		return append(binary.LittleEndian.AppendUint32(p.header(4+len(b)), uint32(len(b))), b...), nil
	case variantPrimitiveDate:
		v, ok := val.(int32)
		if !ok {
			return nil, fmt.Errorf("typed_value %T is not a DATE", val)
		}
		return binary.LittleEndian.AppendUint32(p.header(4), uint32(v)), nil
	case variantPrimitiveDecimal4:
		v, ok := val.(int32)
		if !ok {
			return nil, fmt.Errorf("typed_value %T is not a DECIMAL on INT32", val)
		}
		return binary.LittleEndian.AppendUint32(append(p.header(5), p.scale), uint32(v)), nil
	case variantPrimitiveDecimal8:
		v, ok := val.(int64)
		if !ok {
			return nil, fmt.Errorf("typed_value %T is not a DECIMAL on INT64", val)
		}
		return binary.LittleEndian.AppendUint64(append(p.header(9), p.scale), uint64(v)), nil
	case variantPrimitiveDecimal16:
		return p.decimal16(val)
	case variantPrimitiveTimeNTZ, variantPrimitiveTimestampMicro, variantPrimitiveTimestampNTZMicro,
		variantPrimitiveTimestampNano, variantPrimitiveTimestampNTZNano:
		v, ok := val.(int64)
		if !ok {
			return nil, fmt.Errorf("typed_value %T is not a TIME or TIMESTAMP", val)
		}
		return binary.LittleEndian.AppendUint64(p.header(8), uint64(v)), nil
	case variantPrimitiveUUID:
		b, err := physicalBytes(val, 16)
		if err != nil {
			return nil, err
		}
		return append(p.header(len(b)), b...), nil
	}
	return nil, fmt.Errorf("unknown shredded VARIANT primitive %d", p.primitive)
}

func (p ShreddedPrimitive) narrowInt(val any) (int32, error) {
	v, ok := val.(int32)
	bits := 8 << (p.primitive - variantPrimitiveInt8)
	if !ok || int64(v) < -1<<(bits-1) || int64(v) >= 1<<(bits-1) {
		return 0, fmt.Errorf("typed_value %v is not an INT(%d)", val, bits)
	}
	return v, nil
}

func (p ShreddedPrimitive) encodeString(val any) ([]byte, error) {
	switch v := val.(type) {
	case string:
		return EncodeVariantString(v), nil
	case []byte:
		if len(v) < 64 {
			buf := make([]byte, 1+len(v))
			buf[0] = byte(variantBasicTypeShortString | (len(v) << 2))
			copy(buf[1:], v)
			return buf, nil
		}
		return append(binary.LittleEndian.AppendUint32(p.header(4+len(v)), uint32(len(v))), v...), nil
	default:
		return nil, fmt.Errorf("typed_value %T is not a STRING", val)
	}
}

// decimal16 widens a big-endian two's-complement DECIMAL to the 16 little-endian bytes a decimal16 holds.
func (p ShreddedPrimitive) decimal16(val any) ([]byte, error) {
	b, err := physicalBytes(val, -1)
	if err != nil {
		return nil, err
	}
	// A wider column pads with sign bytes, which the 16 bytes of a decimal16 can drop.
	for len(b) > 16 && (b[0] == 0 && b[1]&0x80 == 0 || b[0] == math.MaxUint8 && b[1]&0x80 != 0) {
		b = b[1:]
	}
	if len(b) > 16 {
		return nil, fmt.Errorf("typed_value DECIMAL of %d bytes does not fit a decimal16", len(b))
	}
	value := append(p.header(17), p.scale)[:18]
	payload := value[2:]
	if len(b) > 0 && b[0]&0x80 != 0 {
		for i := len(b); i < len(payload); i++ {
			payload[i] = math.MaxUint8
		}
	}
	for i, c := range b {
		payload[len(b)-1-i] = c
	}
	return value, nil
}

// physicalBytes returns a byte-backed value's bytes, which must number n unless n is negative.
func physicalBytes(val any, n int) ([]byte, error) {
	var b []byte
	switch v := val.(type) {
	case string:
		b = []byte(v)
	case []byte:
		b = v
	default:
		return nil, fmt.Errorf("typed_value %T is not byte-backed", val)
	}
	if n >= 0 && len(b) != n {
		return nil, fmt.Errorf("typed_value of %d bytes is not %d bytes long", len(b), n)
	}
	return b, nil
}

// header starts an encoded primitive with room for a payload of n bytes, which encoders embed as is.
func (p ShreddedPrimitive) header(n int) []byte {
	return append(make([]byte, 0, 1+n), p.primitive<<2|variantBasicTypePrimitive)
}
