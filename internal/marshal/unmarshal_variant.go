package marshal

import (
	"fmt"
	"reflect"

	"github.com/parquet-tools/parquet-go/internal/types"
)

var variantType = reflect.TypeOf(types.Variant{})

func setDecodedOrFallback(target reflect.Value, variant types.Variant) error {
	value := reflect.Zero(target.Type())
	if decoded, err := types.ConvertVariantValue(variant); err != nil {
		value = reflect.ValueOf(variant)
	} else if decoded != nil {
		value = reflect.ValueOf(decoded)
	}
	// An interface with methods takes only a value that has them, which decoded values do not.
	if !value.Type().AssignableTo(target.Type()) {
		return fmt.Errorf("VARIANT value of type %v does not implement %v", value.Type(), target.Type())
	}
	target.Set(value)
	return nil
}

func assignVariantDirect(po reflect.Value, variant types.Variant) error {
	if po.Kind() == reflect.Interface && po.Type() != variantType {
		return setDecodedOrFallback(po, variant)
	}
	po.Set(reflect.ValueOf(variant))
	return nil
}

func assignVariantPtr(po reflect.Value, variant types.Variant) error {
	if po.IsNil() {
		po.Set(reflect.New(po.Type().Elem()))
	}
	if po.Type().Elem().Kind() == reflect.Interface && po.Type().Elem() != variantType {
		return setDecodedOrFallback(po.Elem(), variant)
	}
	po.Elem().Set(reflect.ValueOf(variant))
	return nil
}

func isVariantPointer(target reflect.Value) bool {
	return target.Kind() == reflect.Pointer && (target.Type().Elem() == variantType || target.Type().Elem().Kind() == reflect.Interface)
}

func assignVariantToTarget(po reflect.Value, variant types.Variant) error {
	if po.Type() == variantType || po.Kind() == reflect.Interface {
		return assignVariantDirect(po, variant)
	}
	if isVariantPointer(po) {
		return assignVariantPtr(po, variant)
	}
	return fmt.Errorf("could not set variant value at path end")
}
