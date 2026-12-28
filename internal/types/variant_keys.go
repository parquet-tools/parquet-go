package types

import (
	"fmt"
	"reflect"

	"github.com/parquet-tools/parquet-go/internal/cycle"
)

func collectKeys(g *cycle.Guard, v any, keys map[string]struct{}) error {
	switch value := v.(type) {
	case Variant:
		if !value.isContainer() {
			return nil
		}
		if len(value.Metadata) == 0 {
			// A container that decodes with an empty dictionary has no field IDs to remap.
			decoder := variantDecoder{variantMetadata: &variantMetadata{}, keepEncodedScalars: true}
			if _, err := decoder.decode(value.Value); err != nil {
				return fmt.Errorf("decode embedded variant without metadata: %w", err)
			}
			return nil
		}
		meta, err := decodeVariantMetadata(value.Metadata)
		if err != nil {
			return fmt.Errorf("decode embedded variant metadata: %w", err)
		}
		for _, name := range meta.dictionary {
			keys[name] = struct{}{}
		}
	case map[string]any:
		return collectObjectKeys(g, value, keys)
	case []any:
		return collectArrayKeys(g, value, keys)
	default:
		val := reflect.ValueOf(v)
		switch val.Kind() {
		case reflect.Pointer:
			if !val.IsNil() {
				if err := g.Enter(val); err != nil {
					return err
				}
				defer g.Leave(val)
				return collectKeys(g, val.Elem().Interface(), keys)
			}
		case reflect.Struct:
			return collectStructKeys(g, val, keys)
		}
	}
	return nil
}

func collectObjectKeys(g *cycle.Guard, obj map[string]any, keys map[string]struct{}) error {
	if err := g.Enter(reflect.ValueOf(obj)); err != nil {
		return err
	}
	defer g.Leave(reflect.ValueOf(obj))
	for name, child := range obj {
		keys[name] = struct{}{}
		if err := collectKeys(g, child, keys); err != nil {
			return wrapUnlessCycle(err, "object field %q", name)
		}
	}
	return nil
}

func collectArrayKeys(g *cycle.Guard, arr []any, keys map[string]struct{}) error {
	if err := g.Enter(reflect.ValueOf(arr)); err != nil {
		return err
	}
	defer g.Leave(reflect.ValueOf(arr))
	for i, child := range arr {
		if err := collectKeys(g, child, keys); err != nil {
			return wrapUnlessCycle(err, "array element %d", i)
		}
	}
	return nil
}

func collectStructKeys(g *cycle.Guard, val reflect.Value, keys map[string]struct{}) error {
	t := val.Type()
	for i := range val.NumField() {
		field := t.Field(i)
		if !field.IsExported() {
			continue
		}
		keys[field.Name] = struct{}{}
		if err := collectKeys(g, val.Field(i).Interface(), keys); err != nil {
			return wrapUnlessCycle(err, "struct field %q", field.Name)
		}
	}
	return nil
}
