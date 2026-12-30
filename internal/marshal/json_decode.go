package marshal

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
)

// jsonReuseLimit is the largest row whose decoder, with the buffers and MAP key trackers it grew, is kept.
const jsonReuseLimit = 64 << 10

// jsonRowDecoder reuses input readers, strict decoding state and MAP key trackers between its decodes.
type jsonRowDecoder struct {
	enforceUTF8 bool
	strict      *strictJSONDecoder
	text        strings.Reader
	data        bytes.Reader
	keyTrackers map[int32]*mapKeyTracker
	keyDepth    int
}

// decode reads one row and leaves previously returned values unchanged.
func (d *jsonRowDecoder) decode(row any) (any, error) {
	var input io.Reader
	switch v := row.(type) {
	case string:
		d.text.Reset(v)
		input = &d.text
	case []byte:
		d.data.Reset(v)
		input = &d.data
	case JSONRow:
		return nil, fmt.Errorf("JSON row must be string or []byte, got JSONRow")
	case *JSONRow:
		return nil, fmt.Errorf("JSON row must be string or []byte, got *JSONRow")
	default:
		return nil, fmt.Errorf("JSON row must be string or []byte, got %T", row)
	}
	// The readers let go of the row, so a kept decoder does not hold the caller's memory.
	defer func() {
		d.text.Reset("")
		d.data.Reset(nil)
	}()
	if d.enforceUTF8 {
		if d.strict == nil {
			d.strict = new(strictJSONDecoder)
		}
		return d.strict.decode(input)
	}
	var value any
	dec := json.NewDecoder(input)
	dec.UseNumber()
	if err := dec.Decode(&value); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, errors.New("empty JSON input")
		}
		return nil, err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		if err != nil {
			return nil, err
		}
		return nil, errors.New("unexpected trailing JSON data")
	}
	return value, nil
}

// decodeStructKey reads the entire property name using the same number and UTF-8 rules as its row.
func (d *jsonRowDecoder) decodeStructKey(key string) (map[string]any, error) {
	value, err := d.decode(key)
	if err != nil {
		return nil, fmt.Errorf("expected a single JSON object: %w", err)
	}
	object, ok := value.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("expected a JSON object, got %T", value)
	}
	return object, nil
}
