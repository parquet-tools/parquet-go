//go:build !go1.27

package marshal

import (
	"encoding/json"
	"errors"
	"io"

	jsonv2 "github.com/go-json-experiment/json"
	"github.com/go-json-experiment/json/jsontext"
)

// exactJSONNumbers preserves the number text used by the column conversion routines.
var exactJSONNumbers = jsonv2.UnmarshalFromFunc(func(dec *jsontext.Decoder, out *any) error {
	if dec.PeekKind() != '0' {
		return jsonv2.SkipFunc
	}
	raw, err := dec.ReadValue()
	if err != nil {
		return err
	}
	*out = json.Number(raw)
	return nil
})

// strictJSONDecoder retains jsonv2 buffers and its string cache between decodes.
type strictJSONDecoder struct {
	decoder jsontext.Decoder
}

// decode resets the decoder for new input while retaining its reusable storage.
func (d *strictJSONDecoder) decode(input io.Reader) (any, error) {
	// Preserve duplicate-name semantics while requiring a single JSON value.
	d.decoder.Reset(input, jsontext.AllowDuplicateNames(true))
	var value any
	if err := jsonv2.UnmarshalDecode(&d.decoder, &value, jsonv2.WithUnmarshalers(exactJSONNumbers)); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, errors.New("empty JSON input")
		}
		return nil, err
	}
	if _, err := d.decoder.ReadToken(); !errors.Is(err, io.EOF) {
		if err != nil {
			return nil, err
		}
		return nil, errors.New("unexpected trailing JSON data")
	}
	return value, nil
}
