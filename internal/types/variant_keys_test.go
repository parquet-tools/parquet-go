package types

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet-go/internal/cycle"
)

func TestCollectKeys(t *testing.T) {
	type inner struct {
		Visible string
		hidden  string
	}
	type outer struct {
		Child *inner
		Empty *inner
		Items []any
		Raw   Variant
	}

	embeddedMeta := EncodeVariantMetadata([]string{"emb_a", "emb_b"})
	embeddedObj := EncodeVariantObject([]uint32{0}, [][]byte{EncodeVariantInt32(1)})
	emptyObjWithoutMeta := Variant{Value: EncodeVariantObject(nil, nil)}

	val := outer{
		Child: &inner{Visible: "ok", hidden: "skip"},
		Items: []any{
			map[string]any{"m1": int32(1), "m2": emptyObjWithoutMeta},
			Variant{Value: EncodeVariantInt32(7)},
		},
		Raw: Variant{Metadata: embeddedMeta, Value: embeddedObj},
	}

	keys := map[string]struct{}{}
	require.NoError(t, collectKeys(new(cycle.Guard), val, keys))
	require.Equal(t, map[string]struct{}{
		"Child": {}, "Empty": {}, "Items": {}, "Raw": {},
		"Visible": {}, "m1": {}, "m2": {}, "emb_a": {}, "emb_b": {},
	}, keys)

	t.Run("errors", func(t *testing.T) {
		// Embedded container with field IDs but no metadata fails.
		err := collectKeys(new(cycle.Guard), Variant{Value: embeddedObj}, map[string]struct{}{})
		require.ErrorContains(t, err, "decode embedded variant without metadata")

		// Embedded container with invalid metadata fails.
		err = collectKeys(new(cycle.Guard), Variant{Metadata: []byte{0xff}, Value: embeddedObj}, map[string]struct{}{})
		require.ErrorContains(t, err, "decode embedded variant metadata")

		// Cyclic map, slice, and struct pointer all fail cleanly.
		m := map[string]any{}
		m["self"] = m
		require.ErrorContains(t, collectKeys(new(cycle.Guard), m, map[string]struct{}{}), "cycle")

		s := make([]any, 1)
		s[0] = s
		require.ErrorContains(t, collectKeys(new(cycle.Guard), s, map[string]struct{}{}), "cycle")

		type node struct{ Next *node }
		n := &node{}
		n.Next = n
		require.ErrorContains(t, collectKeys(new(cycle.Guard), n, map[string]struct{}{}), "cycle")
	})
}
