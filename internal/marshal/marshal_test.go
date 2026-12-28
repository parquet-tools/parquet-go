package marshal

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet-go/internal/schema"
)

func TestNodePool(t *testing.T) {
	pool := newNodePool(1)
	first := pool.get()
	first.Val = reflect.ValueOf("row")
	// A pool grows past its initial size, and a reset hands out the same nodes again, emptied.
	second := pool.get()
	require.NotSame(t, first, second)
	pool.reset()
	require.Same(t, first, pool.get())
	require.Same(t, second, pool.get())
	require.Equal(t, jsonNode{}, *first)
}

func TestNodePoolTrim(t *testing.T) {
	take := func(pool *nodePool, n int) {
		for range n {
			pool.get()
		}
		pool.reset()
	}
	for name, tc := range map[string]struct {
		rows []int // nodes each row of the second batch takes
		want int
	}{
		"a row a quarter as large keeps every node": {[]int{10, 3}, 40},
		"smaller rows trim to their peak":           {[]int{9, 3}, 9},
		"a batch without rows drops every node":     {nil, 0},
	} {
		t.Run(name, func(t *testing.T) {
			pool := newNodePool(0)
			take(pool, 40)
			require.False(t, pool.trim(), "a batch keeps the nodes its own rows took")
			for _, n := range tc.rows {
				take(pool, n)
			}
			trimmed := pool.trim()
			require.Equal(t, tc.want < 40, trimmed)
			require.Len(t, pool.nodes, tc.want)
			if trimmed {
				require.Less(t, cap(pool.nodes), 40, "the dropped nodes' array goes too")
			}
			take(pool, 50)
			require.Len(t, pool.nodes, 50)
		})
	}
}

func TestIsGroup(t *testing.T) {
	sh, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[
		{"Tag":"name=g, repetitiontype=OPTIONAL","Fields":[{"Tag":"name=x, type=INT32"}]}]}`)
	require.NoError(t, err)
	empty, err := schema.NewSchemaHandlerFromJSON(`{"Tag":"name=root","Fields":[]}`)
	require.NoError(t, err)
	require.True(t, isGroup(sh, 0))
	require.True(t, isGroup(sh, 1))
	require.False(t, isGroup(sh, 2))
	// The root is a group even with no columns.
	require.True(t, isGroup(empty, 0))
}
