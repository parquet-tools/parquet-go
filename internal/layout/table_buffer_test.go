package layout

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet-go/format"
)

// tableToBuffer wraps a flat Table into a TableBuffer by slicing into exact 4096-entry chunks
// (and a final chunk of 1..4096 entries) without copying any elements.
func tableToBuffer(table *Table) *TableBuffer {
	buf := &TableBuffer{
		RepetitionType:     table.RepetitionType,
		Schema:             table.Schema,
		Path:               table.Path,
		MaxDefinitionLevel: table.MaxDefinitionLevel,
		MaxRepetitionLevel: table.MaxRepetitionLevel,
		Info:               table.Info,
		length:             len(table.Values),
	}
	if buf.length == 0 {
		return buf
	}
	hasDL := table.MaxDefinitionLevel > 0
	hasRL := table.MaxRepetitionLevel > 0
	numChunks := (buf.length + tableChunkSize - 1) / tableChunkSize
	buf.chunks = make([]tableChunk, 0, numChunks)
	for off := 0; off < buf.length; off += tableChunkSize {
		end := min(off+tableChunkSize, buf.length)
		c := tableChunk{values: table.Values[off:end]}
		if hasDL {
			c.dls = table.DefinitionLevels[off:end]
		}
		if hasRL {
			c.rls = table.RepetitionLevels[off:end]
		}
		buf.chunks = append(buf.chunks, c)
	}
	return buf
}

// TableToDataPagesWithOption adapts flat Table fixtures in tests to TableBufferToDataPagesWithOption.
func TableToDataPagesWithOption(table *Table, opt PageWriteOption) ([]*Page, int64, error) {
	return TableBufferToDataPagesWithOption(tableToBuffer(table), opt)
}

// TableToDictDataPagesWithOption adapts flat Table fixtures in tests to TableBufferToDictDataPagesWithOption.
func TableToDictDataPagesWithOption(dictRec *DictRecType, table *Table, opt PageWriteOption) ([]*Page, int64, error) {
	return TableBufferToDictDataPagesWithOption(dictRec, tableToBuffer(table), opt)
}

func TestTableBufferAppendAndAccess(t *testing.T) {
	testCases := []struct {
		name  string
		maxDL int32
		maxRL int32
		count int
	}{
		{name: "required_flat_small", maxDL: 0, maxRL: 0, count: 10},
		{name: "required_flat_ramp_boundary", maxDL: 0, maxRL: 0, count: 65},
		{name: "required_flat_multi_chunk", maxDL: 0, maxRL: 0, count: tableChunkSize*2 + 137},
		{name: "optional_flat_multi_chunk", maxDL: 1, maxRL: 0, count: tableChunkSize + 500},
		{name: "repeated_multi_chunk", maxDL: 2, maxRL: 2, count: tableChunkSize*2 + 3},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			buf := NewEmptyTableBuffer()
			buf.MaxDefinitionLevel = tc.maxDL
			buf.MaxRepetitionLevel = tc.maxRL

			for i := range tc.count {
				buf.Append(int32(i), levelForIndex(i, tc.maxDL), levelForIndex(i, tc.maxRL))
			}

			require.Equal(t, tc.count, buf.Len())
			assertTableBufferChunkInvariants(t, buf, tc.maxDL, tc.maxRL)

			for i := range tc.count {
				wantDL := levelForIndex(i, tc.maxDL)
				wantRL := levelForIndex(i, tc.maxRL)
				val, dl, rl := buf.At(i)
				require.Equal(t, int32(i), val)
				require.Equal(t, wantDL, dl)
				require.Equal(t, wantRL, rl)
				require.Equal(t, int32(i), buf.ValueAt(i))
				require.Equal(t, wantRL, buf.RLAt(i))
			}
		})
	}
}

func TestTableBufferInitialChunkCap(t *testing.T) {
	buf := &TableBuffer{
		MaxDefinitionLevel: 1,
		MaxRepetitionLevel: 0,
		InitialChunkCap:    1,
	}
	buf.Append(int64(7), 1, 0)
	require.Len(t, buf.chunks, 1)
	require.Equal(t, 1, cap(buf.chunks[0].values))
	require.Equal(t, 1, cap(buf.chunks[0].dls))
	require.Nil(t, buf.chunks[0].rls)

	// Appending more entries still doubles smoothly up to tableChunkSize.
	for i := 1; i < 10; i++ {
		buf.Append(int64(i), 1, 0)
	}
	require.Equal(t, 10, buf.Len())
	require.Equal(t, 16, cap(buf.chunks[0].values))
}

func levelForIndex(i int, maxLevel int32) int32 {
	if maxLevel == 0 {
		return 0
	}
	return int32(i) % (maxLevel + 1)
}

func assertTableBufferChunkInvariants(t *testing.T, buf *TableBuffer, maxDL, maxRL int32) {
	t.Helper()
	for ci, c := range buf.chunks {
		if ci < len(buf.chunks)-1 {
			require.Len(t, c.values, tableChunkSize)
		} else {
			require.LessOrEqual(t, len(c.values), tableChunkSize)
		}
		if maxDL == 0 {
			require.Nil(t, c.dls)
		} else {
			require.Len(t, c.dls, len(c.values))
		}
		if maxRL == 0 {
			require.Nil(t, c.rls)
		} else {
			require.Len(t, c.rls, len(c.values))
		}
	}
}

func TestTableBufferSetTruncateResetAndReuse(t *testing.T) {
	buf := NewEmptyTableBuffer()
	buf.MaxDefinitionLevel = 2
	buf.MaxRepetitionLevel = 1

	total := tableChunkSize*2 + 25
	for i := range total {
		buf.Append(int32(i), int32(i%3), int32(i%2))
	}

	// Set across chunk boundaries.
	buf.Set(0, int32(-1), 2, 1)
	buf.Set(tableChunkSize, int32(-2), 1, 0)
	buf.Set(total-1, int32(-3), 0, 1)
	v, dl, rl := buf.At(tableChunkSize)
	require.Equal(t, int32(-2), v)
	require.Equal(t, int32(1), dl)
	require.Equal(t, int32(0), rl)

	// Truncate across chunk boundary and check cleared tail.
	buf.Truncate(tableChunkSize - 5)
	require.Equal(t, tableChunkSize-5, buf.Len())
	require.Equal(t, int32(tableChunkSize-6), buf.ValueAt(tableChunkSize-6))

	// Truncate past length is a no-op.
	buf.Truncate(tableChunkSize)
	require.Equal(t, tableChunkSize-5, buf.Len())

	// Appending again reuses the existing chunk slabs without reallocating them.
	chunk1Ptr := &buf.chunks[1].values[:1][0]
	for i := range 20 {
		buf.Append(int32(1000+i), 1, 0)
	}
	require.Equal(t, tableChunkSize+15, buf.Len())
	require.Same(t, chunk1Ptr, &buf.chunks[1].values[0])

	// Reset clears values and keeps allocated chunks for reuse.
	buf.Reset()
	require.Equal(t, 0, buf.Len())
	buf.Append(int32(42), 2, 1)
	require.Equal(t, 1, buf.Len())
	v, dl, rl = buf.At(0)
	require.Equal(t, int32(42), v)
	require.Equal(t, int32(2), dl)
	require.Equal(t, int32(1), rl)
}

func TestTableBufferAppendSliceAndForEachValueSlice(t *testing.T) {
	buf := NewEmptyTableBuffer()
	buf.MaxDefinitionLevel = 1
	buf.MaxRepetitionLevel = 1

	n := tableChunkSize + 100
	vals := make([]any, n)
	dls := make([]int32, n)
	rls := make([]int32, n)
	for i := range n {
		vals[i] = int32(i)
		dls[i] = int32(i % 2)
		rls[i] = int32((i + 1) % 2)
	}
	buf.AppendSlice(vals, dls, rls)
	require.Equal(t, n, buf.Len())

	var collected []any
	err := buf.ForEachValueSlice(tableChunkSize-10, tableChunkSize+15, func(s []any) error {
		collected = append(collected, s...)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, vals[tableChunkSize-10:tableChunkSize+15], collected)

	sentinel := errors.New("stop")
	err = buf.ForEachValueSlice(0, n, func(_ []any) error { return sentinel })
	require.ErrorIs(t, err, sentinel)
}

func TestTableToBufferPreservesStride(t *testing.T) {
	n := tableChunkSize*2 + 19
	tbl := &Table{
		RepetitionType:     format.FieldRepetitionType_OPTIONAL,
		MaxDefinitionLevel: 1,
		MaxRepetitionLevel: 0,
		Values:             make([]any, n),
		DefinitionLevels:   make([]int32, n),
		RepetitionLevels:   make([]int32, n),
	}
	for i := range n {
		tbl.Values[i] = int32(i)
		tbl.DefinitionLevels[i] = int32(i % 2)
	}

	buf := tableToBuffer(tbl)
	require.Equal(t, n, buf.Len())
	require.Len(t, buf.chunks, 3)
	require.Len(t, buf.chunks[0].values, tableChunkSize)
	require.Len(t, buf.chunks[1].values, tableChunkSize)
	require.Len(t, buf.chunks[2].values, 19)
	require.Nil(t, buf.chunks[0].rls)
	require.Same(t, &tbl.Values[tableChunkSize], &buf.chunks[1].values[0])

	// Random access works past index 4096.
	val, dl, rl := buf.At(tableChunkSize + 500)
	require.Equal(t, int32(tableChunkSize+500), val)
	require.Equal(t, int32((tableChunkSize+500)%2), dl)
	require.Equal(t, int32(0), rl)

	// pageSlice helpers cover single-chunk and cross-chunk ranges.
	single := pageSlice{buf: buf, start: 10, end: 25}
	vals, singleDLs, ok := single.singleChunk()
	require.True(t, ok)
	require.Equal(t, tbl.Values[10:25], vals)
	require.Equal(t, tbl.DefinitionLevels[10:25], singleDLs)

	cross := pageSlice{buf: buf, start: tableChunkSize - 5, end: tableChunkSize + 5}
	_, _, ok = cross.singleChunk()
	require.False(t, ok)
	dls := cross.levelChunks(false)
	require.Len(t, dls, 2)
	require.Len(t, dls[0], 5)
	require.Len(t, dls[1], 5)
	require.Nil(t, cross.levelChunks(true))
}
