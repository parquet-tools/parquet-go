package layout

import (
	"github.com/parquet-tools/parquet-go/format"
	"github.com/parquet-tools/parquet-go/internal/schema"
)

const (
	tableChunkShift = 12
	tableChunkSize  = 1 << tableChunkShift // 4096
	tableChunkMask  = tableChunkSize - 1
	firstChunkInit  = 64
)

type tableChunk struct {
	values []any
	dls    []int32 // nil when MaxDefinitionLevel == 0
	rls    []int32 // nil when MaxRepetitionLevel == 0
}

// TableBuffer stores one column's buffered write values in fixed-stride chunks.
type TableBuffer struct {
	RepetitionType     format.FieldRepetitionType
	Schema             *format.SchemaElement
	Path               []string
	MaxDefinitionLevel int32
	MaxRepetitionLevel int32
	Info               *schema.Tag

	// InitialChunkCap overrides chunk 0's starting capacity when positive (defaults to 64).
	InitialChunkCap int

	chunks []tableChunk
	length int
}

// NewEmptyTableBuffer returns an empty TableBuffer with a non-nil tag Info.
func NewEmptyTableBuffer() *TableBuffer {
	return &TableBuffer{Info: &schema.Tag{}}
}

// Len returns the number of buffered entries.
func (b *TableBuffer) Len() int { return b.length }

// Append adds one entry to the buffer, omitting constant-zero level slices.
func (b *TableBuffer) Append(val any, dl, rl int32) {
	ci := b.length >> tableChunkShift
	off := b.length & tableChunkMask
	if ci >= len(b.chunks) || off >= cap(b.chunks[ci].values) {
		b.growChunk(ci)
	}
	c := &b.chunks[ci]
	c.values = append(c.values, val)
	if c.dls != nil {
		c.dls = append(c.dls, dl)
	}
	if c.rls != nil {
		c.rls = append(c.rls, rl)
	}
	b.length++
}

// AppendSlice appends parallel slices of values and levels.
func (b *TableBuffer) AppendSlice(vals []any, dls, rls []int32) {
	for pos := 0; pos < len(vals); {
		ci := b.length >> tableChunkShift
		off := b.length & tableChunkMask
		if ci >= len(b.chunks) || off >= cap(b.chunks[ci].values) {
			b.growChunk(ci)
		}
		c := &b.chunks[ci]
		space := cap(c.values) - len(c.values)
		n := min(len(vals)-pos, space)
		c.values = append(c.values, vals[pos:pos+n]...)
		if c.dls != nil {
			c.dls = append(c.dls, dls[pos:pos+n]...)
		}
		if c.rls != nil {
			c.rls = append(c.rls, rls[pos:pos+n]...)
		}
		b.length += n
		pos += n
	}
}

func (b *TableBuffer) firstChunkCap() int {
	if b.InitialChunkCap > 0 {
		return min(b.InitialChunkCap, tableChunkSize)
	}
	return firstChunkInit
}

func (b *TableBuffer) growChunk(ci int) {
	hasDL := b.MaxDefinitionLevel > 0
	hasRL := b.MaxRepetitionLevel > 0
	if ci == 0 && len(b.chunks) > 0 {
		old := &b.chunks[0]
		newCap := min(max(cap(old.values)*2, b.firstChunkCap()), tableChunkSize)
		vals := make([]any, len(old.values), newCap)
		copy(vals, old.values)
		old.values = vals
		if hasDL {
			dls := make([]int32, len(old.dls), newCap)
			copy(dls, old.dls)
			old.dls = dls
		}
		if hasRL {
			rls := make([]int32, len(old.rls), newCap)
			copy(rls, old.rls)
			old.rls = rls
		}
		return
	}
	chunkCap := tableChunkSize
	if ci == 0 {
		chunkCap = b.firstChunkCap()
	}
	c := tableChunk{values: make([]any, 0, chunkCap)}
	if hasDL {
		c.dls = make([]int32, 0, chunkCap)
	}
	if hasRL {
		c.rls = make([]int32, 0, chunkCap)
	}
	b.chunks = append(b.chunks, c)
}

// At returns the value and levels at idx.
func (b *TableBuffer) At(idx int) (val any, dl, rl int32) {
	c := &b.chunks[idx>>tableChunkShift]
	off := idx & tableChunkMask
	val = c.values[off]
	if c.dls != nil {
		dl = c.dls[off]
	}
	if c.rls != nil {
		rl = c.rls[off]
	}
	return val, dl, rl
}

// ValueAt returns the value at idx.
func (b *TableBuffer) ValueAt(idx int) any {
	return b.chunks[idx>>tableChunkShift].values[idx&tableChunkMask]
}

// RLAt returns the repetition level at idx (0 when MaxRepetitionLevel == 0).
func (b *TableBuffer) RLAt(idx int) int32 {
	if b.MaxRepetitionLevel == 0 {
		return 0
	}
	return b.chunks[idx>>tableChunkShift].rls[idx&tableChunkMask]
}

// Set overwrites the entry at idx.
func (b *TableBuffer) Set(idx int, val any, dl, rl int32) {
	c := &b.chunks[idx>>tableChunkShift]
	off := idx & tableChunkMask
	c.values[off] = val
	if c.dls != nil {
		c.dls[off] = dl
	}
	if c.rls != nil {
		c.rls[off] = rl
	}
}

// Truncate discards entries at and after n, clearing dropped values for GC while keeping chunk slabs.
func (b *TableBuffer) Truncate(n int) {
	if n >= b.length {
		return
	}
	firstChunk := n >> tableChunkShift
	firstOff := n & tableChunkMask
	lastChunk := (b.length - 1) >> tableChunkShift
	for ci := firstChunk; ci <= lastChunk; ci++ {
		start := 0
		if ci == firstChunk {
			start = firstOff
		}
		c := &b.chunks[ci]
		clear(c.values[start:])
		c.values = c.values[:start]
		if c.dls != nil {
			c.dls = c.dls[:start]
		}
		if c.rls != nil {
			c.rls = c.rls[:start]
		}
	}
	b.length = n
}

// Reset clears all buffered entries while retaining allocated chunk slabs for reuse.
func (b *TableBuffer) Reset() { b.Truncate(0) }

// forEachChunkRange visits each chunk overlapping [start, end), stopping if fn returns cont=false or an error.
func (b *TableBuffer) forEachChunkRange(start, end int, fn func(base int, c *tableChunk, lo, hi int) (bool, error)) error {
	if start >= end {
		return nil
	}
	firstChunk := start >> tableChunkShift
	lastChunk := (end - 1) >> tableChunkShift
	for ci := firstChunk; ci <= lastChunk; ci++ {
		lo := 0
		if ci == firstChunk {
			lo = start & tableChunkMask
		}
		hi := tableChunkSize
		if ci == lastChunk {
			hi = (end-1)&tableChunkMask + 1
		}
		cont, err := fn(ci<<tableChunkShift+lo, &b.chunks[ci], lo, hi)
		if err != nil || !cont {
			return err
		}
	}
	return nil
}

// ForEachValueSlice invokes fn on each contiguous value sub-slice in [start, end).
func (b *TableBuffer) ForEachValueSlice(start, end int, fn func([]any) error) error {
	return b.forEachChunkRange(start, end, func(_ int, c *tableChunk, lo, hi int) (bool, error) {
		if err := fn(c.values[lo:hi]); err != nil {
			return false, err
		}
		return true, nil
	})
}

// pageSlice references [start, end) within a TableBuffer with explicit entry count.
type pageSlice struct {
	buf   *TableBuffer
	start int
	end   int
}

func (s pageSlice) len() int { return s.end - s.start }

func (s pageSlice) singleChunk() ([]any, []int32, bool) {
	if s.start >= s.end {
		return nil, nil, true
	}
	sc, ec := s.start>>tableChunkShift, (s.end-1)>>tableChunkShift
	if sc != ec {
		return nil, nil, false
	}
	lo := s.start & tableChunkMask
	hi := (s.end-1)&tableChunkMask + 1
	c := &s.buf.chunks[sc]
	var dls []int32
	if c.dls != nil {
		dls = c.dls[lo:hi]
	}
	return c.values[lo:hi], dls, true
}

func (s pageSlice) forEachChunk(fn func(base int, vals []any, dls, rls []int32) error) error {
	return s.buf.forEachChunkRange(s.start, s.end, func(base int, c *tableChunk, lo, hi int) (bool, error) {
		var dls, rls []int32
		if c.dls != nil {
			dls = c.dls[lo:hi]
		}
		if c.rls != nil {
			rls = c.rls[lo:hi]
		}
		if err := fn(base, c.values[lo:hi], dls, rls); err != nil {
			return false, err
		}
		return true, nil
	})
}

// levelChunks returns the definition-level (rep=false) or repetition-level (rep=true) sub-slices in [start, end).
func (s pageSlice) levelChunks(rep bool) [][]int32 {
	if s.start >= s.end || (!rep && s.buf.MaxDefinitionLevel == 0) || (rep && s.buf.MaxRepetitionLevel == 0) {
		return nil
	}
	firstChunk := s.start >> tableChunkShift
	lastChunk := (s.end - 1) >> tableChunkShift
	out := make([][]int32, 0, lastChunk-firstChunk+1)
	_ = s.buf.forEachChunkRange(s.start, s.end, func(_ int, c *tableChunk, lo, hi int) (bool, error) {
		if rep {
			out = append(out, c.rls[lo:hi])
		} else {
			out = append(out, c.dls[lo:hi])
		}
		return true, nil
	})
	return out
}
