package encoding

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"

	"github.com/parquet-tools/parquet-go/format"
)

// MaxInt32Length is the largest length or count a 32-bit Parquet field holds; tests lower it.
var MaxInt32Length = math.MaxInt32

// Int32Length narrows n to int32, failing instead of wrapping when the field cannot hold it.
func Int32Length(n int, what string) (int32, error) {
	if n < 0 || n > MaxInt32Length {
		return 0, fmt.Errorf("%s %d exceeds the 32-bit limit of %d", what, n, MaxInt32Length)
	}
	return int32(n), nil
}

func WriteRLE(vals []any, bitWidth int32, pt format.Type) ([]byte, error) {
	intVals := make([]int64, len(vals))
	for i, val := range vals {
		switch pt {
		case format.Type_BOOLEAN:
			boolVal, ok := val.(bool)
			if !ok {
				return nil, fmt.Errorf("WriteRLE: value %d has type %T, expected bool", i, val)
			}
			if boolVal {
				intVals[i] = 1
			}
		case format.Type_INT32:
			intVal, ok := val.(int32)
			if !ok {
				return nil, fmt.Errorf("WriteRLE: value %d has type %T, expected int32", i, val)
			}
			intVals[i] = int64(intVal)
		case format.Type_INT64:
			intVal, ok := val.(int64)
			if !ok {
				return nil, fmt.Errorf("WriteRLE: value %d has type %T, expected int64", i, val)
			}
			intVals[i] = intVal
		default:
			return nil, fmt.Errorf("WriteRLE: unsupported parquet type %v", pt)
		}
	}
	return writeRLEChunks([][]int64{intVals}, bitWidth), nil
}

func WriteRLEBitPackedHybrid(vals []any, bitWidths int32, pt format.Type) ([]byte, error) {
	rleBuf, err := WriteRLE(vals, bitWidths, pt)
	if err != nil {
		return nil, err
	}
	return prependRLELength(rleBuf)
}

func WriteRLEInt32(vals []int32, bitWidth int32) []byte {
	return writeRLEChunks([][]int32{vals}, bitWidth)
}

// WriteRLEInt32Chunks encodes int32 chunks identically to WriteRLEInt32 on their concatenation.
func WriteRLEInt32Chunks(chunks [][]int32, bitWidth int32) []byte {
	return writeRLEChunks(chunks, bitWidth)
}

// WriteRLEBitPackedHybridInt32Chunks encodes int32 chunks with the 4-byte v1 length prefix.
func WriteRLEBitPackedHybridInt32Chunks(chunks [][]int32, bitWidth int32) ([]byte, error) {
	rleBuf := WriteRLEInt32Chunks(chunks, bitWidth)
	return prependRLELength(rleBuf)
}

type rleInt interface {
	~int32 | ~int64
}

func writeRLEChunks[T rleInt](chunks [][]T, bitWidth int32) []byte {
	res := make([]byte, 0)
	cur := chunkCursor[T]{chunks: chunks}
	cur.skipEmpty()
	lit := cur
	litLen := 0

	for !cur.done() {
		runVal, runLength := cur.scanRun()
		if runLength >= rleRunThreshold {
			alignment := (bitPackedGroup - litLen%bitPackedGroup) % bitPackedGroup
			if runLength-alignment >= rleRunThreshold {
				litLen += alignment
				runLength -= alignment
				res = appendBitPackedChunks(res, lit, litLen, bitWidth, true)
				res = appendRLERun(res, int64(runVal), runLength, bitWidth)
				lit = cur
				litLen = 0
				continue
			}
		}
		litLen += runLength
	}

	return appendBitPackedChunks(res, lit, litLen, bitWidth, true)
}

// chunkCursor is copied by value (lit := cur) to bookmark the start of pending literals
// while litLen tracks how many entries appendBitPackedChunks flushes.
type chunkCursor[T rleInt] struct {
	chunks [][]T
	ci     int
	off    int
}

func (c *chunkCursor[T]) skipEmpty() {
	for c.ci < len(c.chunks) && c.off >= len(c.chunks[c.ci]) {
		c.ci++
		c.off = 0
	}
}

func (c *chunkCursor[T]) done() bool { return c.ci >= len(c.chunks) }

func (c *chunkCursor[T]) scanRun() (T, int) {
	val := c.chunks[c.ci][c.off]
	runLen := 0
	for c.ci < len(c.chunks) {
		s := c.chunks[c.ci]
		i := c.off
		for i < len(s) && s[i] == val {
			i++
		}
		runLen += i - c.off
		if i < len(s) {
			c.off = i
			return val, runLen
		}
		c.ci++
		c.off = 0
	}
	return val, runLen
}

func appendBitPackedChunks[T rleInt](dst []byte, lit chunkCursor[T], count int, bitWidth int32, withHeader bool) []byte {
	if count == 0 {
		return dst
	}
	packCount := count
	if withHeader {
		packCount = (count + bitPackedGroup - 1) / bitPackedGroup * bitPackedGroup
		header := (packCount/bitPackedGroup)<<1 | 1
		dst = append(dst, WriteUnsignedVarInt(uint64(header))...)
	}
	if bitWidth == 0 {
		return dst
	}

	bw := int(bitWidth)
	packedBytes := (packCount*bw + 7) / 8
	start := len(dst)
	dst = slices.Grow(dst, packedBytes)[:start+packedBytes]
	packed := dst[start:]
	clear(packed)

	bitOffset := 0
	rem := count
	for rem > 0 {
		lit.skipEmpty()
		s := lit.chunks[lit.ci][lit.off:]
		if len(s) > rem {
			s = s[:rem]
		}
		for _, v := range s {
			value := uint64(int64(v))
			for valueBits := bw; valueBits > 0; {
				byteOffset := bitOffset / 8
				offsetInByte := bitOffset % 8
				bitsToWrite := min(8-offsetInByte, valueBits)
				mask := uint64(1<<bitsToWrite) - 1
				valueOffset := bw - valueBits
				packed[byteOffset] |= byte((value>>valueOffset)&mask) << offsetInByte
				bitOffset += bitsToWrite
				valueBits -= bitsToWrite
			}
		}
		rem -= len(s)
		lit.off += len(s)
	}
	return dst
}

// prependRLELength prefixes an encoded RLE/bit-packed buffer with its 4-byte length, as v1 level streams require.
func prependRLELength(rleBuf []byte) ([]byte, error) {
	ln, err := Int32Length(len(rleBuf), "RLE length")
	if err != nil {
		return nil, err
	}
	res := binary.LittleEndian.AppendUint32(make([]byte, 0, 4+len(rleBuf)), uint32(ln))
	return append(res, rleBuf...), nil
}

func WriteBitPacked(vals []any, bitWidth int32, withHeader bool) []byte {
	if len(vals) == 0 {
		return nil
	}
	intVals := ToInt64(vals)
	return appendBitPackedChunks(make([]byte, 0), chunkCursor[int64]{chunks: [][]int64{intVals}}, len(intVals), bitWidth, withHeader)
}

const (
	rleRunThreshold = 8
	bitPackedGroup  = 8
)

func appendRLERun(dst []byte, val int64, runLength int, bitWidth int32) []byte {
	dst = append(dst, WriteUnsignedVarInt(uint64(runLength<<1))...)

	var valBuf [8]byte
	binary.LittleEndian.PutUint64(valBuf[:], uint64(val))
	byteCount := (bitWidth + 7) / 8
	return append(dst, valBuf[:byteCount]...)
}
