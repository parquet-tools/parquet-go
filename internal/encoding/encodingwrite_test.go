package encoding

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/parquet-tools/parquet-go/format"
)

func TestWriteBitPacked(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		require.Nil(t, WriteBitPacked(nil, 1, true))
	})

	t.Run("standard", func(t *testing.T) {
		testData := []struct {
			nums     []any
			bitWidth int32
			expected []byte
		}{
			{[]any{0, 0, 0, 0, 0, 0, 0, 0}, 0, []byte{3}},
			{[]any{0, 1, 2, 3, 4, 5, 6, 7}, 3, []byte{3, 0x88, 0xC6, 0xFA}},
			// Non-multiple-of-8 inputs round up to a full 8-value bit-packed group when withHeader is true.
			{[]any{1, 2, 3}, 2, []byte{3, 0x39, 0x00}},
		}

		for _, data := range testData {
			res := WriteBitPacked(data.nums, data.bitWidth, true)
			require.Equal(t, data.expected, res)
		}
	})

	t.Run("round_trip_bit_widths", func(t *testing.T) {
		testCases := []struct {
			name     string
			bitWidth uint64
			vals     []int64
		}{
			{name: "zero", bitWidth: 0, vals: []int64{0, 0, 0, 0, 0, 0, 0, 0}},
			{name: "one", bitWidth: 1, vals: []int64{0, 1, 0, 1, 1, 0, 1, 0}},
			{name: "seven", bitWidth: 7, vals: []int64{0, 1, 63, 64, 65, 126, 127, 42}},
			{name: "eight", bitWidth: 8, vals: []int64{0, 1, 127, 128, 129, 254, 255, 42}},
			{name: "nine", bitWidth: 9, vals: []int64{0, 1, 255, 256, 257, 510, 511, 42}},
			{name: "thirty_one", bitWidth: 31, vals: []int64{0, 1, 1<<30 - 1, 1 << 30, 1<<30 + 1, 1<<31 - 2, 1<<31 - 1, 42}},
			{name: "thirty_two", bitWidth: 32, vals: []int64{0, 1, 1<<31 - 1, 1 << 31, 1<<31 + 1, 1<<32 - 2, 1<<32 - 1, 42}},
			{name: "sixty_three", bitWidth: 63, vals: []int64{0, 1, 1<<62 - 1, 1 << 62, 1<<62 + 1, 1<<63 - 2, 1<<63 - 1, 42}},
			{name: "sixty_four", bitWidth: 64, vals: []int64{0, 1, 1<<62 - 1, 1 << 62, 1<<62 + 1, 1<<63 - 2, 1<<63 - 1, 42}},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				vals := make([]any, len(tc.vals))
				for i := range tc.vals {
					vals[i] = tc.vals[i]
				}
				encoded := WriteBitPacked(vals, int32(tc.bitWidth), true)
				require.Equal(t, vals, decodeInts(t, encoded, tc.bitWidth, uint64(len(vals)), false))
			})
		}
	})
}

func TestWriteRLEHybridRunSelection(t *testing.T) {
	testCases := []struct {
		name       string
		vals       []int32
		bitWidth   int32
		expected   []byte
		valueCount uint64
	}{
		{
			name:       "bit_packed_literals",
			vals:       []int32{0, 1, 2, 3, 4, 5, 6, 7},
			bitWidth:   3,
			expected:   []byte{3, 0x88, 0xC6, 0xFA},
			valueCount: 8,
		},
		{
			name:       "rle_at_eight_repeats",
			vals:       []int32{5, 5, 5, 5, 5, 5, 5, 5},
			bitWidth:   3,
			expected:   []byte{16, 5},
			valueCount: 8,
		},
		{
			name:       "literal_alignment_before_rle",
			vals:       []int32{0, 1, 2, 3, 4, 5, 6, 7, 7, 7, 7, 7, 7, 7, 7, 7},
			bitWidth:   3,
			expected:   []byte{3, 0x88, 0xC6, 0xFA, 16, 7},
			valueCount: 16,
		},
		{
			name:       "padded_literal_tail",
			vals:       []int32{1, 2, 3},
			bitWidth:   2,
			expected:   []byte{3, 0x39, 0},
			valueCount: 3,
		},
		{
			name:       "zero_bit_width",
			vals:       []int32{0, 0, 0},
			bitWidth:   0,
			expected:   []byte{3},
			valueCount: 3,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			vals := make([]any, len(tc.vals))
			for i := range tc.vals {
				vals[i] = int32(tc.vals[i])
			}

			res, err := WriteRLE(vals, tc.bitWidth, format.Type_INT32)
			require.NoError(t, err)
			require.Equal(t, tc.expected, res)
			require.Equal(t, tc.expected, WriteRLEInt32(tc.vals, tc.bitWidth))

			expectedDecoded := make([]any, len(tc.vals))
			for i := range tc.vals {
				expectedDecoded[i] = int64(tc.vals[i])
			}
			require.Equal(t, expectedDecoded, decodeInts(t, res, uint64(tc.bitWidth), tc.valueCount, false))
		})
	}
}

func TestWriteRLEHybridRoundTripRandomized(t *testing.T) {
	const (
		bitWidth       = 5
		casesPerOffset = 64
	)

	random := rand.New(rand.NewSource(0))
	for alignment := range bitPackedGroup {
		t.Run(fmt.Sprintf("literal_alignment_%d", alignment), func(t *testing.T) {
			for testCase := range casesPerOffset {
				vals := make([]int32, 0, 128)
				vals = appendRepeatedInt32(vals, int32(random.Intn(32)), 8+random.Intn(24))
				vals = appendLiteralInt32(vals, alignment, random)
				vals = appendRepeatedInt32(vals, differentInt32(vals[len(vals)-1], random), 8+random.Intn(24))

				for range 2 + random.Intn(6) {
					if random.Intn(2) == 0 {
						vals = appendRepeatedInt32(vals, differentInt32(vals[len(vals)-1], random), 8+random.Intn(24))
					} else {
						vals = appendLiteralInt32(vals, 1+random.Intn(23), random)
					}
				}

				expected := make([]any, len(vals))
				genericVals := make([]any, len(vals))
				for i := range vals {
					expected[i] = int64(vals[i])
					genericVals[i] = vals[i]
				}

				genericEncoded, err := WriteRLE(genericVals, bitWidth, format.Type_INT32)
				require.NoError(t, err)
				int32Encoded := WriteRLEInt32(vals, bitWidth)
				require.Equal(t, genericEncoded, int32Encoded)

				require.Equal(t, expected, decodeInts(t, genericEncoded, bitWidth, uint64(len(vals)), false), "case %d", testCase)
			}
		})
	}
}

func appendRepeatedInt32(dst []int32, val int32, count int) []int32 {
	for range count {
		dst = append(dst, val)
	}
	return dst
}

func appendLiteralInt32(dst []int32, count int, random *rand.Rand) []int32 {
	for range count {
		dst = append(dst, differentInt32(dst[len(dst)-1], random))
	}
	return dst
}

func differentInt32(previous int32, random *rand.Rand) int32 {
	val := int32(random.Intn(31))
	if val >= previous {
		val++
	}
	return val
}

// hybridInt64s returns values as IntDecoder reads them back.
func hybridInt64s(vals []any) []any {
	res := make([]any, len(vals))
	for i, v := range vals {
		switch v := v.(type) {
		case bool:
			res[i] = int64(0)
			if v {
				res[i] = int64(1)
			}
		case int32:
			res[i] = int64(v)
		default:
			res[i] = v
		}
	}
	return res
}

func TestWriteRLE(t *testing.T) {
	t.Run("bit_packed_hybrid", func(t *testing.T) {
		testCases := []struct {
			name        string
			vals        []any
			bitWidths   int32
			pt          format.Type
			expectError bool
		}{
			{
				name:      "valid_int64",
				vals:      []any{int64(1), int64(2), int64(3)},
				bitWidths: 2,
				pt:        format.Type_INT64,
			},
			{
				name:      "valid_int32",
				vals:      []any{int32(1), int32(2), int32(3)},
				bitWidths: 2,
				pt:        format.Type_INT32,
			},
			{
				name:      "valid_boolean",
				vals:      []any{false, true, false},
				bitWidths: 1,
				pt:        format.Type_BOOLEAN,
			},
			{
				name:      "empty_input",
				vals:      []any{},
				bitWidths: 1,
				pt:        format.Type_INT64,
			},
			{
				name:        "invalid_boolean_value",
				vals:        []any{int32(1)},
				bitWidths:   1,
				pt:          format.Type_BOOLEAN,
				expectError: true,
			},
			{
				name:        "invalid_int32_value",
				vals:        []any{int64(1)},
				bitWidths:   1,
				pt:          format.Type_INT32,
				expectError: true,
			},
			{
				name:        "invalid_int64_value",
				vals:        []any{int32(1)},
				bitWidths:   1,
				pt:          format.Type_INT64,
				expectError: true,
			},
			{
				name:        "unsupported_type",
				vals:        []any{"string1", "string2"},
				bitWidths:   2,
				pt:          format.Type_BYTE_ARRAY,
				expectError: true,
			},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				result, err := WriteRLEBitPackedHybrid(tc.vals, tc.bitWidths, tc.pt)
				if tc.expectError {
					require.Error(t, err)
					return
				}
				require.NoError(t, err)
				require.Equal(t, hybridInt64s(tc.vals), decodeInts(t, result, uint64(tc.bitWidths), uint64(len(tc.vals)), true))
			})
		}
	})

	t.Run("bit_packed_hybrid_int32", func(t *testing.T) {
		testCases := []struct {
			name      string
			vals      []int32
			bitWidths int32
		}{
			{
				name:      "single_value",
				vals:      []int32{1},
				bitWidths: 1,
			},
			{
				name:      "multiple_values",
				vals:      []int32{1, 2, 3, 4},
				bitWidths: 3,
			},
			{
				name:      "empty_vals",
				vals:      []int32{},
				bitWidths: 1,
			},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				result, err := WriteRLEBitPackedHybridInt32Chunks([][]int32{tc.vals}, tc.bitWidths)
				require.NoError(t, err)
				if len(tc.vals) == 0 {
					require.Equal(t, 4, len(result))
				}
				if len(tc.vals) > 0 {
					require.NotZero(t, len(result))
				}
			})
		}
	})

	t.Run("int32", func(t *testing.T) {
		testCases := []struct {
			name     string
			vals     []int32
			bitWidth int32
		}{
			{
				name:     "single_value",
				vals:     []int32{1},
				bitWidth: 1,
			},
			{
				name:     "repeated_values",
				vals:     []int32{1, 1, 1, 2, 2},
				bitWidth: 2,
			},
			{
				name:     "all_same",
				vals:     []int32{5, 5, 5, 5},
				bitWidth: 3,
			},
			{
				name:     "empty_vals",
				vals:     []int32{},
				bitWidth: 1,
			},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				result := WriteRLEInt32(tc.vals, tc.bitWidth)
				if len(tc.vals) == 0 {
					require.Equal(t, 0, len(result))
				}
				if len(tc.vals) > 0 {
					require.NotZero(t, len(result))
				}
			})
		}
	})
}

func TestInt32Length(t *testing.T) {
	defer func(limit int) { MaxInt32Length = limit }(MaxInt32Length)
	MaxInt32Length = 4

	testCases := map[string]struct {
		n      int
		errMsg string
	}{
		"zero":     {n: 0},
		"at-limit": {n: 4},
		"over":     {n: 5, errMsg: "test length 5 exceeds the 32-bit limit of 4"},
		"negative": {n: -1, errMsg: "test length -1 exceeds"},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			got, err := Int32Length(tc.n, "test length")
			if tc.errMsg != "" {
				require.ErrorContains(t, err, tc.errMsg)
				return
			}
			require.NoError(t, err)
			require.Equal(t, int32(tc.n), got)
		})
	}
}

func TestWriteLengthOverflow(t *testing.T) {
	defer func(limit int) { MaxInt32Length = limit }(MaxInt32Length)
	MaxInt32Length = 2

	testCases := map[string]struct {
		write  func() ([]byte, error)
		errMsg string
	}{
		"plain-string": {
			write:  func() ([]byte, error) { return WritePlainBYTE_ARRAY([]any{"ab", "abc"}) },
			errMsg: "BYTE_ARRAY length 3",
		},
		"plain-bytes": {
			write:  func() ([]byte, error) { return WritePlainBYTE_ARRAY([]any{[]byte("abc")}) },
			errMsg: "BYTE_ARRAY length 3",
		},
		"delta-length": {
			write:  func() ([]byte, error) { return WriteDeltaLengthByteArray([]any{"abc"}) },
			errMsg: "DELTA_LENGTH_BYTE_ARRAY length 3",
		},
		"delta-prefix": {
			write:  func() ([]byte, error) { return WriteDeltaByteArray([]any{"ab", "abc", "abcd"}) },
			errMsg: "DELTA_BYTE_ARRAY prefix length 3",
		},
		"delta-suffix": {
			write:  func() ([]byte, error) { return WriteDeltaByteArray([]any{"abc"}) },
			errMsg: "DELTA_LENGTH_BYTE_ARRAY length 3",
		},
		"rle-hybrid": {
			write: func() ([]byte, error) {
				return WriteRLEBitPackedHybrid([]any{int64(1), int64(2), int64(3)}, 2, format.Type_INT64)
			},
			errMsg: "RLE length",
		},
		"rle-hybrid-int32-chunks": {
			write: func() ([]byte, error) {
				return WriteRLEBitPackedHybridInt32Chunks([][]int32{{1, 2}, {3}}, 2)
			},
			errMsg: "RLE length",
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			_, err := tc.write()
			require.ErrorContains(t, err, tc.errMsg)
		})
	}
}

// refWriteRLEInt32 is a standalone flat-slice RLE encoder used as an independent byte-parity reference.
func refWriteRLEInt32(vals []int32, bitWidth int32) []byte {
	res := make([]byte, 0)
	literalStart := 0
	for i := 0; i < len(vals); {
		runEnd := i + 1
		for runEnd < len(vals) && vals[runEnd] == vals[i] {
			runEnd++
		}
		runStart, runLength := i, runEnd-i
		if runLength >= rleRunThreshold {
			alignment := (bitPackedGroup - (runStart-literalStart)%bitPackedGroup) % bitPackedGroup
			if runLength-alignment >= rleRunThreshold {
				runStart += alignment
				runLength -= alignment
				res = refAppendBitPacked(res, vals[literalStart:runStart], bitWidth)
				res = appendRLERun(res, int64(vals[runStart]), runLength, bitWidth)
				literalStart = runEnd
			}
		}
		i = runEnd
	}
	return refAppendBitPacked(res, vals[literalStart:], bitWidth)
}

func refAppendBitPacked(dst []byte, vals []int32, bitWidth int32) []byte {
	if len(vals) == 0 {
		return dst
	}
	paddedLen := (len(vals) + bitPackedGroup - 1) / bitPackedGroup * bitPackedGroup
	dst = append(dst, WriteUnsignedVarInt(uint64((paddedLen/bitPackedGroup)<<1|1))...)
	if bitWidth == 0 {
		return dst
	}
	packed := make([]byte, (paddedLen*int(bitWidth)+7)/8)
	for i, v := range vals {
		value := uint64(int64(v))
		for b := range int(bitWidth) {
			if (value>>b)&1 != 0 {
				pos := i*int(bitWidth) + b
				packed[pos/8] |= 1 << (pos % 8)
			}
		}
	}
	return append(dst, packed...)
}

func splitInt32Chunks(vals []int32, size int) [][]int32 {
	var chunks [][]int32
	for off := 0; off < len(vals); off += size {
		end := min(off+size, len(vals))
		chunks = append(chunks, vals[off:end])
	}
	return chunks
}

func TestWriteRLEInt32ChunksMatchesFlat(t *testing.T) {
	const chunkSize = 4096

	testCases := []struct {
		name     string
		bitWidth int32
		build    func() ([]int32, [][]int32)
	}{
		{
			name:     "empty",
			bitWidth: 2,
			build: func() ([]int32, [][]int32) {
				return nil, nil
			},
		},
		{
			name:     "empty_chunks_interleaved",
			bitWidth: 3,
			build: func() ([]int32, [][]int32) {
				flat := []int32{0, 1, 2, 3, 4, 5, 6, 7, 7, 7, 7, 7, 7, 7, 7, 7}
				return flat, [][]int32{nil, {}, flat[:5], {}, flat[5:10], nil, flat[10:], {}}
			},
		},
		{
			name:     "zero_bit_width_crossing_4096",
			bitWidth: 0,
			build: func() ([]int32, [][]int32) {
				flat := make([]int32, chunkSize+5)
				return flat, splitInt32Chunks(flat, chunkSize)
			},
		},
		{
			name:     "run_crossing_4096_boundary",
			bitWidth: 2,
			build: func() ([]int32, [][]int32) {
				flat := make([]int32, chunkSize*2+17)
				for i := range flat {
					flat[i] = int32(i % 4)
				}
				// Place an RLE run starting at 4092 and ending at 4108 (crossing 4096).
				for i := chunkSize - 4; i < chunkSize+12; i++ {
					flat[i] = 3
				}
				return flat, splitInt32Chunks(flat, chunkSize)
			},
		},
		{
			name:     "literal_group_and_alignment_crossing_4096",
			bitWidth: 4,
			build: func() ([]int32, [][]int32) {
				flat := make([]int32, chunkSize+40)
				// Fill with a long run up to 4093 so a literal group straddles 4096,
				// followed by an aligned run starting at 4101.
				for i := 0; i < chunkSize-3; i++ {
					flat[i] = 1
				}
				for i := chunkSize - 3; i < chunkSize+2; i++ {
					flat[i] = int32((i - (chunkSize - 3)) + 2)
				}
				for i := chunkSize + 2; i < chunkSize+16; i++ {
					flat[i] = 9
				}
				for i := chunkSize + 16; i < len(flat); i++ {
					flat[i] = int32(i % 15)
				}
				return flat, splitInt32Chunks(flat, chunkSize)
			},
		},
		{
			name:     "multi_chunk_single_run",
			bitWidth: 1,
			build: func() ([]int32, [][]int32) {
				flat := make([]int32, chunkSize*3+7)
				for i := range flat {
					flat[i] = 1
				}
				return flat, splitInt32Chunks(flat, chunkSize)
			},
		},
		{
			name:     "short_run_crossing_4096_stays_literal",
			bitWidth: 5,
			build: func() ([]int32, [][]int32) {
				flat := make([]int32, chunkSize+10)
				for i := range flat {
					flat[i] = int32(i % 31)
				}
				// 7 identical values across 4096 (< rleRunThreshold).
				for i := chunkSize - 3; i < chunkSize+4; i++ {
					flat[i] = 29
				}
				return flat, splitInt32Chunks(flat, chunkSize)
			},
		},
		{
			name:     "mid_chunk_slice_offsets_and_32bit_values",
			bitWidth: 32,
			build: func() ([]int32, [][]int32) {
				flat := make([]int32, 30)
				for i := range flat {
					flat[i] = int32(1<<30) + int32(i)
				}
				for i := 10; i < 21; i++ {
					flat[i] = int32(1<<31 - 1)
				}
				return flat, [][]int32{flat[:3], flat[3:14], flat[14:19], flat[19:]}
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			flat, chunks := tc.build()
			want := refWriteRLEInt32(flat, tc.bitWidth)
			got := WriteRLEInt32Chunks(chunks, tc.bitWidth)
			require.Equal(t, want, got)
			require.Equal(t, want, WriteRLEInt32(flat, tc.bitWidth))
			if len(flat) > 0 {
				expectedDecoded := make([]any, len(flat))
				for i, v := range flat {
					expectedDecoded[i] = int64(v)
				}
				require.Equal(t, expectedDecoded, decodeInts(t, got, uint64(tc.bitWidth), uint64(len(flat)), false))
			}

			wantHybrid, err := prependRLELength(want)
			require.NoError(t, err)
			gotHybrid, err := WriteRLEBitPackedHybridInt32Chunks(chunks, tc.bitWidth)
			require.NoError(t, err)
			require.Equal(t, wantHybrid, gotHybrid)
		})
	}
}

func TestWriteRLEInt32ChunksRandomizedBoundaries(t *testing.T) {
	random := rand.New(rand.NewSource(42))
	for _, bw := range []int32{1, 2, 3, 7, 8, 9, 16, 31} {
		t.Run(fmt.Sprintf("bw_%d", bw), func(t *testing.T) {
			maxVal := int32(1<<min(bw, 15)) - 1
			vals := make([]int32, 0, 9000)
			for len(vals) < 8500 {
				if random.Intn(2) == 0 {
					v := int32(random.Intn(int(maxVal) + 1))
					vals = appendRepeatedInt32(vals, v, 1+random.Intn(25))
				} else {
					for range 1 + random.Intn(20) {
						vals = append(vals, int32(random.Intn(int(maxVal)+1)))
					}
				}
			}

			want := refWriteRLEInt32(vals, bw)
			require.Equal(t, want, WriteRLEInt32(vals, bw))
			expectedDecoded := make([]any, len(vals))
			for i, v := range vals {
				expectedDecoded[i] = int64(v)
			}
			for _, chunkSize := range []int{1, 7, 8, 13, 4096} {
				got := WriteRLEInt32Chunks(splitInt32Chunks(vals, chunkSize), bw)
				require.Equal(t, want, got, "chunkSize=%d", chunkSize)
				require.Equal(t, expectedDecoded, decodeInts(t, got, uint64(bw), uint64(len(vals)), false), "chunkSize=%d", chunkSize)
			}
		})
	}
}
