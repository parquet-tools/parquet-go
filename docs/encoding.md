# Encoding and compression

## Encoding support

| Encoding | Types | Read | Write |
| --- | --- | --- | --- |
| `PLAIN` | All types | Y | Y |
| `PLAIN_DICTIONARY` | All types | Y | V1 only, except `BOOLEAN` |
| `RLE_DICTIONARY` | All types | Y | Except `BOOLEAN` |
| `RLE` | `BOOLEAN`; reads also `INT32`, `INT64` | Y | Y |
| `DELTA_BINARY_PACKED` | Integer types | Y | V2 only |
| `DELTA_BYTE_ARRAY` | `BYTE_ARRAY`, `UTF8`, `FIXED_LEN_BYTE_ARRAY` | Y | Y |
| `DELTA_LENGTH_BYTE_ARRAY` | `BYTE_ARRAY`, `UTF8` | Y | V2 only |
| `BYTE_STREAM_SPLIT` | `FLOAT`, `DOUBLE`, `INT32`, `INT64`, `FIXED_LEN_BYTE_ARRAY` | Y | Y |
| `BIT_PACKED` | `BOOLEAN`, `INT32`, `INT64` | Y | N |

Encoding notes:

- Use `RLE_DICTIONARY` for dictionary encoding on V1 or V2 data pages. The deprecated `PLAIN_DICTIONARY` works only on V1. With `parquet.WithDataPageVersion(2)`, change any `encoding=PLAIN_DICTIONARY` tags to `encoding=RLE_DICTIONARY`.
- Dictionary indices use the minimum bit width required by the completed row-group dictionary. Encoded dictionary value bytes are capped at 1 MiB by default, after which the writer uses `PLAIN` encoding for subsequent pages; tune the cap with `parquet.WithMaxDictionarySize`.
- `parquet.WithDataPageVersion(2)` applies to both dictionary-encoded and plain data pages.
- The writer still limits `DELTA_BINARY_PACKED` and `DELTA_LENGTH_BYTE_ARRAY` to data page v2, though the spec allows them on v1. `DELTA_BYTE_ARRAY` works with either version.
- A writer checks encodings against the data page version at creation, before writing any bytes, and again when `SetSchemaFromJSON` sets or replaces the schema.
- The writer rejects `PLAIN_DICTIONARY` and `RLE_DICTIONARY` on `BOOLEAN` columns, since Apache Arrow and other readers cannot decode a BOOLEAN dictionary. Readers still accept the encoding in struct tags and JSON schemas, so files that already use one remain readable.
- The writer rejects `BIT_PACKED`, which the spec allows only for V1 repetition and definition levels and DuckDB rejects on BOOLEAN pages; remove `encoding=BIT_PACKED` from the tag to write `PLAIN`, or change it to `encoding=RLE`. Readers still accept it in struct tags and JSON schemas and decode the BOOLEAN pages that older parquet-go releases wrote with it, and V1 data pages honor `BIT_PACKED` and `RLE` repetition and definition level headers while rejecting other level encodings when the corresponding level stream is present.
- Readers cap the decoded `DELTA_BYTE_ARRAY` and `DELTA_LENGTH_BYTE_ARRAY` values they return per batch of 1,024 values at 256 MiB by default, and fail the read with a `batch budget` error beyond it; change the cap with `parquet.WithMaxDecodedBatchBytes`. Only `DELTA_BYTE_ARRAY` can exceed its page, since prefix reuse lets a small page expand to many times its size; `DELTA_LENGTH_BYTE_ARRAY` stores every value's bytes, so the decoded page size limit already bounds it. Skipped values do not count toward the cap, and neither does a value that repeats the previous one or a prefix at least half its length, since it shares that value's bytes instead of copying them; shorter prefixes are copied so they never keep a much larger value alive. It bounds decoded output, not peak memory: the page buffer and the decoder's working copy of the previous value are held alongside the returned values.
- A dictionary-encoded data page whose index falls outside its dictionary fails the read or skip with a `dictionary index ... out of range` error, and one whose column chunk has no dictionary page fails with `dictionary-encoded page has no dictionary`.
- `ReadDictionaryPageValues` also works when the footer leaves out `dictionary_page_offset`, as parquet-mr before 1.12 does, if the dictionary page is at `data_page_offset`. If the dictionary page comes before `data_page_offset` instead, the reader cannot find it: inspection reports that the column has no dictionary page, and reading its dictionary-encoded pages fails.
- Reads and skips step over pages that are neither data nor dictionary pages, such as `INDEX_PAGE`, since the format lets page types be added. A page stepped over is not held in memory, so `parquet.WithMaxPageSize` does not limit it, but its CRC is checked as `parquet.WithCRCMode` says. Reading stops at a chunk's last data page, so pages after it are neither checked nor listed by `GetAllPageHeaders`. In an encrypted column such a page fails the read, since the format defines no way to encrypt it.
- A data page whose encoding does not apply to its column's physical type, such as an `RLE` page in a `FLOAT` column, fails the read with an error naming both, even when every value on it is null.
- Use `omitstats=true` in a field tag to skip statistics for large array fields. The column chunk then carries no `Statistics`, no `SizeStatistics`, and no column index, even when all its pages are null, and the writer skips the walk over every `BYTE_ARRAY` value that `unencoded_byte_array_data_bytes` needs, which is the cost the tag is reached for. Row counts and level histograms are still computed, since the offset index counts rows and null-page detection reads the definition-level histogram whether statistics are written or not.
- Whenever min/max statistics are available, the current `min_value`/`max_value` fields are written. The deprecated `min`/`max` fields (PARQUET-251) are limited to signed sort orders; for unsigned-ordered columns (e.g. `BYTE_ARRAY`/UTF8 and unsigned integer logical types) they are omitted so legacy readers do not misinterpret them.
- `SizeStatistics.unencoded_byte_array_data_bytes` counts the bytes of each `BYTE_ARRAY` value present at the column's maximum definition level, excluding the four-byte length prefixes and counting a repeated value once per occurrence, on dictionary-encoded and plain pages alike.
- `OffsetIndex.unencoded_byte_array_data_bytes` carries that same measurement per page, so a reader pruning at page level sizes a buffer for the page it is about to read. The list covers every page of a chunk or is absent: an all-null page counts zero and keeps its slot, while a column of another type, or one tagged `omitstats`, carries no list at all.
- For a fully dictionary-encoded column chunk, `distinct_count` gives the exact number of distinct non-null values in that column for that row group alone. The writer omits the statistic for columns tagged `omitstats=true` and for chunks that fall back to `PLAIN` because adding a dictionary entry would exceed the limit set by `parquet.WithMaxDictionarySize`. It also omits the count for `BYTE_ARRAY` decimals (one number can have several byte widths), `FLOAT16` (two zero encodings), and `GEOMETRY`/`GEOGRAPHY` (two WKB byte orders). Fixed-width decimals retain the count.
- `FLOAT` and `DOUBLE` dictionaries preserve both signs of zero. The two signs compare equal and contribute one value to `distinct_count`.
- `FLOAT` and `DOUBLE` NaNs with identical bits share a dictionary entry. Different NaN bit patterns retain separate entries. The writer omits `distinct_count` when a chunk contains a NaN because NaN never compares equal to itself.
- A column with no sort order under the declared `TYPE_ORDER` carries no `min`/`max` statistics: `INT96`, whose bounds the specification tells readers to ignore under that order, the `INTERVAL` converted type, whose ordering the specification leaves undefined, and `GEOMETRY`/`GEOGRAPHY`, whose bounds belong in `GeospatialStatistics`. Its null counts are still written. A chunk with no min/max carries no `ColumnIndex`, since the index requires bounds for every page that holds a value, so its per-page null counts and level histograms go with them. A chunk whose pages are all null keeps its `ColumnIndex`, which marks each page null in place of bounds.
- For `FLOAT`, `DOUBLE`, and `FLOAT16`, the writer stores a zero minimum as `-0.0` and a zero maximum as `+0.0` in page statistics, column indexes, and chunk statistics, even when the column contains only one sign of zero. Both signs compare equal under Parquet's type-defined order, so the bounds remain marked exact.
- Column indexes advertise `ASCENDING` or `DESCENDING` boundary order when both page-level minimum and maximum bounds are monotonic under the column's Parquet sort order. Null-only pages are ignored when determining the order; non-monotonic bound sequences are marked `UNORDERED`. NaN never appears as a bound, so it cannot make a sequence non-monotonic.

## Binary statistics bound truncation

Binary footer statistics and column-index bounds are not truncated by default. Enable truncation and set its target byte length with `parquet.WithBinaryMinMaxTruncateLength`.

The maximum length applies only to these column types:

- Unannotated `BYTE_ARRAY` and unannotated `FIXED_LEN_BYTE_ARRAY`: bounds are truncated as raw bytes. The configured length is a target rather than a hard cap; if an all-`0xFF` maximum prefix cannot be incremented, the original exact maximum is retained.
- `BYTE_ARRAY` annotated with logical type `STRING` or converted type `UTF8`: minimum bounds are shortened at a UTF-8 character boundary and maximum bounds are rounded up to a valid UTF-8 upper bound. The configured length is a target rather than a hard cap for these columns; for example, with a target of 64 bytes, a stored bound may exceed 64 bytes when retaining the original value is necessary to keep a valid UTF-8 bound.

The maximum length does not apply to any other logical or converted type, including annotated `FIXED_LEN_BYTE_ARRAY`, `ENUM`, `JSON`, `BSON`, `UUID`, `DECIMAL`, `FLOAT16`, `INTERVAL`, `GEOMETRY`, and `GEOGRAPHY`. Compact Parquet bounds must remain valid values of their logical type, which arbitrary prefix truncation cannot guarantee for those annotations.

With `WithEnforceUTF8(true)`, both `DecodeStatisticsMinMax` and `ReadColumnIndex` report malformed text bounds as `ErrUnrenderable`, the first in a `*parquet.TextError`, whose `Column` has only the name in the schema element, and the second in a `*parquet.IndexError`. Null pages have no bounds to validate. Otherwise, invalid footer minimum and maximum bounds are independently treated as absent. A column index containing an invalid bound is ignored in full so malformed metadata cannot be used for page pruning. Bounds with unsupported logical ordering or validation, including `GEOMETRY` and `GEOGRAPHY`, are also treated as absent. Compact bounds for unannotated `BYTE_ARRAY` and `FIXED_LEN_BYTE_ARRAY` columns remain valid raw byte bounds.

## Compression support

| Compression | Supported | Default Level | Library |
| --- | --- | --- | --- |
| `UNCOMPRESSED` | Y | N/A | N/A |
| `SNAPPY` | Y | N/A | `klauspost/compress/snappy` |
| `GZIP` | Y | 6 | `klauspost/compress/gzip` |
| `LZO` | N | N/A | N/A |
| `BROTLI` | Y | 6 | `andybalholm/brotli` |
| `LZ4` | Y | Fast (0) | `pierrec/lz4/v4` |
| `LZ4_RAW` | Y | Fast (0) | `pierrec/lz4/v4` |
| `ZSTD` | Y | 3 | `klauspost/compress/zstd` |

Compression notes:

- Writers default to `SNAPPY`.
- A writer rejects a codec it cannot write, such as `LZO`, at creation before writing any bytes, and again when `SetSchemaFromJSON` sets or replaces the schema.
- Set a file-level codec with `parquet.WithCompressionCodec`.
- Set a per-column codec with a struct tag such as `parquet:"name=col, compression=GZIP"`.
- Set codec-level compression levels with `parquet.WithCompressionLevel(codec, level)`. To override that level for one column, use a tag such as `compression=GZIP:9` in a Go struct, JSON schema, or CSV metadata.
- `LZ4` and `LZ4_RAW` write with the fast compressor by default and at level 0, so a column tag such as `compression=LZ4_RAW:0` can return to it. Levels 1 to 9 select the high-compression compressor at `lz4.Level1` through `lz4.Level9`, and other levels are rejected.
- `LZ4` is deprecated and ambiguous: files in the wild carry either the Hadoop block framing that parquet-mr writes or the framed LZ4 format. Reads accept both, detected from the payload. Writes emit the Hadoop block framing, so a file written with `LZ4` is readable by parquet-mr and Arrow. Use `LZ4_RAW`, which uses raw LZ4 blocks and is the preferred LZ4 variant in the Parquet specification.
- Readers enforce a decoded page size limit, defaulting to 256 MiB, set with `parquet.WithMaxDecompressedSize`.

## CRC page checksums

The Parquet format defines an optional CRC32 field in `PageHeader`. The checksum covers the page data as stored in the file, after compression and any encryption, not the page header itself.

Reader validation is controlled with `parquet.WithCRCMode`.

| Scenario | Strict | Auto (default) | Ignore |
| --- | --- | --- | --- |
| CRC absent in header | Fail | Pass | Pass |
| CRC present and valid | Pass | Pass | Pass |
| CRC present and invalid | Fail | Fail | Pass |

Mode behavior:

- `parquet.CRCIgnore` skips validation, so a damaged page may be read without an error.
- `parquet.CRCAuto` validates CRC when present and passes when absent. A mismatch fails the read with a `*parquet.ChecksumError`.
- `parquet.CRCStrict` requires CRC on every page and validates it.

Writer CRC computation is controlled with `parquet.WithWriteCRC`.

```go
pw, err := parquet.NewWriter[Student](ctx, fw, parquet.WithWriteCRC(true))
```

CRC is computed for data pages, dictionary pages, and dictionary-encoded data pages.

Encrypted pages written with `WithWriteCRC` by hangxie/parquet-go, or by this library up to v0.0.2, carry checksums of the unencrypted data. `CRCAuto` and `CRCStrict` reject them, so read those files with `parquet.WithCRCMode(parquet.CRCIgnore)`.

## Bloom filters

Write a bloom filter for a column with `bloomfilter=true` in a struct tag, JSON schema, or CSV metadata, optionally sized with `bloomfiltersize` (bytes, rounded up to a power of two). Every row group of that column gets a filter of the configured size. For map or list child columns, struct tags use `keybloomfilter` / `valuebloomfilter` (and `keybloomfiltersize` / `valuebloomfiltersize`), while JSON schemas set `bloomfilter=true` on the child node itself.

Reads are per row group. `BloomFilterCheck(ctx, rowGroupIndex, index, value)`, on a `Reader` or `ColumnReader`, probes membership and returns true when the column has no filter, so it answers "might contain" rather than "has a filter". A byte-backed column takes the value as a `string` or a `[]byte`. A value whose width a `FIXED_LEN_BYTE_ARRAY` or `INT96` column cannot hold is an error, whether or not the column has a filter; the width is the file's, which a destination struct declaring another one does not change. `BloomFilterSize(ctx, rowGroupIndex, index)` returns the bitset size in bytes for that row group's filter, or 0 when the column chunk has no filter; it reads the filter header only, never the bitset, which matters because a bitset may be up to 128MB.

Both check the filter header before reading on. A bitset over 128MB, or an algorithm, hash or compression other than the split-block, XXHASH and uncompressed ones the format defines, is an error, as in Arrow and parquet-java. `BloomFilterCheck` also rejects a bitset that runs past the end of the file.

Presence and on-disk size are also readable straight from the footer, without touching the file body: `ColumnMetaData.IsSetBloomFilterOffset` reports presence, and `ColumnMetaData.GetBloomFilterLength`, when the writer sets the optional field, gives the stored length of the Thrift header plus the bitset. Prefer these for whole-file inventories.

Bloom filter state is never reported through the schema, because a filter belongs to a column chunk in one row group rather than to the column. Opening a file therefore reads no bloom filter data at all.

## Non-finite floating point statistics

The Parquet specification treats the two kinds of non-finite value differently in `min`/`max` statistics. Infinities are ordinary values under the column's sort order and are stored as bounds like any other. `NaN` has no position in that ordering, so it is excluded: bounds are computed from non-NaN values only, and a column chunk or page whose non-null values are all `NaN` gets no bounds written at all. A page with no bounds also suppresses the `ColumnIndex` for its column chunk, since `min_values` and `max_values` are required there. This applies to `FLOAT`, `DOUBLE`, and `FLOAT16` columns.
