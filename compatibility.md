# Library Compatibility

This document compares how other Parquet libraries across Go, C++, Rust, Java, Python, and JavaScript interoperate with `github.com/parquet-tools/parquet-go`. For Go-to-Parquet type mappings within this library, see [type-mapping.md](type-mapping.md). For CLI and command-line utility compatibility, see [parquet-tools compatibility](https://github.com/hangxie/parquet-tools/blob/main/compatibility.md).

## Contents

- [Verification Environment](#verification-environment)
- [Nullability, Nested Containers, and Integers](#nullability-nested-containers-and-integers)
- [Decimals, Dates, Times, and Timestamps](#decimals-dates-times-and-timestamps)
- [Binary, Text, Fixed-Length, and VARIANT](#binary-text-fixed-length-and-variant)
- [Bidirectional Write Differences](#bidirectional-write-differences)
- [Cross-Library Lossy Round Trips](#cross-library-lossy-round-trips)
- [Schema Interchange Formats](#schema-interchange-formats)
- [Arrow Record Batches](#arrow-record-batches)

## Verification Environment

Files written by `parquet` (covering nullability, nested `LIST`/`MAP`, `MAP` without value, all four `DECIMAL` encodings, `DATE`/`TIME`/`TIMESTAMP`/`INT96`, signed and unsigned integers up to `UINT_64`, binary/text/`JSON`/`ENUM`/`BSON`/`UUID`/`FLOAT16`/`INTERVAL`, and `VARIANT`) were read across nine Parquet libraries, and files written by PyArrow and DuckDB (plus pinned fixtures from `apache/parquet-testing` and `hangxie/parquet-tools`) were read back by `parquet`:

| Library | Language / Engine | Version | Entry points |
| --- | --- | --- | --- |
| `github.com/parquet-tools/parquet-go` | Go | `ac9d6136` | `parquet.CreateFile`, `parquet.OpenFile[any]`, `parquet.OpenFile[T]`, `parquet.ConvertToJSONFriendly` |
| Apache `arrow-go` | Go | `v18.9.0` | `pqarrow.NewFileReader`, `ReadTable` |
| `github.com/parquet-go/parquet-go` | Go | `v0.34.1` | `parquet.NewGenericReader[any]` |
| PyArrow (Apache Arrow C++) | C++ / Python | `27.0.0` | `pyarrow.parquet.read_table`, `pyarrow.parquet.write_table` |
| Apache `arrow-rs` (`parquet` crate) | Rust | `58.4.2` | `ParquetRecordBatchReaderBuilder` |
| Polars | Rust (native) | `2.2.0` | `polars.read_parquet` |
| DuckDB | C++ | `2.0.1` | `read_parquet(...)`, `COPY ... TO ... (FORMAT PARQUET)` |
| Apache Spark (`parquet-java`) | Java (OpenJDK `27.0.1.1`) | `4.3.0` | `spark.read.parquet` |
| `hyparquet` | JavaScript | `1.35.3` | `parquetReadObjects` (default `utf8: true`) |
| `fastparquet` (with pandas `3.1.2`) | Python | `2026.11.0` | `fastparquet.ParquetFile(...).to_pandas()` |

## Nullability, Nested Containers, and Integers

Libraries appear in the same order across all three comparison tables.

| Library | Optional struct / `LIST` / `MAP` | `UNKNOWN` | Nested `LIST` / `MAP` | Non-string `MAP` key | `MAP` without value | Signed / Unsigned (`INT_8`..`UINT_64`) |
| --- | --- | --- | --- | --- | --- | --- |
| Apache `arrow-go` | 3-state preserved | `null` | Exact | Preserved (`int32`) | List of keys | Exact (`int8`..`uint64`) |
| `parquet-go/parquet-go` (`any`) | 3-state preserved | `nil` | Exact | Stringified key | List of keys | Exact values (`int32`/`uint32`/`int64`/`uint64`) |
| PyArrow | 3-state preserved | `null` | Exact | Preserved (`int32`) | List of keys | Exact (`int8`..`uint64`) |
| Apache `arrow-rs` | 3-state preserved | `Null` | Exact | Preserved (`Int32`) | List of keys | Exact (`Int8`..`UInt64`) |
| Polars | 3-state preserved | `Int32` (all null; `Null` with Arrow metadata) | Exact | Preserved (`Int32`) | List of keys | Exact (`Int8`..`UInt64`) |
| DuckDB | 3-state preserved | `"NULL"` | Exact | Preserved (`INTEGER`) | Rejected | Exact (`TINYINT`..`UBIGINT`) |
| Apache Spark | 3-state preserved | `int` (all null) | Exact | Preserved (`int`) | Rejected | Widened (`UINT_8`..`64` -> `smallint`/`int`/`bigint`/`decimal(20,0)`) |
| `hyparquet` | 3-state preserved | `null` | Exact | Stringified key | Struct `{key_value:[{key}]}` | Exact (`UINT_64` as `BigInt`) |
| `fastparquet` | Flattened (loses null struct); errors with `REPEATED`+`UNKNOWN` | `Int32` (all null) | `None` / corrupted | Corrupted values | `None` | Exact (`int8`..`uint64`) |

## Decimals, Dates, Times, and Timestamps

| Library | `DECIMAL` (`INT32` / `INT64` / `FLBA` / `BA`) | `DATE` | `TIME` (`ms` / `us` / `ns`) | `TIMESTAMP` (`ms` / `us` / `ns`, UTC vs local) | `INT96` |
| --- | --- | --- | --- | --- | --- |
| Apache `arrow-go` | Exact (all 4) | `date32` | Exact (`ms`/`us`/`ns`) | Exact (`ms`/`us`/`ns`, UTC & local) | `timestamp[ns, tz=UTC]` |
| `parquet-go/parquet-go` (`any`) | `INT32`->`float32`; `INT64`->`float64`; `FLBA`/`BA`->`*big.Float` | Raw `int32` days | Raw `int32`/`int64` ticks | Raw `int64` ticks | `deprecated.Int96` |
| PyArrow | Exact (all 4) | `date32` | Exact (`ms`/`us`/`ns`) | Exact (`ms`/`us`/`ns`, UTC & local) | `timestamp[ns]` (naive) |
| Apache `arrow-rs` | Exact (`Decimal128`, all 4) | `Date32` | Exact (`ms`/`us`/`ns`) | Exact (`ms`/`us`/`ns`, UTC & local) | `Timestamp(ns, None)` |
| Polars | Exact (all 4) | `Date` | `Time` (no TZ; Python truncates `ns`) | Exact (Python truncates `ns`) | `Datetime(ns, None)` |
| DuckDB | Exact (all 4) | `DATE` | `TIME` / `TIMETZ` / `TIME_NS` | Exact (Python fetch uses session TZ and truncates `ns`) | `TIMESTAMP` |
| Apache Spark | Exact (all 4) | `date` | Rejected | `ms`/`us` (`timestamp` & `timestamp_ntz`); `ns` rejected | `timestamp` |
| `hyparquet` | Lossy (JS `Number` / float64) | JS `Date` | Raw `Number` / `BigInt` | Lossy (JS `Date`: ms-only, UTC) | Lossy (JS `Date`: ms-only, UTC) |
| `fastparquet` | Lossy (`float64`) | `datetime64[ns]` (`1677..2262`) | `timedelta64` (`ms`/`us`); `ns` raw `int64` | Lossy (drops UTC vs local) | `datetime64[ns]` |

## Binary, Text, Fixed-Length, and VARIANT

All nine libraries read `STRING` (legacy `UTF8`) identically as UTF-8 text.

| Library | `BYTE_ARRAY` | `JSON` | `ENUM` | `BSON` | `FLBA` | `UUID` | `FLOAT16` | `INTERVAL` | `VARIANT` |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Apache `arrow-go` | `binary` | `binary` | `binary` | `binary` | `fixed_size_binary` | `extension<arrow.uuid>` | `float16` | `fixed_size_binary[12]` | Decoded (`extension`; `[[]]` `ValueStr` -> `[null]`) |
| `parquet-go/parquet-go` (`any`) | `string` | Parsed map/slice | `string` | `string` | `[]byte` | `[]byte` | `[]byte` | `[]byte` | Decoded top/`LIST`; `MAP` raw struct |
| PyArrow | `binary` | `extension<arrow.json>` | `binary` | `binary` | `fixed_size_binary` | `extension<arrow.uuid>` | `halffloat` | `fixed_size_binary[12]` | Physical struct |
| Apache `arrow-rs` | `Binary` | `Utf8` | `Binary` | `Binary` | `FixedSizeBinary` | `FixedSizeBinary(16)` | `Float16` | `Interval(DayTime)` (drops months) | Physical struct |
| Polars | `Binary` | `Binary` | `String` | `Binary` | `Binary` | `Binary` | `Float16` | Panics (needs env flag) | Rejected |
| DuckDB | `BLOB` | `JSON` | `VARCHAR` | Rejected | `BLOB` | `UUID` | `FLOAT` (`float32`) | `INTERVAL` (30d/mo in Python) | Decoded (SQL `NULL` collapses absent/`0x00`) |
| Apache Spark | `binary` | `string` | `string` | `binary` | `binary` | Rejected | Rejected | Rejected | Decoded if `specification_version=1`; rejected otherwise |
| `hyparquet` | UTF-8 string (`utf8:false` for bytes) | Parsed JS value | `string` | Rejected | `Uint8Array` | Dashed string | `Number` | Rejected | Decoded (`null` collapses absent/`0x00`) |
| `fastparquet` | `bytes` | Parsed dict/list | `bytes` | Fails (needs `bson` pkg) | Strips trailing `0x00` | `bytes` | `bytes` | Fails | Flattened + Thrift warning |

## Bidirectional Write Differences

- **PyArrow `DECIMAL`:** PyArrow writes `pa.decimal32(9, 2)` and `pa.decimal64(18, 4)` using `FIXED_LEN_BYTE_ARRAY(4)` and `FIXED_LEN_BYTE_ARRAY(8)` rather than `INT32`/`INT64` (DuckDB writes `INT32`/`INT64`). `parquet.Reader[any]` and `parquet.ConvertToJSONFriendly` read both transparently, but a typed Go struct declaring `int32`/`int64` expects the integer physical type.
- **DuckDB shredded `VARIANT`:** DuckDB writes shredded `VARIANT` columns (`metadata`/`value`/`typed_value`), which `parquet` reads and reconstructs accurately.
- **Spark `VARIANT` spec version:** Spark `4.3.0` rejects `type=VARIANT` unless `logicaltype=VARIANT, logicaltype.specification_version=1` is set on the struct tag (`Unrecognized Parquet type: VARIANT(0)`).

## Cross-Library Lossy Round Trips

| Area | Library | What loses information | Mitigation |
| --- | --- | --- | --- |
| `DECIMAL` physical type | PyArrow -> typed Go | PyArrow writes `decimal32`/`decimal64` as `FLBA(4)`/`FLBA(8)` instead of `INT32`/`INT64`. | Use `parquet.Reader[any]` or match the file's physical type. |
| `DECIMAL` precision | `parquet-go/parquet-go` (`any`) | `INT32` decimals convert to `float32` (24-bit) and `INT64` decimals to `float64` (53-bit); binary decimals use `*big.Float`. | Use typed decimal readers (`arrow-go`, PyArrow, `arrow-rs`, Polars, DuckDB, Spark, or `parquet`). |
| `DECIMAL` precision | `hyparquet`, `fastparquet` | Default reads convert all decimals to 64-bit floats, losing precision past 53 bits. | Use exact decimal readers (`arrow-go`, PyArrow, `arrow-rs`, Polars, DuckDB, Spark, or `parquet`). |
| `INTERVAL` months | `arrow-rs` | Mapped to `Interval(DayTime)`, dropping the 32-bit month component. | Read the raw 12-byte `FIXED_LEN_BYTE_ARRAY` when months matter. |
| `VARIANT` null states | DuckDB, `hyparquet` | Absent `OPTIONAL VARIANT` and present `0x00` null collapse into a single `NULL`/`null`. | Do not rely on absent-vs-encoded-null across those engines. |
| `VARIANT` spec version | Spark (`parquet-java`) | Spark `4.3.0` rejects `VARIANT` without `specification_version=1`. | Add `logicaltype=VARIANT, logicaltype.specification_version=1` when writing for Spark. |
| `BYTE_ARRAY` and `TIMESTAMP` | `hyparquet` | Default `utf8: true` corrupts non-UTF-8 `BYTE_ARRAY`; JS `Date` drops sub-ms digits and local-vs-UTC. | Pass `utf8: false` for binary columns; avoid JS `Date` for us/ns or local timestamps. |
| `FLBA`, `TIMESTAMP`, `DATE` | `fastparquet` | Strips trailing `0x00` bytes on FLBA, drops timestamp timezone, and overflows `DATE` outside 1677–2262. | Prefer `arrow-go`, PyArrow, `arrow-rs`, Polars, or DuckDB for cross-library round trips. |

## Schema Interchange Formats

A schema can leave a Parquet file as text or JSON and be turned back into a Parquet schema by another implementation. Each format below was exported from 32 reference footers with an implementation's own exporter, read back with its own importer, and written to a new footer for comparison. The footers cover every physical type, every logical type, all three repetitions, standard and legacy `LIST` and `MAP` layouts, and field IDs on every node.

| Format | Exporter and importer tested | Field IDs | Repetition | Logical annotations |
| --- | --- | --- | --- | --- |
| Parquet message syntax | parquet-java `1.17.0`: `MessageType.toString`, `MessageTypeParser` | Kept | Kept | All kept |
| Parquet message syntax | `arrow-rs` `60.3.0`: `print_schema`, `parse_message_type` | Printed as `[1]`, which its own parser refuses | Kept | Kept, except that its parser refuses `GEOMETRY`, `GEOGRAPHY`, and `VARIANT` with parameters |
| Avro schema JSON | parquet-java `1.17.0`: `AvroSchemaConverter`, Avro `1.12.1` | Dropped | `REPEATED` fields become `LIST` | Drops integer widths and signs, `DECIMAL` on `INT32`/`INT64`, nanoseconds, UTC flag of `TIME`, `ENUM`, `JSON`, `BSON`, `FLOAT16`, `UNKNOWN`, `VARIANT`, and geospatial types |
| Spark schema JSON | Spark `4.3.0`: `StructType.json`, `StructType.fromJson` | Dropped on export; imported from `parquet.field.id` metadata | Every column becomes `OPTIONAL`; `REPEATED` fields become `LIST` | Drops `ENUM`, `JSON`, `BSON`, and `UNKNOWN`; widens unsigned integers; turns milliseconds into microseconds; refuses `FLOAT16`, `UUID`, `INTERVAL`, `TIME`, and nanoseconds |
| Arrow IPC schema | PyArrow `27.0.0`, `arrow-go` `v18.9.0`, `arrow-rs` `60.3.0` | Kept, except on the repeated group inside `LIST` and `MAP` | `REPEATED` fields become `LIST` | Drops `ENUM`, `BSON`, and the UTC flag of `TIME`; `INT96` becomes a nanosecond `TIMESTAMP`; `JSON`, `VARIANT`, and geospatial types depend on the implementation |

- **Best format:** Parquet message syntax is the only one that describes the Parquet schema itself. The Avro, Spark, and Arrow formats describe an engine's own types, so physical types, legacy layouts, and annotations change on the way back.
- **Dialects:** `arrow-rs` parses parquet-java's text, including field IDs. parquet-java refuses `arrow-rs` text that has field IDs, `BYTE_ARRAY` (it expects `binary`), or `VARIANT`. Exchange parquet-java's dialect.
- **Column names:** message syntax has no quoting, so neither parser reads back a name with a space or any of `;`, `,`, `=`, `(`, and `{`; `arrow-rs` cuts `a=b` to `a` without an error. Avro also refuses dots, hyphens, and a leading digit.
- **Display only:** PyArrow, `arrow-go`, `parquet-go/parquet-go`, and DuckDB's `parquet_schema` show a Parquet schema but have no parser for what they show. In Go, `fraugster/parquet-go` `v0.12.0` has a parser, but it refuses `INTEGER`, `FLOAT16`, `VARIANT`, and field IDs on groups.
- **Settings:** Avro ran with `parquet.avro.write-old-list-structure=false`, `parquet.avro.add-list-element-records=false`, `parquet.avro.write-parquet-uuid=true`, and `parquet.avro.readInt96AsFixed=true`; Spark with `spark.sql.parquet.outputTimestampType=TIMESTAMP_MICROS` and field ID reads and writes enabled; `arrow-rs` with the `variant_experimental`, `geospatial`, and `arrow_canonical_extension_types` features.

This module reads and writes none of these formats. Its own [JSON schema](README.md#json-schema) also carries per-column encoding, compression, and statistics options, which none of them can express. Exporting message syntax for other tools is a job for a command-line tool such as [parquet-tools](https://github.com/hangxie/parquet-tools).

## Arrow Record Batches

This module does not write Arrow record batches. A program that already holds Arrow data can write it with `pqarrow.NewFileWriter` from `arrow-go`, and `parquet` reads the result. With `arrow-go` `v18.9.0`, that writer converts `Date64` milliseconds to days, refuses a batch whose columns differ from its schema in count, order, name, type, unit, or nullability, and refuses any batch after `Close`. It panics on a `nil` batch and writes a null in a non-nullable column as `0`, so check for both first.

Importing `arrow-go`'s array types next to this module raises a small program from 9 to 16 dependency modules and from 13.0 MB to 17.6 MB, a cost every user would pay if the root module accepted Arrow batches.
