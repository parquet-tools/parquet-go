# Go-to-Parquet Type Mapping Matrix

This document summarizes Go-to-Parquet mappings in `github.com/parquet-tools/parquet-go` across struct tags, inferred `parquet.Reader[any]` reads, typed `parquet.Reader[T]` / `parquet.Writer[T]` calls, and `parquet.ConvertToJSONFriendly`, alongside Go round-trip boundaries and the pinned fixtures verified in `make test`. Detailed per-type rules live in [README.md](README.md#type-system), and library interoperability with other Parquet implementations lives in [compatibility.md](compatibility.md).

## Contents

- [Nullability and Repetition](#nullability-and-repetition)
- [Nested LIST and MAP](#nested-list-and-map)
- [Decimals](#decimals)
- [Dates, Times, Timestamps, and INT96](#dates-times-timestamps-and-int96)
- [Signed and Unsigned Integers](#signed-and-unsigned-integers)
- [Binary, Text, and Fixed-Length Logical Types](#binary-text-and-fixed-length-logical-types)
- [VARIANT](#variant)
- [Lossy Go Round Trips](#lossy-go-round-trips)
- [Pinned Upstream Fixtures](#pinned-upstream-fixtures)

## Nullability and Repetition

See [Repetition Types](README.md#repetition-types) and [Go Struct Tags](README.md#go-struct-tags) for schema construction rules. In tagged structs, pointer fields, pointer `LIST` elements, and pointer `MAP` values default to `OPTIONAL` and cannot be tagged `REQUIRED`. With a separate `REQUIRED` schema (e.g. `parquet.WithSchema`), a nil pointer or nil map value fails `Write`.

| Parquet shape | Go struct write type | `Reader[any]` inferred type | `ConvertToJSONFriendly` | Absent vs empty / null preservation |
| --- | --- | --- | --- | --- |
| `REQUIRED` scalar | `T` | `T` | scalar value | Always present. |
| `REQUIRED` struct | `S` | `struct{...}` | object | Always present; individual child fields follow their own repetition. |
| `REQUIRED` `LIST` | `[]E` (or `[]*E` for `OPTIONAL` elements) | `[]E` (or `[]*E`) | array (`[]` when empty) | Always present; `nil` and empty `[]E{}` both write an empty list (`[]`). Pointer elements preserve `null` elements. |
| `REQUIRED` `MAP` | `map[K]V` (or `map[K]*V` for `OPTIONAL` values) | `map[K]V` (or `map[K]*V`) | object (`{}` when empty) | Always present; `nil` and empty `map[K]V{}` both write an empty map (`{}`). Pointer values preserve `null` values. |
| `OPTIONAL` scalar | `*T` | `*T` | value or `null` | Distinguishes `nil` from zero (`0`, `""`, `false`). Reading into non-pointer `T` collapses `nil` to zero. |
| `OPTIONAL` struct | `*S` | `*struct{...}` | object or `null` | Preserves all three states: `nil` struct, non-nil struct with all-nil children (`{"a":null}`), and populated struct. |
| `OPTIONAL` `LIST` | `*[]E` (or `*[]*E` for `OPTIONAL` elements) | `*[]E` (or `*[]*E`) | array or `null` | Preserves all three states: `nil` list (`null`), `&[]*E{}` (`[]`), and list with null elements (`[null,42]`). |
| `OPTIONAL` `MAP` | `*map[K]V` (or `*map[K]*V` for `OPTIONAL` values) | `*map[K]V` (or `*map[K]*V`) | object or `null` | Preserves all three states: `nil` map (`null`), `&map[K]*V{}` (`{}`), and map with null values (`{"a":null}`). |
| `REPEATED` field | `[]E` (not `*[]E`, not `[]byte`) | `[]E` | array (`[]` when empty) | **Lossy:** `nil` slice and empty `[]E{}` both write 0 elements and read back as a `nil` slice (`[]` in JSON). Nil elements in `[]*E` fail `Write`. |
| `UNKNOWN` (`OPTIONAL INT32`) | `*int32` (must be `nil`) | `*int32` | `null` | Always null in valid files; any non-nil value fails `Write`. |

## Nested LIST and MAP

Go struct tags carry only one level of `key*` / `value*` attributes, so direct `LIST`-of-`LIST`, `LIST`-of-`MAP`, `MAP`-of-`LIST`, and `MAP`-of-`MAP` schemas require a JSON schema (or `*parquet.SchemaHandler`) or wrapper structs. See [Repetition Types](README.md#repetition-types) for legacy `LIST` handling and canonical write names.

| Parquet shape | How to declare for write | `Reader[any]` inferred type | `ConvertToJSONFriendly` | Notes |
| --- | --- | --- | --- | --- |
| `LIST` of struct | Struct tag `type=LIST` on `[]*Item` | `[]*struct{...}` | `[{"id":1},null]` | Pointer elements preserve null struct elements. |
| `LIST` of `LIST` | JSON schema with `parquet.WithSchema` on `[][]*int32` | `[][]*int32` | `[[1,null],[]]` | Preserves empty inner lists and null elements. |
| `LIST` of `MAP` | JSON schema on `[]map[string]*int32` | `[]map[string]*int32` | `[{"k":1,"n":null},{}]` | Preserves empty maps and null values. |
| `MAP` of `LIST` | JSON schema on `map[string][]*int32` | `map[string][]*int32` | `{"nums":[10,null],"empty":[]}` | Preserves empty lists and null elements. |
| `MAP` of `MAP` | JSON schema on `map[string]map[string]*int32` | `map[string]map[string]*int32` | `{"outer":{"inner":3}}` | Use `*map[K]*V` when inner maps can be null vs empty. |
| Non-string `MAP` key | Struct tag `type=MAP, keytype=INT32, ...` on `map[int32]string` | `map[int32]string` | `{"-2":"neg","1":"one"}` | Go preserves typed keys; JSON stringifies map keys. |
| Binary `MAP` key | `map[string]V` (Go requires comparable keys) | `map[string]V` | string or base64 key | Binary keys stay in Go `string` even for unannotated `BYTE_ARRAY`. |
| `MAP` without value | Struct spelling out `key_value`/`key` with `convertedtype=MAP` | `struct{Key_value []struct{Key K}}` | `["tag1","tag2"]` | Matches levels by position on read; `JSONWriter` accepts the array form. |
| Legacy 2-level / non-standard `LIST` | Read-only (writers reject legacy layouts and emit `list`/`element`) | `[]E` for 3-level aliases; wrapper struct for legacy 2-level | array of elements / element structs | Reads Athena (`bag`/`array_element`), `old_list_structure.parquet`, and nested Avro legacy lists. |

When pairing a Go struct with a JSON schema via `parquet.WithSchema`, set `inname=` on fields whose Go identifier differs from the title-cased external name (for example `name=list_of_map, inname=ListOfMap`), or write rows as `map[string]any` keyed by external name.

## Decimals

See [DECIMAL Values](README.md#decimal-values) for precision, rounding, and text-writer rules.

| Physical type | Precision limit | Go struct type | `Reader[any]` inferred type | `ConvertToJSONFriendly` | Notes |
| --- | --- | --- | --- | --- | --- |
| `INT32` | `1..9` | `int32` (unscaled) | `int32` | exact `json.Number` (`123.45`) | Unscaled signed integer. |
| `INT64` | `1..18` | `int64` (unscaled) | `int64` | exact `json.Number` (`12345678901234.5678`) | Unscaled signed integer. |
| `FIXED_LEN_BYTE_ARRAY(n)` | signed capacity of `n` bytes (`38` for 16 bytes) | `[]byte` (big-endian two's complement, length `n`) | `[]byte` | exact `json.Number` | Must match declared width `n` on write. |
| `BYTE_ARRAY` | positive | `[]byte` (big-endian two's complement) | `[]byte` | exact `json.Number` | Variable-length two's complement; text writers emit minimal bytes, while `Writer[T]` writes `[]byte` as given. |

`Reader[any]` returns the physical `int32`, `int64`, or `[]byte` without applying `scale`; use `parquet.ConvertDecimalValue` or `parquet.ConvertToJSONFriendly` for scaled values.

## Dates, Times, Timestamps, and INT96

See [TIME Values](README.md#time-values), [TIMESTAMP Values](README.md#timestamp-values), and [INT96 Values](README.md#int96-values) for range, parsing, and timezone helper details.

| Logical / physical type | Physical type | Go struct type | `Reader[any]` inferred type | `ConvertToJSONFriendly` | Range and timezone notes |
| --- | --- | --- | --- | --- | --- |
| `DATE` | `INT32` | `int32` (days since 1970-01-01) | `int32` | `"YYYY-MM-DD"` for years `0000..9999`, numeric day count outside | Out-of-range years stay numeric so JSON/CSV round trips remain writable. |
| `TIME` (`MILLIS`) | `INT32` | `int32` (ms since midnight) | `int32` | `"HH:MM:SS.mmm"` | JSON text omits timezone regardless of `isAdjustedToUTC`. |
| `TIME` (`MICROS`, `NANOS`) | `INT64` | `int64` (us / ns since midnight) | `int64` | `"HH:MM:SS.uuuuuu"` / `".nnnnnnnnn"` | `TIME_NANOS` has no `ConvertedType`. |
| `TIMESTAMP` (`MILLIS`, `MICROS`) UTC | `INT64` | `int64` (epoch units) | `int64` | RFC 3339 with `Z` | Emits both `LogicalType` and `ConvertedType`. |
| `TIMESTAMP` (`MILLIS`, `MICROS`) local | `INT64` | `int64` (wall-clock epoch units) | `int64` | ISO 8601 without `Z` | Emits local `LogicalType` plus legacy `ConvertedType` per spec; `LogicalType` takes precedence on read. |
| `TIMESTAMP` (`NANOS`) UTC / local | `INT64` | `int64` (epoch ns) | `int64` | RFC 3339 with `Z` / ISO 8601 without `Z` | No `ConvertedType`. Go `time.Time` helpers and text writers cover `1677-09-21` to `2262-04-11`. |
| `INT96` (deprecated) | `INT96` (12 bytes) | `[]byte` (len 12) | `[]byte` | ISO 8601 UTC with 9 fractional digits | Signed `int32` Julian day spans year `-5884323` to `5874898`. |

## Signed and Unsigned Integers

See [Primitive Types](README.md#primitive-types) for range checking and cross-width read conversions.

| Logical type | Physical type | Go struct write types | `Reader[any]` inferred type | `ConvertToJSONFriendly` | Sign notes |
| --- | --- | --- | --- | --- | --- |
| `INT_8`, `INT_16`, `INT_32` | `INT32` | Fixed-width int fitting range | `int32` | signed JSON integer | Narrow annotations (`INT_8`, `INT_16`) are enforced on `INT32` writes. |
| `INT_64` | `INT64` | Fixed-width int fitting range | `int64` | signed JSON integer | Plain `int`/`uint`/`uintptr` are rejected at schema build. |
| `UINT_8`, `UINT_16` | `INT32` | `uint8`/`uint16` (or wider fitting `[0, 2^w-1]`) | `int32` | unsigned JSON integer (`uint8`/`uint16`) | Fits inside positive `int32`, so signed and unsigned views match. |
| `UINT_32` | `INT32` | `uint32` (or `int32` bit pattern; wider fitting `[0, 2^32-1]`) | `int32` (raw bits: `MaxUint32` is `-1`) | `uint32` (`4294967295`) | Typed reads into `uint32`/`int64`/`uint64` decode unsigned; `int32` and `any` keep raw bits. |
| `UINT_64` | `INT64` | `uint64` (or `int64` bit pattern) | `int64` (raw bits: `MaxUint64` is `-1`) | `uint64` (`18446744073709551615`) | Typed reads into `uint64` decode unsigned; `int64` and `any` keep raw bits. |

## Binary, Text, and Fixed-Length Logical Types

See [string versus `[]byte`](README.md#string-versus-byte), [BSON Values](README.md#bson-values), and [UUID Values](README.md#uuid-values) for Go field rules and `WithByteSlices(true)`.

| Logical / physical type | Physical type | Accepted Go struct types | `Reader[any]` inferred type | `ConvertToJSONFriendly` | Notes |
| --- | --- | --- | --- | --- | --- |
| Unannotated `BYTE_ARRAY` | `BYTE_ARRAY` | `[]byte` (not `string`, except `MAP` keys) | `[]byte` | base64 string | Arbitrary bytes; not UTF-8 checked. |
| `STRING` (legacy `UTF8`) | `BYTE_ARRAY` | `string` or `[]byte` | `string` (`[]byte` with `WithByteSlices(true)`) | UTF-8 JSON string | Optional UTF-8 validation via `parquet.WithEnforceUTF8(true)`. |
| `JSON` | `BYTE_ARRAY` | `string` or `[]byte` | `string` | raw JSON text string | Preserves original whitespace and number formatting. |
| `ENUM` | `BYTE_ARRAY` | `string` or `[]byte` | `string` | UTF-8 string | Treated as text like `STRING`. |
| `BSON` | `BYTE_ARRAY` | `[]byte` | `[]byte` | canonical Extended JSON string | Invalid or empty BSON makes `ConvertToJSONFriendly` return `parquet.ErrUnrenderable` with no output; `parquet.ConvertValue` returns a base64 / `"{}"` fallback alongside the error. |
| Unannotated `FIXED_LEN_BYTE_ARRAY(n)` | `FIXED_LEN_BYTE_ARRAY(n)` | `[]byte` (exact length `n`) | `[]byte` | base64 string | Writer enforces exact length `n`. |
| `UUID` | `FIXED_LEN_BYTE_ARRAY(16)` | `[]byte` (len 16) | `[]byte` | canonical dashed UUID string | `JSONWriter` and `CSVWriter` accept dashed UUID strings. |
| `FLOAT16` | `FIXED_LEN_BYTE_ARRAY(2)` | `[]byte` (len 2, IEEE 754 LE) | `[]byte` | float number (or string for NaN/Inf) | Exact IEEE-754 half-precision tie-to-even conversion in text writers. |
| `INTERVAL` | `FIXED_LEN_BYTE_ARRAY(12)` | `[]byte` (len 12: months, days, ms LE) | `[]byte` | `"M mon D day S.mmm sec"` | Three unsigned 32-bit little-endian components. |

## VARIANT

Writers emit unshredded `VARIANT` groups (`REQUIRED` `metadata` and `value` `BYTE_ARRAY` children) and reject shredded schemas at construction time; readers decode both unshredded and shredded `VARIANT` groups. See [Reading Values](README.md#reading-values) for optional VARIANT null-state details and conflict rules.

| Go type | Direction | Absent column | Present VARIANT null (`0x00`) | Value |
| --- | --- | --- | --- | --- |
| `any` (`REQUIRED`) | Read & write | N/A | `nil` | decoded Go value |
| `*any` (`OPTIONAL`) | Read & write (`Reader[any]` default) | `nil` pointer | non-nil pointer to `nil` | non-nil pointer to decoded value |
| `*parquet.Variant` (`OPTIONAL`) | Read & write | `nil` pointer | `&parquet.Variant{Metadata: metadata, Value: []byte{0x00}}` | raw encoded `&parquet.Variant` |
| `parquet.Variant` (`OPTIONAL`) | Read-only (struct writers require pointer) | `parquet.Variant{}` | `parquet.Variant{Metadata: metadata, Value: []byte{0x00}}` | raw encoded `parquet.Variant` |
| Untagged struct / pointer | Write-only (readers accept only `any`, `parquet.Variant`, and their pointers) | `nil` (if pointer) | N/A | encoded as VARIANT object; `parquet`-tagged structs are refused at schema build |
| `REPEATED` `[]any`, `[]parquet.Variant` | Read & write | 0 elements | element encoding `0x00` | slice of VARIANT values (`[]byte` and `[]int` refused at schema build) |
| `REPEATED` `[][]byte` (or other typed slices) | Write-only | 0 elements | N/A | each element encoded as a VARIANT value; read back as `[]any` or `[]parquet.Variant` |
| `LIST` / `MAP` of `any` or `parquet.Variant` | Read & write | `nil` / empty container | element/value encoding `0x00` | container of VARIANT values (other element/value types are write-only) |

## Lossy Go Round Trips

| Area | What loses information | Cause | Mitigation |
| --- | --- | --- | --- |
| `REPEATED` slice | `nil` vs empty `[]T{}` | Parquet `REPEATED` encodes both as 0 elements. | Use `OPTIONAL LIST` (`*[]*T`) when null vs empty matters. |
| Non-pointer `OPTIONAL` read | `nil` vs zero value (`0`, `""`, `false`, `Variant{}`) | Go value types cannot represent null. | Read `OPTIONAL` columns into pointer fields (`*T`). |
| `Reader[any]` on `UINT_32`/`UINT_64` | Sign interpretation (`MaxUint32` -> `-1`) | Inferred struct uses physical `int32`/`int64`. | Read into typed `uint32`/`uint64` or call `parquet.ConvertIntegerLogicalValue` / `parquet.ConvertToJSONFriendly`. |
| `Reader[any]` on `DECIMAL` / `DATE` / `TIME` / `TIMESTAMP` | Logical scaling and units | Inferred struct uses physical `int32`/`int64`/`[]byte`. | Read schema annotations or use `parquet.ConvertValue` / `parquet.ConvertToJSONFriendly`. |
| `UINT_64` / `INT_64` via float or JSON | Precision above 2^53 | IEEE-754 `float64` has 53 bits of significand. | Decode JSON with `UseNumber()` or stay in typed `uint64`/`int64`. |
| `TIME` in JSON text | `isAdjustedToUTC` flag | JSON renders `HH:MM:SS.fff` with no `Z`. | Preserve schema metadata rather than inferring UTC from text. |
| Out-of-range `TIMESTAMP` in JSON/CSV text | Years outside `0000..9999` | Text writers reject ISO strings outside 4-digit years. | Supply the signed integer tick count in the column's unit. |
| `VARIANT` through `any` | `DATE` (years `0000..9999`), `TIME`, `TIMESTAMP`, `DECIMAL`, `UUID`, and `BINARY` | `parquet.ConvertVariantValue` preserves `int8`, `int16`, `int32`, `int64`, `float32`, `float64`, `bool`, and `nil`, but decodes those logical types and `BINARY` (as base64) into plain `string` values, making them indistinguishable from strings on re-encode. | Read and write as `parquet.Variant` / `*parquet.Variant` to preserve encoded bytes. |

## Pinned Upstream Fixtures

The test suite verifies representative mappings against upstream fixtures downloaded by `make testdata` from the commits pinned in [Makefile](Makefile):

| Fixture | Origin | Coverage |
| --- | --- | --- |
| `nullable.impala.parquet` | `apache/parquet-testing` | Nullability across primitives, optional structs, lists, and maps |
| `nested_lists.snappy.parquet`, `nested_maps.snappy.parquet` | `apache/parquet-testing` | Multi-level nested `LIST` and `MAP` |
| `map_no_value.parquet` | `apache/parquet-testing` | Key-only `MAP` without value column |
| `old_list_structure.parquet` | `apache/parquet-testing` | Legacy 2-level `LIST` layout |
| `int32_decimal.parquet`, `int64_decimal.parquet`, `fixed_length_decimal.parquet`, `byte_array_decimal.parquet` | `apache/parquet-testing` | All four `DECIMAL` physical encodings |
| `int96_from_spark.parquet` | `apache/parquet-testing` | Spark `INT96` timestamps |
| `binary.parquet`, `json.parquet`, `bson.parquet` | `apache/parquet-testing` | Binary, `JSON`, and `BSON` byte arrays |
| `shredded_variant/*` (137 cases) | `apache/parquet-testing` | Unshredded and shredded `VARIANT` primitives, objects, arrays, and null states |
| `all-types.parquet` | `hangxie/parquet-tools` | Signed/unsigned integers (`INT_8`..`UINT_64`), dates, times, timestamps, decimals, `UUID`, `FLOAT16`, `INTERVAL`, `ENUM`, `JSON`, `BSON`, `INT96` |
