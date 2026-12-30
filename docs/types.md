# Type system

See [type-mapping.md](type-mapping.md) for the consolidated Go-to-Parquet mapping matrix (nullability, nested LIST/MAP, decimals, timestamps, unsigned integers, binary/text, and VARIANT) and [compatibility.md](compatibility.md) for interoperability with other Parquet libraries.

## Primitive types

| Primitive Type | Inferred Go type |
| --- | --- |
| `BOOLEAN` | `bool` |
| `INT32` | `int32` |
| `INT64` | `int64` |
| `INT96` ([deprecated](https://parquet.apache.org/docs/file-format/types/)) | `[]byte` |
| `FLOAT` | `float32` |
| `DOUBLE` | `float64` |
| `BYTE_ARRAY` | `[]byte` |
| `FIXED_LEN_BYTE_ARRAY` | `[]byte` |

An integer column accepts signed and unsigned Go integer fields with explicit widths of 8, 16, 32, or 64 bits, including named types with those underlying types. The writer checks that each value fits the column.

- A signed value must fit the physical type, which for `INT32` is −2³¹ to 2³¹−1.
- A value above that fits only an unsigned column of the same width, `UINT_32` or `UINT_64`, which stores it as its bit pattern. Such a column takes a negative value only from its own type, `int32` for `UINT_32` and `int64` for `UINT_64`, as that bit pattern; a negative of any other type is out of range.
- A narrow annotation such as `INT_8` or `UINT_16` on an `INT32` column limits the range further, as it does for the CSV and JSON writers. On an `INT64` column the format does not allow it, so it is not checked there, on write or on read.

Reading an integer into an integer field returns an error if the value falls outside the field’s range. For `UINT_32` and `UINT_64` columns, the destination field determines how the reader interprets the stored bits.

- An `any` field or a field of the signed physical type (`int32` or `int64`, respectively) keeps the stored bit pattern.
- Other integer fields receive the unsigned number if it fits. For example, a stored `UINT_32` of -1 reads as 4294967295 into `uint32`, `int64`, or `uint64`.
- A `float32` or `float64` field receives the unsigned number rounded to its precision. The largest `UINT_64` (2⁶⁴−1) rounds to 2⁶⁴ in both float types.

When reading into typed fields:

- A `FLOAT` or `DOUBLE` read into an integer field is truncated toward zero, as a Go conversion does: `1.9` reads as 1, `-1.9` as -1, and `-0.5` as 0 even into an unsigned field.
- The read call returns an error only when the truncated value is outside the field's range, as `256.0` is for a `uint8`, and for NaN or either infinity.
- A `DOUBLE` read into a `float32` field is rounded to its precision. The read call returns an error only when a finite value rounds to an infinity, as `1e300` does. A value slightly above the largest `float32` that rounds down to it reads without an error. NaN and infinities read as themselves.
- An integer read into a `float32` or `float64` field is rounded to its precision without an error.
- Reading an `INT32` or `INT64` column into a string field makes the read call return an error. To get `"A"` from 65, read the integer and use `string(rune(n))`. For `"65"`, format the integer as decimal.

## Logical types

Following Apache Parquet’s [`ConvertedType` compatibility rules](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#convertedtype), readers use `LogicalType` when present and consult `ConvertedType` only when `LogicalType` is absent. Writers must emit `LogicalType` where applicable and the corresponding `ConvertedType` when one exists. If a supplied schema contains conflicting annotations, this writer derives `ConvertedType` from `LogicalType`.

Use `parquet.ValidateSchema` to check a tagged Go struct or pointer, a JSON schema string, CSV metadata (`[]string`), a `*parquet.SchemaHandler` or a raw `[]*format.SchemaElement` without opening a file. It checks the schema declaration, including column names and the effective annotation on each physical type. For example, `INTEGER` permits widths of 8, 16, or 32 on `INT32` and 64 on `INT64`. Each non-root leaf needs a known physical type. For `DECIMAL`, precision must be positive and scale must be between zero and precision, inclusive. Precision is limited to 9 digits for `INT32`, 18 for `INT64`, and the [signed capacity of the declared width](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#decimal) for `FIXED_LEN_BYTE_ARRAY`. Validation errors wrap `parquet.ErrSchemaMismatch`. This check does not inspect row values or compare the schema with a file.

```go
type Row struct {
    X int32 `parquet:"name=x,type=INT32"`
}

for _, schema := range []any{
    Row{},
    `{"Tag":"name=root","Fields":[{"Tag":"name=x,type=INT32"}]}`,
    []string{"name=x,type=INT32"},
} {
    if err := parquet.ValidateSchema(schema); err != nil {
        return err
    }
}
```

Writers reject incompatible annotations before emitting a header or accepting a replacement schema.

Writers and `ValidateSchema` also reject a LIST or MAP group whose levels do not form one, or an annotated root, however the schema is given:

- A LIST is OPTIONAL or REQUIRED and three-level: one REPEATED group, not named `array` or `<list>_tuple`, holding one OPTIONAL or REQUIRED element. The spec's legacy layouts are only for reading old files, and readers disagree on some of them.
- A MAP is OPTIONAL or REQUIRED and holds one REPEATED group of a REQUIRED key and an optional value that is not REPEATED. A `MAP_KEY_VALUE` group outside a MAP counts as a MAP.
- The root carries no annotation.

Readers accept all of them, in files and in read schemas.

Readers can recover data even when `ValidateSchema` reports an incompatible annotation. For [unsupported annotations](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#unsupported-logical-types) in the file or a requested schema, readers use the physical type alone. For example, a field declared `INT32` with logical type `STRING` and converted type `UINT_32` is read as `int32`. For groups with children, readers ignore an extraneous physical type and retain compatible group annotations. The original schema remains in the footer. The reader ignores column indexes and min/max bounds with unreliable ordering. A request for an actual text column with physical type `BYTE_ARRAY` still fails against `INT32`. Malformed schema trees and unreadable data can also prevent recovery.

The string parser also falls back to the physical type for a `TIMESTAMP` without a unit.

Some declarations leave a column's values without a defined meaning, and those are errors rather than fallbacks, in a file and in a read schema built from tags:

- a `DECIMAL` whose precision is not positive or is too large for its physical type, or whose scale is negative or greater than its precision;
- an `INTEGER` whose bit width is not 8, 16, 32 or 64;
- a `FIXED_LEN_BYTE_ARRAY` without a positive length.

A `Reader` that selects such a column of a file fails to open with a `*parquet.ColumnTypeError`, which holds the column's path and matches `parquet.ErrInvalidFile`; opening it with a schema that leaves the column out reads the rest. A `ColumnReader` opens and fails with that error only when it reads the column, so the footer and the other columns stay available.

| Logical Type | Primitive Type | Inferred Go type |
| --- | --- | --- |
| `STRING` (legacy `UTF8`) | `BYTE_ARRAY` | `string` |
| `INT_8` | `INT32` | `int32` |
| `INT_16` | `INT32` | `int32` |
| `INT_32` | `INT32` | `int32` |
| `INT_64` | `INT64` | `int64` |
| `UINT_8` | `INT32` | `int32` |
| `UINT_16` | `INT32` | `int32` |
| `UINT_32` | `INT32` | `int32` |
| `UINT_64` | `INT64` | `int64` |
| `DATE` | `INT32` | `int32` |
| `TIME_MILLIS` | `INT32` | `int32` |
| `TIME_MICROS` | `INT64` | `int64` |
| `TIMESTAMP_MILLIS` | `INT64` | `int64` |
| `TIMESTAMP_MICROS` | `INT64` | `int64` |
| `INTERVAL` | `FIXED_LEN_BYTE_ARRAY` | `[]byte` |
| `DECIMAL` | `INT32`, `INT64`, `FIXED_LEN_BYTE_ARRAY`, `BYTE_ARRAY` | `int32`, `int64`, `[]byte`, `[]byte` |
| `UUID` | `FIXED_LEN_BYTE_ARRAY` | `[]byte` |
| `FLOAT16` | `FIXED_LEN_BYTE_ARRAY` | `[]byte` |
| `UNKNOWN` | `INT32` | `*int32` (always `nil`) |
| `GEOMETRY` | `BYTE_ARRAY` | `[]byte` |
| `GEOGRAPHY` | `BYTE_ARRAY` | `[]byte` |
| `ENUM` | `BYTE_ARRAY` | `string` |
| `JSON` | `BYTE_ARRAY` | `string` |
| `BSON` | `BYTE_ARRAY` | `[]byte` |
| `LIST` | - | slice |
| `MAP` | - | map |

## string versus []byte

The tables above show the types the reader infers. When you supply a Go struct, the same field types work for reading and writing.

| Go field type | Accepted Parquet columns |
| --- | --- |
| `[]byte` | All `BYTE_ARRAY`, `FIXED_LEN_BYTE_ARRAY` (FLBA), and `INT96` columns |
| `string` | Only `BYTE_ARRAY` annotated as `STRING` (legacy `UTF8`), `JSON`, or `ENUM` |

- Named types follow the same rules. For example, `type Label string` works for text, and `type Digest []byte` works for both text and binary data.
- Use `*[]byte` for an optional byte array and `[][]byte` for repeated byte arrays or a list of byte arrays. A nil pointer represents null.
- A `[]uint8` field tagged as `LIST` holds individual integers.
- Binary fields in `MAP` keys use `string`, even in nested structs, because Go requires comparable keys. Binary fields in `MAP` values use `[]byte`.

Column reads, dictionary values, and statistics bounds follow the inferred types. Each byte slice is independently mutable. JSON text keeps its original whitespace and number formatting.

Use `parquet.WithByteSlices(true)` to get text as `[]byte` in inferred rows, columns, dictionaries, and statistics. Explicit struct fields keep their declared types.

See the [byte representation example](../example/byte_representation/byte_representation.go) for typed and inferred reads of the same file.

### Fixed widths

Each value must match the column width exactly. The writer rejects empty slices and values of the wrong length.

| Column | Width in bytes | Schema `length` |
| --- | --- | --- |
| Unannotated FLBA or FLBA with `DECIMAL` | Declared width | Required, positive |
| FLBA with `FLOAT16` | 2 | Omit or set to `2` |
| FLBA with `INTERVAL` | 12 | Omit or set to `12` |
| FLBA with `UUID` | 16 | Omit or set to `16` |
| `INT96` | 12 | Omit |

Struct tags, CSV metadata, and JSON schemas reject an explicit `length=0` for FLBA. When calling `parquet.StrToParquetTypeWithLogical` directly, pass `2` for `FLOAT16` and `16` for `UUID`.

### Text conversion

- `parquet.ConvertToJSONFriendly` and `parquet.ConvertValue` accept both strings and byte slices. They render text as strings and unannotated byte arrays as base64. Interpreted mode renders byte-backed `DECIMAL` values as exact `json.Number` values. Raw mode renders them as base64.
- `CSVWriter.WriteString` and `JSONWriter.Write` expect base64 for unannotated FLBA values. The decoded bytes must match the declared width. See [Value modes](values.md#value-modes).
- `CSVWriter.Write` accepts physical values as `string` or `[]byte` for `BYTE_ARRAY`, FLBA, and `INT96`. Only an untyped `nil` represents null. A nil byte slice represents an empty value.
- `parquet.ParseIntervalString` accepts intervals such as `2 mon 3 day 4.500 sec`. Months and days are unsigned integers. Seconds may include a fraction and are rounded to milliseconds. Unit names start with `mon`, `day`, or `sec`, ignoring case.

## UUID values

A `UUID` column is a `FIXED_LEN_BYTE_ARRAY(16)`. Pass the 16 raw bytes in a `[]byte` field when writing typed rows.

Writers that take string input parse the value instead. `JSONWriter`, `CSVWriter`, and the `parquet.StrToParquetTypeWithLogical` helper accept these textual forms:

| Form | Example |
| --- | --- |
| Canonical dashed | `550e8400-e29b-41d4-a716-446655440000` |
| Undashed hex | `550e8400e29b41d4a716446655440000` |
| Braced | `{550e8400-e29b-41d4-a716-446655440000}` |
| URN | `urn:uuid:550e8400-e29b-41d4-a716-446655440000` |

The writers pass the column's declared width to those helpers themselves; a direct caller has to pass `16`, as noted under [Fixed widths](#fixed-widths).

Any other input fails the write with a `parse UUID` error, including a 38-byte string in some wrapper other than braces such as `[550e8400-e29b-41d4-a716-446655440000]`. A 16-byte binary string is not one of these forms; convert such a value first, for example with `uuid.FromBytes([]byte(v))` and `String()`.

JSON output renders UUID columns as canonical dashed strings, so values read that way can be written back without conversion.

## DECIMAL values

A `DECIMAL` column stores an unscaled integer and a fixed `scale`. Every conversion here carries that integer as a `big.Int`, so a `DECIMAL(38, 2)` stays exact end to end.

`JSONWriter`, `CSVWriter`, and the `parquet.StrToParquetType` helpers parse decimal text at arbitrary precision. Plain (`123.45`) and exponent (`1.2345e2`) forms are both accepted. Digits below the column's scale are rounded half away from zero, the rule SQL engines use when casting to a narrower `DECIMAL`. Bad input fails the write rather than being stored as a different number:

| Input | Error |
| --- | --- |
| More digits than the declared `precision` | `exceeds precision` |
| Too large for the physical type or the column width | `does not fit` |
| Not decimal text, such as `1/2`, `0x10`, or `NaN` | `parse DECIMAL` |

The precision check needs the `DECIMAL` logical type. Every schema built from a struct tag, JSON schema, or CSV metadata entry carries one, so it is skipped only for a caller that passes a bare `convertedtype=DECIMAL` to the helpers. `Writer[T]` over structs and maps stores the unscaled integer as given, checking neither precision nor width, the same way it handles `UUID`.

JSON output is the exact decimal text, trailing zeros included, carried in a `json.Number`. `encoding/json` writes that as a bare number, so a `DECIMAL(38, 2)` reads back as `123456789012345678901234.56` and can be written back unchanged. Decoding into a Go `float64` still yields one, with the rounding that implies.

## TIME values

A `TIME` column holds elapsed time since midnight, so the only legal values are `[0, 24h)`: for `TIME_MILLIS` that is `0` through `86399999`, and `86400000` is already out of range.

`JSONWriter`, `CSVWriter`, and the `parquet.StrToParquetType` helpers accept either a clock string (`23:59:59.999`, `12:34:56.789012345`, or `12:34:56` with no fraction) or a bare count of the column's unit since midnight. A value past the end of the day, or a negative one, fails the write with an `outside [0, 24h)` error, and input that is neither form, `12abc` included, fails with a `parse TIME_MILLIS` error rather than being stored as the digits it happens to start with. `Writer[T]` over structs and maps stores the integer as given, checking nothing, the same way it handles `UUID` and `DECIMAL`.

JSON writers accept numeric TIME values and reject fractional tick counts.

JSON output renders a `TIME` as `HH:MM:SS` with the column's fractional width. An out-of-range value can only come from another writer; the sign applies to the whole value and the hour field grows past 24, so `-1000` reads as `-00:00:01.000` and 25 hours as `25:00:00.000`, neither of which can be written back as a different value.

## TIMESTAMP values

A `TIMESTAMP` column stores a count of milliseconds, microseconds, or nanoseconds since the Unix epoch, and `JSONWriter`, `CSVWriter`, and `parquet.StrToParquetTypeWithLogical` accept either an RFC 3339 timestamp or that bare count. Bare counts must occupy the whole field, so `"123abc"` fails for both logical and legacy converted annotations.

Local timestamps (`isAdjustedToUTC=false`) preserve the input's wall-clock fields. For a local millisecond column, `2023-07-01T00:00:00-07:00`, `2023-07-01T00:00:00Z`, and `2023-07-01T00:00:00` all render as `2023-07-01T00:00:00.000`. For a UTC-adjusted column, the same offset-bearing input renders as `2023-07-01T07:00:00.000Z`, and input without an offset is taken as UTC.

Legacy converted timestamp and time types stand for UTC-adjusted values, as the Parquet specification defines them:

- A field tagged `convertedtype=TIMESTAMP_MILLIS`, `TIMESTAMP_MICROS`, `TIME_MILLIS`, or `TIME_MICROS` is written with a UTC-adjusted logical type. Add `isadjustedtoutc=false` for a local one.
- A local millisecond or microsecond timestamp or time still carries the legacy converted type alongside its local logical type, as the specification requires for older readers. Its logical type decides how it is read. Nanosecond units have no converted type.

`parquet.TIMESTAMP_MILLISToTime`, `parquet.TIMESTAMP_MICROSToTime`, and `parquet.TIMESTAMP_NANOSToTime` return local timestamp fields in `time.UTC`. To interpret those fields in a particular location, construct a `time.Date` with the returned calendar and clock fields and the intended location.

Millisecond and microsecond conversions use the column's own unit rather than scaling through nanoseconds, so `253402300799999` milliseconds reads as `9999-12-31T23:59:59.999Z`, and `1969-12-31T23:59:59.9995Z` is stored as `-1` millisecond. For `TIMESTAMP_NANOS` columns, the string writers reject dates outside the nanosecond range (roughly 1678 through 2262).

`parquet.TimeToTIMESTAMP_MILLIS`, `parquet.TimeToTIMESTAMP_MICROS`, and `parquet.TimeToTIMESTAMP_NANOS` return `(int64, error)`. If the count in the requested unit overflows, the helper returns zero and an error matching `errors.Is(err, strconv.ErrRange)`. Milliseconds and microseconds round down to the start of the tick, including before the epoch. The [all types example](../example/all_types/all_types.go) shows how to handle conversion errors for all three units.

With `adjustedToUTC=true`, the range check applies to the instant. With `false`, it applies to the wall-clock fields interpreted in UTC. The nanosecond range runs from `1677-09-21T00:12:43.145224192Z` through `2262-04-11T23:47:16.854775807Z`. For example, `2262-04-12T00:00:00+01:00` fits as an instant but overflows as a local timestamp.

For `TIMESTAMP` columns, the CSV and JSON writers accept calendar years `0000` through `9999` in timestamp text. MILLIS and MICROS can render years outside that range, but the writers reject the resulting timestamp strings. To write those values back, supply the signed decimal tick count in the column's unit. For example, `10000-01-01T00:00:00.000Z` is `253402300800000` milliseconds or `253402300800000000` microseconds. In JSON, a quoted count preserves every digit even when an intermediate tool uses floating-point numbers.

A `TIMESTAMP` annotation that names no unit, including one whose unit field is set to a member this release does not know, describes nothing about the value, so the column's own `INT64` scan reads it.

## INT96 values

An `INT96` column stores a nanosecond within the day followed by a signed 32-bit Julian day, spanning year -5884323 to 5874898. Both halves are carried whole: JSON output renders the value as an ISO 8601 timestamp with all nine fractional digits, and `JSONWriter`, `CSVWriter`, and `parquet.ParseINT96String` read that form back, including years that are negative or wider than four digits. A year has at least four digits after an optional minus sign, so `0999`, `-0123`, and `10000` are accepted while `999` and `-123` are not.

A timestamp the column cannot hold fails the write rather than being stored as a different one: a day past either end of the range gives an `outside the range an INT96 can hold` error, and a day that does not exist in the year supplied, such as `10001-02-29`, gives an `out of range for February` error. Input that is neither a timestamp nor a bare integer fails with a `parse INT96 timestamp` error. The legacy bare-integer form writes the value as a little-endian 96-bit two's-complement integer, so it must lie in [-2^95, 2^95-1]; anything outside fails with an `outside the signed 96-bit range` error, including the values from 2^95 to 2^96-1 that earlier releases accepted and stored as negative numbers.

## Repetition types

| Repetition Type | Go Declaration | Description |
| --- | --- | --- |
| `REQUIRED` | `V1 int32` with tag `parquet:"name=v1, type=INT32"` | Standard required field |
| `OPTIONAL` | `V1 *int32` with tag `parquet:"name=v1, type=INT32"` | Use a pointer for optional fields |
| `REPEATED` | `V1 []int32` with tag `parquet:"name=v1, type=INT32, repetitiontype=REPEATED"` | Use a slice with `repetitiontype=REPEATED` |

An `OPTIONAL` field (including a `LIST` element or `MAP` value) must be a pointer, including `[]byte`, LIST, MAP, and struct fields; that is the only way the writer can tell a present value from a null. The one exception is a `VARIANT` column, which may also be an interface such as `any`. A writer created from a Go struct rejects any other `OPTIONAL` field, `LIST` element, or `MAP` value. A pointer field, pointer `LIST` element, or pointer `MAP` value in a tagged struct defaults to `OPTIONAL`, and an explicit contradictory repetition tag (`REQUIRED` on a pointer, `REPEATED` on a `LIST` element or `MAP` value, or non-`REQUIRED` on a `MAP` key) is rejected when building the schema. A writer created from a JSON schema, a `*parquet.SchemaHandler`, or a `[]*format.SchemaElement` has no Go type to check, so it writes a non-pointer field as present, never as a null. Readers still accept non-pointer `OPTIONAL` fields, `LIST` elements, and `MAP` values and read a null as the zero value.

A `REPEATED` field is a slice holding one level of elements, and neither the field nor an element can be null:

- The field must be a slice, not a single value or a pointer to one; an empty or nil slice writes no elements.
- An element may be a pointer, such as `[]*int32` or `[]*Struct`, but a nil element fails the write.
- `[]byte` is one value, so a repeated byte array is `[][]byte`.
- A slice of slices such as `[][]int32` needs a LIST.

LIST and REPEATED are different in the Parquet format. Prefer LIST for list data.

The reader uses the logical type when present and falls back to the converted type only when the logical type is absent. The writer emits both annotations when a mapping exists. Nanosecond timestamps have only a logical type, and `INTERVAL` has only a converted type.

The reader recognizes LIST and MAP groups by their annotation and structure.

- For example, a group with logical type `LIST` and converted type `MAP` is read as a LIST.
- A three-level LIST can use any names for its repeated group and element. For example, Athena writes `bag` and `array_element` instead of `list` and `element`. Such a file reads into a Go slice declared with `type=LIST`. Without a schema, it infers as a slice.
- Some repeated groups are the list element itself, not a wrapper, whatever they are named. This applies when the group's only field is itself repeated, or when the group is named `array` or `<list>_tuple`. This is the Parquet spec's legacy rule, and a typed read never skips such a group as a wrapper. It matches the file's repeated field by position when its own schema has one too, so a field read as `l_tuple` can read a file's `array`. The same goes for a repeated field directly under the LIST, whether a leaf or a group of several fields. Without a schema these infer as a struct holding the repeated field, and `parquet.ConvertToJSONFriendly` renders them as a list of that element, so `[{"element":[1,2]},{"element":[3]}]` for a `list` group around a repeated `element`.
- Such an element can itself be a LIST, legacy or three-level, or a MAP. parquet-avro's default layout for nested arrays has a legacy one: `l (LIST) { repeated group array (LIST) { repeated int32 array } }`. Every value, empty inner list and empty map reads, whatever the levels are named, and `parquet.ConvertToJSONFriendly` renders a list of lists, such as `[[1,2],[],[3]]`, or a list of maps.
- Without a schema, a three-level LIST element infers as a slice and a MAP element with a value as a map. A legacy LIST element infers as a struct, as above.
- A MAP's repeated group and its two fields can have any names. The first field is the key and the second the value, whatever they are called. For example, Impala names the repeated group `map`, and some writers use `entries`. Such a file reads into a Go map declared with `type=MAP`. Without a schema it infers as a map.
- A group annotated `MAP_KEY_VALUE` that is not inside a MAP reads as a MAP. Some old writers used that annotation in place of `MAP`, and the spec's backward-compatibility rules accept it.
- A MAP may omit its value, as [MAPs without a value](#maps-without-a-value) describes.

Writers always use the spec's LIST and MAP level names, whatever schema they are given:

- A three-level LIST's repeated group and element are named `list` and `element`.
- A MAP's repeated group and its fields are named `key_value`, `key` and `value`, or just `key_value` and `key` in a MAP without a value.
- A legacy LIST, such as a two-level one or one whose repeated group is named `array` or `<list>_tuple`, is rejected, as [Logical types](#logical-types) describes.
- A MAP annotated `MAP_KEY_VALUE` is written as `MAP`.
- `WithColumnEncrypted` paths use these names too, so a MAP key column is `parquet.ColumnPath{"m", "key_value", "key"}` and a LIST element column is `parquet.ColumnPath{"l", "list", "element"}`.

### MAPs without a value

The spec lets a MAP leave out its value. Go has no map type for keys alone, so:

- Such a MAP reads as a struct holding its repeated group of keys. A struct that spells out the levels, tagged `convertedtype=MAP`, reads and writes one, matching a file's levels by position whatever their names.
- `parquet.ConvertToJSONFriendly` renders it as an array of its keys, such as `{"tags":["a","b"]}`, as PyArrow and Polars read it. `JSONWriter` takes the same array, so its rows round-trip whatever names the schema gives the levels.
- DuckDB and Spark reject such files, and hyparquet reads them as a group of `key_value` structs.

This struct reads and writes a MAP of string keys named `tags`:

```go
type Row struct {
    Tags struct {
        KeyValue []struct {
            Key string `parquet:"name=key, type=BYTE_ARRAY, logicaltype=STRING"`
        } `parquet:"name=key_value, repetitiontype=REPEATED"`
    } `parquet:"name=tags, convertedtype=MAP"`
}
```
