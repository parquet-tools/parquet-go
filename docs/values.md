# Value conversion

## Reading values

`parquet.ConvertValue` renders a column value for output, taking the schema element and the same options the write path does:

```go
rendered, err := parquet.ConvertValue(v, schemaElement)
```

A value the column cannot render is reported rather than replaced, each error wrapping `parquet.ErrUnrenderable`: BSON that does not parse or is empty, bytes the requested geospatial rendering cannot be produced from, and a `UUID`, `FLOAT16`, `INTERVAL` or `INT96` whose width is not the one the format fixes. Only the geospatial renderings that read the bytes can fail that way, `GeospatialModeGeoJSON` and `GeospatialModeHybrid`, since `GeospatialModeHex` and `GeospatialModeBase64` render any bytes; a value that is not bytes at all is reported whichever of them is selected. GeoJSON has no M ordinate, so an ISO geometry carrying one is among the bytes those two cannot read. An integer outside the range its annotation declares is reported in both modes: raw mode cannot write it back, and interpreted mode renders it by wrapping it into the annotation's width, so a `UINT_8` column holding 256 reads as 0. Both modes also report a `FIXED_LEN_BYTE_ARRAY` whose width is not the schema element's `type_length`, since no column of that width can hold it; interpreted mode returns the base64 or decimal it rendered alongside the error. A column annotated as text is carried verbatim in both directions and measured in neither. A number-backed column given a value of the wrong Go type still passes it through, since only a corrupt reader produces one.

Text columns render as text. `STRING`, `ENUM` and `JSON`, under either spelling of the annotation, render a `string` whatever Go type the value reaches the converter in: `"hello"`, `[]byte("hello")`, and a named type defined from `[]byte` holding those bytes all render as `"hello"`.

Raw and interpreted conversion both normalize byte slices for text annotations.

A value whose Go type is defined from `int32` or `int64`, such as `type cents int32`, converts as the built-in integer would. This applies to `parquet.ConvertToJSONFriendly`, both modes of `parquet.ConvertValue`, and the exported converters such as `parquet.ConvertDecimalValue`.

| Column | Named value comes back as |
| --- | --- |
| `DECIMAL`, `DATE`, `TIME`, `TIMESTAMP`, narrow or unsigned integer | The converted rendering, such as `json.Number("2.56")` |
| Unannotated, `DATE` outside years 0000–9999, `INT_32`, `INT_64`, signed 32- or 64-bit `INTEGER` | The value itself, so its `MarshalJSON` or `MarshalText` still applies |

Raw mode returns the value itself for every integer column, and reports one outside a narrow annotation's range.

`parquet.ConvertToJSONFriendly` and `parquet.ConvertValue` also take any other Go integer, named or not, and render it as the column's physical value would render:

- An `int16` holding 256 in a `DECIMAL(9,2)` column renders `2.56`, and an `int64` in an `INT32` `DATE` column renders the date.
- A value the column cannot hold is reported with `parquet.ErrUnrenderable` in both modes, alongside the rendering of its truncation. An `int64` above 2³¹−1 in an `INT32` column is one. The range is the writer's, described under [Primitive types](types.md#primitive-types).
- Where the column passes the value through and stores the same number, it comes back as itself, as for `cents` above. Otherwise it comes back as the stored value, so a `uint32` above 2³¹−1 in a `UINT_32` column renders in raw mode as the negative `int32` the raw scan reads back.
- The exported converters, such as `parquet.ConvertDecimalValue`, still take only `int32`, `int64` and types defined from them.

A call the column cannot answer is reported separately: `parquet.ErrInvalidSchemaElement` for a nil schema element, or one carrying no physical type where the rendering needs one (raw mode, which is a reading of that type and nothing else, and the `DECIMAL` converter, the one interpreted converter that reads it), and `parquet.ErrUnsupportedValueMode` for a mode outside the two defined ones. A caller can tell the three apart with `errors.Is` rather than by matching on strings.

On error the returned value is a rendering rather than nil, so a caller that wants to carry on with one can: in interpreted mode a best-effort substitute, such as base64 for unparsable BSON or a `wkb_hex` map for unparsable WKB, and in raw mode the base64 of the bytes for a byte-backed column of the wrong width, the value itself otherwise. `ConvertValue` also honours `WithValueMode`, which is how a value is read back in the raw form it was written; see [Value modes](#value-modes).

## Value modes

`JSONWriter` and `CSVWriter` take values as text, so every logical column has two readings: the canonical text of the logical type, and the physical value the column actually stores. `parquet.WithValueMode` chooses which one the writer reads:

```go
jw, err := parquet.NewJSONWriter(ctx, jsonSchema, fw,
    parquet.WithValueMode(parquet.ValueModeRaw),
)
```

| Mode | Input grammar |
| --- | --- |
| `parquet.ValueModeInterpreted` (default) | The canonical text of the logical type: `550e8400-e29b-41d4-a716-446655440000` for `UUID`, `2023-12-25` for `DATE`, `2 mon 3 day 4.500 sec` for `INTERVAL`, Extended JSON for `BSON`. `DATE`, `TIMESTAMP`, `TIME`, `INT96` and `INTERVAL` also accept the bare number their column stores. For `INT96` that number is the whole 96-bit value, not a day: its low eight bytes are nanoseconds within the day and its high four the Julian day, so `12345` is 12,345 nanoseconds on Julian day 0. |
| `parquet.ValueModeRaw` | The physical value: base64 for every byte-backed column, the underlying number for `INT32` and `INT64` backed ones. |

Values read back render in the same two ways. `ConvertValue` and `ConvertToJSONFriendly` both take the option, and `parquet.ConvertToJSONFriendly(rows, sh, parquet.WithValueMode(parquet.ValueModeRaw))` renders every leaf, including those inside lists, maps, and nested groups, as its physical value instead of its logical reading. A `parquet.Variant` value always decodes to its Go representation in `ConvertToJSONFriendly`, even under `ValueModeRaw`; read into `parquet.Variant` directly to inspect the raw metadata and value bytes. Both report a mode outside these two as `ErrUnsupportedValueMode`.

Three rules hold in both modes. A column annotated `UTF8`, `ENUM`, or `JSON` is text and is stored verbatim, whether the annotation is the converted type or the logical type, since there is nothing to interpret; an unannotated `BYTE_ARRAY` or `FIXED_LEN_BYTE_ARRAY` is base64, matching what the read path renders for it; and `INT96` keeps its own timestamp form in interpreted mode and is base64 in raw mode.

`GEOMETRY` and `GEOGRAPHY` take the object their `GeospatialJSONMode` renders, described under [Geospatial values](geospatial.md#geospatial-values). WKT is not a form any mode renders, so it is refused with an error naming the form the column does take.

Numbers are checked against the column rather than cast through it, in both modes. A value takes the whole field, surrounding whitespace aside, and anything else is reported:

| Column | Rule | Rejected, for example |
| --- | --- | --- |
| `BOOLEAN`, `INT32`, `INT64`, `FLOAT`, `DOUBLE` | The physical type's range | `2023-12-25` into `INT32` |
| `FLOAT16` | Go's floating-point grammar, with surrounding whitespace allowed and the whole field consumed; the exact value rounds to the nearest `FLOAT16`, ties to even, and from 65520 in magnitude to an infinity | `9.5abc` |
| `INT_8`…`INT_64`, `UINT_8`…`UINT_64` | The annotation's width and signedness | `256` or `-1` into `UINT_8`, `"123abc"` |
| `INTEGER` logical type | The annotation's width and signedness | the number `1000` into `INTEGER(8)` |
| `DATE`, `TIMESTAMP`, under either spelling | The physical type's range, for the bare day or tick count these also accept | `"19723abc"` for a day, `"123abc"` for a logical `TIMESTAMP` |

The rule holds however the value arrives. CSV and JSON writers use the same scanner for integer columns.

`JSONWriter` takes the JSON form the column is written in, and reports the ones it is not. A column holding a number takes a JSON number: `{"n": "7"}` for an `INT64` is refused rather than parsed as text, as are the unsigned and signed integer annotations. `BOOLEAN` takes `true` or `false`. `FLOAT` and `DOUBLE` additionally take the non-finite values in quotes, since JSON has no number for them: the reader emits `"NaN"`, `"Infinity"` and `"-Infinity"`, and any other spelling `strconv.ParseFloat` reads as non-finite, such as `"Inf"`, is taken as well. The annotations whose JSON form genuinely is a string are unaffected, because a string is what the reader produces for them and so what has to write back: `TIME`, `TIMESTAMP`, `INTERVAL`, `UUID`, `FLOAT16`, `DECIMAL`, the text and byte-backed columns, and `DATE` under either spelling. For `DATE` under either spelling, years outside 0000–9999 render as the numeric day count instead of an ISO date string, and the writer accepts that number back. Errors name the column's physical type and the form supplied.

`JSONWriter` matches each property to the field whose file name it spells exactly, including inside a struct MAP key:

- For a field named `aB`, only `aB` matches. `AB`, `ab` and the Go field name are unknown properties, which the writer ignores.
- A property repeated in one object keeps its last value, so `{"x":1,"x":2}` writes `2`.

A JSON `null` writes a null wherever the column is `OPTIONAL`, whether a field, a LIST element or a MAP value, and in an `UNKNOWN` column. A null for a whole `REPEATED` field writes it with no elements. A `VARIANT` takes a null in every position: an `OPTIONAL` one becomes a column null, while a `REQUIRED` one or an element of a `REPEATED` one stores the VARIANT null value. Anywhere else the column cannot hold a null, so the write fails instead of storing an empty value: a null `REQUIRED` field, element or value, including a LIST, MAP or group, fails with `REQUIRED and cannot take a JSON null`, and a null element of any other `REPEATED` field fails with `REPEATED and cannot take a JSON null element`. A `null` row fails with `cannot write a null JSON row`, just as a nil row fails with `cannot write nil row`. A missing property follows the same rule: an `OPTIONAL` field becomes a null and a `REPEATED` one has no elements, while a missing `REQUIRED` field, including a LIST, MAP or group, fails with `REQUIRED and missing from the JSON object` instead of being written empty. To store an empty LIST or MAP, or a group whose fields are all null, write `[]` or `{}`.

A `REPEATED` field takes a JSON array of its elements, as a Go row takes a slice:

- A bare value fails with `REPEATED and takes a JSON array of its elements`, and so does an object for a `REPEATED` group.
- An array inside that array fails with `not an array inside its array`, except in a `VARIANT`, whose elements are whole VARIANTs and can be arrays.

Both spellings of an integer annotation behave identically, which matters because a schema built from a tag carries both while a schema built from raw `format.SchemaElement` values may carry only the converted type. An annotation the physical type cannot hold, such as `INT_8` on an `INT64` column, is not applied at all: the column's own range decides, since that is what the read path renders. When a schema element carries a logical type, that alone decides, as it does on read: a converted `INT_8` under a logical `DATE` is not applied either.

An 8- or 16-bit annotation is checked in raw mode as well, since every value it can hold fits the physical `INT32` and the two ranges therefore cannot disagree. `UINT_32` and `UINT_64` are the exception: raw mode carries the upper half of their range as a negative physical value, so the physical number is the whole story and there is nothing further to check.

A column whose value travels as text taken at face value — base64 for a byte-backed column with nothing to interpret, the string itself for one annotated as text — requires an actual JSON string. A number or boolean is rejected rather than rendered to text and read as if it had been one, even though `true` is valid base64 and a number under `UseNumber` is a `json.Number`, which is a string to Go. So `{"zip": 94110}` into a `UTF8` column fails. Quote such a value, or declare the column as the type it holds. `INT96` is not in that set: it reads its timestamp form and falls back to the bare 96-bit integer the column stores, so a number is a value it holds.

The mode reaches the conversion helpers as `parquet.ValueOption`, which `parquet.StrToParquetTypeWithLogical` accepts as a trailing argument. `Writer[T]` over structs and maps is unaffected: its values are already typed, so there is no text to read either way.

`parquet.ConvertValue` takes the mode too, so a value reads back in the form it was written: raw rendering emits base64 for a byte-backed column and the underlying number otherwise, which is exactly what the raw write path takes.

## BSON values

A `BSON` column is a `BYTE_ARRAY` holding a BSON document, and its Go representation is a `[]byte` containing the raw document. Its interpreted form on both sides is [canonical MongoDB Extended JSON](https://www.mongodb.com/docs/manual/reference/mongodb-extended-json/): `parquet.ConvertValue` renders a document as Extended JSON text, and `JSONWriter`, `CSVWriter`, and the `parquet.StrToParquetType` helpers read that text back. Canonical rather than relaxed, because the `{"$numberInt": "1"}` wrappers are what distinguish an `int32` from an `int64` and an `ObjectID` from a string; relaxed and hand-written JSON such as `{"i": 1}` is accepted on input as well.

The text is a JSON string in JSON output, not a nested object, so the document's own field order survives: a Go map would have reordered the fields and written back a different document. A JSON object for a `BSON` column is therefore an error rather than an alternative spelling. Text that is not exactly one JSON document fails the write with a `parse BSON` error, trailing text included.

Extended JSON is MongoDB's format and this library renders it as specified, including where the specification cannot express what BSON holds. A caller that needs the bytes themselves reads the column in raw mode, which is base64 of the document and lossless for everything below; a caller working in Extended JSON decides for itself what these mean:

| Document | What Extended JSON does with it |
| --- | --- |
| A nested document whose keys spell a wrapper, such as `{"x": {"$numberInt": "1"}}` where `$numberInt` is an ordinary field | Indistinguishable from the `int32` 1; the specification requires it to be read as the type it names, and offers no escape |
| A `double` holding a NaN whose sign or payload is not the driver's own | Every NaN is spelled `"NaN"`, so both are gone |
| A key or string that is not valid UTF-8, which BSON requires both to be | Rendered as U+FFFD, as in any JSON |
| A regular expression whose option letters are not in alphabetical order, which BSON also requires | Comes back sorted: the same expression, different bytes |
| A malformed binary of the deprecated `0x02` subtype, missing the length prefix its payload carries | Gains that prefix on every pass through the rendering, rather than settling after one |
| A document nested more than 200 levels deep | The driver's Extended JSON parser stops there, though its BSON decoder does not, so the text it renders will not parse again |

Two of these fail louder than the rest, and a pipeline that reads a column and writes it back should expect it: where a wrapper-shaped document's value does not fit the type its key names — `{"$numberInt": "A"}`, or an `$oid` that is not hex — and where a document is nested past 200 levels, the rendering does not parse at all. Feeding such a rendering to a writer, or `parquet.ConvertToJSONFriendly` output straight into one, fails with a `parse BSON` error rather than storing a changed document.

The write path has the same shape: the Extended JSON parser accepts a raw byte in a key that the rendering then spells U+FFFD, so text written and text read back can disagree. So a read-modify-write of one of these documents through the interpreted path changes it, without an error. That is a property of Extended JSON rather than of this library, and raw mode is the way around it. Rendering costs about 1.25 to 1.4 times a `map[string]any` conversion, and raw mode roughly 30 to 40 times less than either; `BenchmarkBSON` measures all three.

## UTF-8 validation

UTF-8 validation is opt-in. Pass `parquet.WithEnforceUTF8(true)` to a row or column reader, a writer, or a conversion helper to reject malformed text in `BYTE_ARRAY` columns annotated as `STRING`/`UTF8`, `JSON`, or `ENUM`. Errors wrap `parquet.ErrUnrenderable` and identify the first invalid byte. From a reader, they are a `*parquet.TextError`, or a `*parquet.IndexError` for column index bounds. A rejected write leaves the row out of the file. A failed read consumes the requested batch. Readers use the file annotations even when a projection requests text as `[]byte`. They also validate dictionary entries, footer statistics and column index bounds. Binary columns preserve arbitrary bytes.

With enforcement enabled, `JSONWriter` deliberately validates the complete input document before schema projection, including object names and fields the schema does not select; it rejects invalid UTF-8 and unpaired Unicode escapes with the JSON decoder's syntax error rather than `parquet.ErrUnrenderable`. Both JSON decoding paths reject a leading UTF-8 BOM and any non-whitespace data after the first JSON value. JSON numbers retain their exact text. Go 1.27 uses standard-library jsonv2; Go 1.25 and 1.26 use a pinned, verified upstream commit compatible with Go 1.25 without requiring `GOEXPERIMENT`. Validation cannot recover bytes already replaced by an upstream JSON encoder. With enforcement off, existing conversion behavior is unchanged: malformed text bytes can survive conversion but are replaced by U+FFFD when `json.Marshal` encodes the string. Raw mode also keeps text columns as text and does not prevent that loss; neither mode silently switches malformed text to base64.

With enforcement enabled, `JSONWriter.Write` reuses its decoder buffers and string cache from row to row and releases them each time a batch of rows is encoded into pages; `JSONWriter.Decode` pools its scratch decoders across calls until garbage collection. On both paths, a row over 64 KiB gets a decoder of its own so its buffers do not outlive it.

To decode JSON rows in parallel, call `JSONWriter.Decode` on separate goroutines and pass each returned `*parquet.JSONRow` to `JSONWriter.Write` in row order. `Decode` performs no I/O and reads no mutable writer state, so every non-nil error means the row was rejected. The returned `*parquet.JSONRow` is immutable, owns its backing slices, and retains no references to the input `[]byte` buffer or internal scratch state, so callers may reuse line buffers immediately after `Decode` returns and may pass the same `*parquet.JSONRow` to `Write` more than once. Passing a `nil`, zero-value, or foreign `*parquet.JSONRow` to `Write` fails with `*parquet.RowError`.

## Non-finite floating point JSON representation

`NaN` and infinite `FLOAT`, `DOUBLE`, and `FLOAT16` values have no JSON number form, so `parquet.ConvertToJSONFriendly` renders them as the quoted strings `"NaN"`, `"Infinity"`, and `"-Infinity"`, in struct fields, list elements, map values, and legacy `REPEATED` columns alike. `JSONWriter` accepts those strings on input, along with `Inf`, `+Inf`, and `-Inf`, case-insensitive. Finite values are unchanged. See [example/json_nan](../example/json_nan) for a round trip.

Quoted strings are used rather than the bare `NaN` and `Infinity` literals that Python and DuckDB emit, because those are not valid JSON and Go's `encoding/json` refuses to produce them; a quoted string is ordinary JSON that every parser accepts.

The infinity spelling is `"Infinity"` rather than Go's native `"+Inf"` because the output has to survive being read somewhere else. Both round trip through this library, and `"NaN"` is recovered as a float everywhere, but `"+Inf"` and `"-Inf"` are not consistently accepted across ecosystems. Go, Python, and DuckDB parse them as infinities, while Java's `Double.parseDouble` and Jackson reject them and JavaScript's `Number()` silently returns `NaN`, turning an infinity into a different value with no error; Spark's JSON reader is documented as handling quoted non-numeric tokens inconsistently (SPARK-38060). `"Infinity"` and `"-Infinity"` are recovered correctly by all of them. This differs from Apache Arrow's Go implementation, which emits `"+Inf"`.

## Converting rows to JSON

`parquet.ConvertToJSONFriendly` reports any value its column cannot render, wrapping `parquet.ErrUnrenderable`, rather than returning a substitute. That covers every case listed under [Reading values](#reading-values): BSON that does not parse or is empty, bytes a geospatial rendering cannot be produced from, a `UUID`, `FLOAT16`, `INTERVAL` or `INT96` whose width is not the one the format fixes, an integer outside the range its annotation declares, a value that is not bytes where bytes are required, and malformed VARIANT metadata or value bytes. The conversion stops at the first and returns no output, so one such value is reported for the whole batch rather than hidden in it. Direct callers of `parquet.ConvertValue` or `parquet.ConvertVariantValue` still receive the substitute alongside the error if they explicitly want to carry on with it.

For a MAP with a struct key, `parquet.ConvertToJSONFriendly` uses the compact JSON object as the property name. A point with fields `x=1` and `y=2` has the key string `{"x":1,"y":2}`. `parquet-tools cat` uses `parquet.FormatJSONMapKey` to produce the same property names in raw mode. `JSONWriter` decodes that property name using the MAP key schema and preserves literal property names for string keys. It rejects a MAP whose property names write the same key, such as `{"x":1,"y":2}` and `{"y":2,"x":1}`, because a reader would keep only one of the entries. Keys are compared by the Parquet values they write, so `1` and `1.0` match for a DOUBLE key or field, and positive and negative floating-point zero count as the same value anywhere in a key, as do any two NaN values. A MAP inside a key writes its entries in a fixed order, so two such MAPs match however their entries are listed. Numeric MAP keys use JSON number syntax, with `NaN`, `Infinity`, and `-Infinity` also accepted for FLOAT and DOUBLE.

Logical type conversion in `parquet.ConvertToJSONFriendly` follows the column's own schema path, so it covers legacy `REPEATED` columns, which repeat a value in place rather than wrapping it in a three-level `LIST` group. Those columns get the same treatment as `LIST` elements: `DATE`, `TIMESTAMP`, `DECIMAL`, and non-finite floats all render in their JSON form.

## VARIANT fields

Readers preserve whether an optional group containing a VARIANT is present. An absent group has a nil group pointer. A present group has a non-nil group pointer even when its VARIANT field is absent.

| Optional VARIANT field | Read into `*any` | Read into `*parquet.Variant` | Read into `parquet.Variant` |
| --- | --- | --- | --- |
| Absent | Nil pointer | Nil pointer | Zero value `parquet.Variant{}` |
| Present, encodes null | Pointer to a nil interface | Pointer to the encoded null | Encoded metadata and `0x00` value |
| Present, encodes a non-null value | Pointer to the decoded value | Pointer to the encoded value | Encoded metadata and value |

An optional `*any` field uses the same mapping on write. A nil pointer omits the VARIANT, and a pointer to a nil interface writes a present VARIANT encoding null.

Readers and writers support directly REPEATED VARIANT fields, VARIANT fields inside repeated groups and LIST elements, LISTs of VARIANTs, and MAPs with VARIANT values. Each element or map entry holds its own VARIANT, which can itself contain an array or object. When a VARIANT stores its array in a shredded `typed_value` LIST, the reader preserves empty arrays, null elements, and nested array boundaries.

Writers emit only unshredded VARIANTs: a VARIANT group in a write schema must have exactly two REQUIRED `BYTE_ARRAY` children named `metadata` and `value`. Writer constructors and `SetSchemaFromJSON` reject shredded schemas (`typed_value`), OPTIONAL `value` children, and incomplete VARIANT groups.

A shredded `typed_value` column reads as the VARIANT type the [shredding spec](https://github.com/apache/parquet-format/blob/master/VariantShredding.md#shredded-value-types) gives its Parquet type:

- A `DATE`, `TIME`, `TIMESTAMP`, `DECIMAL` or `UUID` column, an `INT(8)` or `INT(16)` column and an unannotated `BYTE_ARRAY` read as that VARIANT type, not as the physical value.
- A type the spec does not list, such as an unsigned integer, a `DECIMAL` of more than 38 digits, or a fixed-length byte array that is neither a `DECIMAL` nor a 16-byte `UUID`, fails with `is not a type a shredded VARIANT can use`, even when no row holds a value.
- An annotation the physical type cannot hold, such as `DECIMAL(12, 2)` on `INT32`, is dropped first, as for any column (see [Logical types](types.md#logical-types)), so the column is judged by its physical type alone.
- A non-object `value` (including encoded VARIANT null `0x00`) alongside a shredded object `typed_value` fails the read; when a primitive `typed_value` and `value` are both present, `typed_value` takes precedence.

A `Reader[T]` reads a shredded VARIANT into a VARIANT field of `T` as well:

- A VARIANT group is recognized only when its children use the exact lowercase Parquet names `metadata`, `value`, and at most one OPTIONAL `typed_value` with no extra children; a group with capitalized names (such as `Metadata`/`Value`) or extra children reads as a plain group.
- A VARIANT the reader schema leaves unshredded, such as a field of `T`, asks for a REQUIRED `metadata` and `value`, so the reader matches it by group against the file (including across LIST/MAP wrapper aliases) and takes the file group's columns, whose `value` may be OPTIONAL or absent. Under case-insensitive matching, opening fails with `parquet.ErrSchemaMismatch` if a VARIANT matches several file groups or conflicts with a non-VARIANT group beside a VARIANT.
- A VARIANT the reader schema shreds itself, with a `typed_value` or without a `value`, must match the file like any other column.

Each VARIANT, whether a field, a LIST element or a MAP value, reads into one of these Go types:

| Go type | Holds |
| --- | --- |
| `any` or `*any` | The decoded value: an array as `[]any`, an object as `map[string]any` |
| `parquet.Variant` or `*parquet.Variant` | The encoded metadata and value bytes |

A directly REPEATED VARIANT reads into, and writes from, a slice of one of them, such as `[]any`, which is what `Reader[any]` infers for it; writing a single value without the slice fails. Reading returns an error for:

- a slice in place of one VARIANT, such as the elements of a `[][]any` LIST of VARIANTs;
- a REPEATED VARIANT read into anything but a slice;
- an interface the decoded value does not implement, such as `error`.

## VARIANT conversion

`parquet.ConvertVariantValue` follows the same two-result convention. Invalid metadata or value bytes return a map containing the base64 of both byte arrays alongside an error wrapping `parquet.ErrUnrenderable`. Invalid value bytes include:

- bytes after the value, or left over inside an array element or object field;
- invalid container offsets;
- objects and arrays nested more than 1000 levels deep. The format sets no limit; 1000 matches Spark's `parse_json`.

Writers don't check nesting, except where the encoder decodes an embedded `parquet.Variant` to check or remap its field IDs. An object's values may be stored in a different order from its field IDs, as the format permits.

A zero-length value decodes to nil without checking metadata, as it always has; the VARIANT null is the one byte `0x00`. `parquet.AnyToVariant` writes empty objects and arrays as `02 00 00` and `03 00 00`. The decoder also accepts the two-byte forms `02 00` and `03 00` from earlier parquet-go releases, but no other short headers.

`parquet.AnyToVariant` encodes map keys and exported struct fields in field-name order, including nested Go maps and structs, building a single dictionary from all keys in the value. When an embedded `parquet.Variant` or `*parquet.Variant` supplies its own dictionary, the encoder resolves its field IDs to names and remaps them into the enclosing dictionary. Embedded containers need metadata only if they contain object field IDs; arrays of scalars and empty objects can omit it, even inside nested arrays. The decoder accepts object fields in any order.

VARIANT local timestamps (`TimestampNTZMicro` and `TimestampNTZNano`) render with six and nine fractional digits respectively, independent of the host time zone. They render without a suffix, for example `2023-07-01T00:00:00.123456`. UTC-adjusted VARIANT timestamps retain the `Z`.

VARIANT metadata carries `offset_size_minus_one` in bits 6-7 of its header byte, and object headers carry `field_id_size_minus_one` in bits 2-3 and `field_offset_size_minus_one` in bits 0-1, as the encoding specifies. Files written by older versions of hangxie/parquet-go put the metadata field in bits 5-6 and swapped the two object fields. Objects using one width throughout, which is most of them, read the same either way.

Those files are still read. No header bit tells the two layouts apart, and bit 5 of a metadata header is reserved and ignored here as the format requires, so they are told apart by where they end: metadata must end at the end of its dictionary, and an object at the end of the value handed to it, and a reading with the wrong widths stops somewhere else. The older widths are tried only once the conforming ones have failed that test. Metadata carrying bytes after its dictionary is reported for the same reason, as a value carrying bytes after it already was.
