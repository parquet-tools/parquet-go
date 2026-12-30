# Schema definition

Only fields included in the schema are written. Struct fields must be exported.

## Go struct tags

```go
type Student struct {
    Name   string  `parquet:"name=name, type=BYTE_ARRAY, logicaltype=STRING, encoding=RLE_DICTIONARY"`
    Age    int32   `parquet:"name=age, type=INT32, encoding=PLAIN"`
    ID     int64   `parquet:"name=id, type=INT64"`
    Weight float32 `parquet:"name=weight, type=FLOAT"`
    Sex    bool    `parquet:"name=sex, type=BOOLEAN"`
}
```

Fields without a `parquet` tag are not written. A type that contains itself through tagged fields makes the writer or reader constructor return an error naming the type, since its schema would never end. The error comes when the schema would expand the type again:

- a struct reached again through a pointer, LIST, MAP or another struct;
- a named slice such as `type Tree []Tree`, written as a LIST or REPEATED field.

A `type=VARIANT` field takes `any`, `parquet.Variant`, or an untagged Go struct, and is written whole rather than expanded, so it may contain itself. A struct with `parquet`-tagged fields is refused on a `type=VARIANT` field; to set different codecs or encodings on `metadata` and `value`, use a JSON schema that declares the `logicaltype=VARIANT` group with explicit `metadata` and `value` child fields. A struct that refers to itself only through untagged fields, such as a `Parent *Node` without a tag, is also accepted.

Leaf fields (after unwrapping any pointers) must match the physical type's family: `bool` for `BOOLEAN`, a fixed-width integer or float for `INT32`/`INT64`/`FLOAT`/`DOUBLE`, `[]byte` or `string` for `BYTE_ARRAY`/`FIXED_LEN_BYTE_ARRAY`/`INT96` (subject to the [string versus `[]byte`](types.md#string-versus-byte) rules, including the `MAP`-key exception), or an interface type such as `any`. Schema construction rejects struct, map, array, non-byte slice, and cross-family primitive kinds (numeric widths and integer-versus-float conversions remain allowed in read schemas; integer-versus-float mismatches and out-of-range numeric widths fail on `Write`).

A struct field is a group, and it keeps the `convertedtype` or `logicaltype` its tag names, as a JSON group does:

- A struct can spell out a LIST or MAP level by level, such as a `convertedtype=MAP` struct holding a repeated `entries` struct. The writer gives the levels the spec's names and rejects levels that do not form the LIST or MAP, as [Logical types](types.md#logical-types) describes.
- Reading the file back into the same struct matches the levels by position.
- An annotation that does not fit a group, such as `convertedtype=UTF8`, fails the schema. A reader drops it.

An untagged embedded struct (or pointer to one) promotes its exported tagged fields into the enclosing struct's schema. Promotion follows Go's visibility and shadowing rules: shadowed, ambiguous, and unexported promoted fields are omitted, while a tagged embedded struct stays a nested group.

## JSON schema

```go
jsonSchema := `{
  "Tag": "name=parquet_go_root, repetitiontype=REQUIRED",
  "Fields": [
    {"Tag": "name=name, type=BYTE_ARRAY, logicaltype=STRING, repetitiontype=REQUIRED"},
    {"Tag": "name=age, type=INT32, repetitiontype=REQUIRED"}
  ]
}`
```

A field without a `type` is a group. It keeps the `convertedtype` or `logicaltype` its tag names:

- A LIST or MAP can be spelled out level by level, while `type=LIST` and `type=MAP` build the levels for you. Writers reject levels that do not form the LIST or MAP, as [Logical types](types.md#logical-types) describes.
- An annotation that does not fit a group, such as `convertedtype=UTF8`, fails the schema.

A spelled-out LIST or MAP takes JSON rows shaped the way it reads back:

- A LIST takes an array of elements, and a MAP with a key and a value takes an object.
- A MAP without a value takes an array of its keys, such as `{"m":[1,2]}`, as [MAPs without a value](types.md#maps-without-a-value) describes.

A `Writer[any]` created without a schema takes one from `SetSchemaFromJSON` before its first row. A schema the writer rejects, such as a BOOLEAN column with dictionary encoding, leaves its current schema in place, and the schema cannot change once rows are written. `WithColumnEncrypted` paths are resolved against each new schema, which must contain them.

On a `Reader[any]`, `SetSchemaFromJSON` makes later rows an anonymous struct type inferred from the new schema, even when that schema matches every field of a named struct. To keep receiving a named type, read with `Reader[T]` for that struct; its rows stay `T` across schema replacements.

A `Reader[T]` given a schema also fills fields promoted from embedded structs. It allocates a nil embedded pointer when a row has a value for a field promoted through it, and otherwise leaves it nil. It cannot allocate a pointer to an unexported struct type, so a row that needs one fails the read.

Writers take promoted fields too, with a struct schema or an explicit one. A nil embedded pointer writes its fields as null, so a REQUIRED field promoted through one fails the write.

## CSV metadata

```go
md := []string{
    "name=Name, type=BYTE_ARRAY, logicaltype=STRING, encoding=RLE_DICTIONARY",
    "name=Age, type=INT32",
}
```

## Schema handlers and validation

Use `parquet.NewSchemaHandlerFromSchemaList` when constructing a handler from raw Parquet schema elements. It rejects empty lists, nil elements, negative child counts, missing children, and elements outside the root subtree. This constructor accepts a physical type on a group. A root with zero children is valid, and primitive leaves may omit the child count or set it to zero.

`parquet.NewSchemaHandlerFromSchemaHandler` copies schema elements and tags, including encoding, compression and statistics options, and rebuilds the indexes. It requires nonempty internal and external names and rejects duplicate sibling names. Fields in different groups may share a name.

`NewSchemaHandlerFromStruct` requires a pointer to a struct and returns an error for other inputs; typed nil struct pointers are accepted.

Readers check footer tree completeness even when a struct, JSON schema, or schema list is supplied. For compatibility, they treat nodes with children as groups even if the footer also declares a physical type. Writers reject a physical type on the root (even with zero children) or on any other node with children. Writers also reject missing or unknown physical types on non-root leaves. They validate the schema at construction and on replacement. Use `parquet.ValidateSchema` to check these rules without writing a file.

## Field names and column paths

- `GetInName(index)` returns the Go field name and `GetExName(index)` returns the Parquet field name.
- Explicit schema construction rejects siblings that share a Parquet name or resolve to the same Go field name. Different groups may reuse a name. See [inferred field names](reading.md#inferred-field-names) for how readers handle collisions in files.
- `PARGO_PREFIX_` is reserved and should not be used as a field prefix.
- A column path is a `parquet.ColumnPath`: the Parquet field names below the schema root, one per component, such as `parquet.ColumnPath{"customer", "id"}`. A name may contain `.` or any other character and stays one component.
- `WithColumnKey` and `WithColumnEncrypted` take a `ColumnPath`. They match Parquet names only, never Go field names, and the path leaves out the root.
- `ReadColumn`, `SkipColumnRows`, `BloomFilterCheck`, `BloomFilterSize` and `SetDistinctCount` take a leaf column's index in `SchemaElements`. An index past the schema, or one that names a group, is an error.
- `SetSchemaFromJSON` can give an index to another column, so look indexes up again after replacing a schema.
- `ReadColumnIndex`, `ReadOffsetIndex`, `GetAllPageHeaders`, `GetFirstDataPageHeader`, `ReadDictionaryPageValues` and `SetColumnKeyValueMetadata` take a chunk's position in its row group's `Columns` instead. A leaf's position in `Leaves()` is its chunk's position only when the schema is the file's, as on a writer, a `ColumnReader`, or a `Reader[any]` opened without a schema.
- `Schema()` on a reader or writer returns an independent copy of its `SchemaHandler`, so reuse it for several lookups. `Lookup(path)` turns a `ColumnPath` into an element's index, `Path(index)` turns it back, and `Children(index)` lists a group's children.
- `Columns()` lists each leaf column's path and `Leaves()` its index, both in schema order. `MaxDefinitionLevel(index)` and `MaxRepetitionLevel(index)` describe the column or group at an index.
- Column errors use external Parquet names joined by dots, quoting empty names and names containing whitespace, dots, double quotes, or backslashes. Non-printable characters and invalid UTF-8 bytes appear as Go string escapes inside quotes. For example, `customer.id` identifies the field `id` inside `customer`, while `"customer.id"` identifies a single field with a literal dot in its name.

## Unknown columns

- `UNKNOWN` columns represent always-null columns per the Parquet spec. The Go field must be `*int32` with `repetitiontype=OPTIONAL`. The writer rejects any non-nil value with an error. For a well-formed file every read returns `nil`. If a file stores a value in an `UNKNOWN` column of any physical type, reads return it as stored together with a `*parquet.UnknownValueError`; see [read errors](errors.md#read-errors). parquet-java does this with every non-null `INTERVAL` value, since it marks `INTERVAL` columns as `UNKNOWN`.
