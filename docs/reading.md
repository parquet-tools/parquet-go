# Reading Parquet files

Reader types:

| Reader | Use |
| --- | --- |
| `Reader[T]` | Read rows into Go structs or inferred schemas |
| `ColumnReader` | Read raw column values with repetition and definition levels |

## Choosing a row type

`Reader[T]` takes a struct, a pointer to a struct, or `any` as `T`.

- A struct `T` supplies the schema through its tags unless `WithSchema` replaces it with a JSON schema string, CSV metadata (`[]string`), a `*SchemaHandler`, a `[]*format.SchemaElement`, or a pointer to another tagged struct.
- `Reader[any]` without `WithSchema` returns rows of a struct type inferred from the file; `ConvertToJSONFriendly` turns them into `map[string]any` values.

## Reading a subset of columns

To read only some columns, list them in the struct `T` for `Reader[T]` or pass a JSON schema string or CSV metadata slice to `WithSchema`. The reader opens and decodes only the listed columns, and each row comes back as that type:

```go
type studentScores struct {
    Scores map[string]int32 `parquet:"name=scores, type=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
}

pr, err := parquet.NewReader[studentScores](ctx, fr, size)
if err != nil {
    log.Fatal(err) // names the column that does not match the file
}
rows := make([]studentScores, 100)
n, err := pr.Read(ctx, rows)
if err != nil && !errors.Is(err, io.EOF) {
    log.Fatal(err)
}
rows = rows[:n]
```

Each selected column must exist in the file. Its physical type, fixed byte-array length (for `FIXED_LEN_BYTE_ARRAY`), and repetition type (`REQUIRED`, `OPTIONAL`, or `REPEATED`) at each level of its path must match. Reader initialization names the column when any of these checks fails. A file without row groups has no data to misread, so readers skip these checks for it and read no rows.

Each selected field reads the file column whose path matches the names in its Parquet tags. A tag that omits `name` uses the Go field name. For example, a field named `Value` tagged `name=amount` requires a column named `amount`. With `parquet.WithCaseInsensitive(true)`, a path that differs only in case also matches, as long as the match is unique. A column that fits several fields that way is read by none of them. When several columns fit one field that way, or as LISTs or MAPs whose levels have other names, reader initialization fails and names those columns.

## Reading in batches

For large files, read in chunks rather than loading all rows at once. `Reader.Rows` yields rows one at a time, fetching `WithBatchSize` rows (default 256) per batch; breaking out of the loop or cancelling its context stops it, and rows already fetched stay buffered for the next `Read`, `Rows`, or `SkipRows`. `Reader.Read` fills a slice the caller sizes:

```go
rows := make([]MyStruct, 1000)
for {
    n, err := pr.Read(ctx, rows)
    process(rows[:n])
    if errors.Is(err, io.EOF) {
        break
    }
    if err != nil {
        return err
    }
}
```

`Reader.Read` reads up to `len(dst)` rows into `dst` and returns how many it read; when fewer remain, it returns them with `io.EOF`. If the requested rows cannot be unmarshaled into the destination, `Read` returns the error with the count of rows delivered before it, and still consumes the failed rows, so the next read continues after them. To read them again, call `Reset` and skip back to them.

## Skipping rows

`Reader.SkipRows` skips whole row groups using footer row counts. Where a usable offset index exists, it seeks directly to the target data page. Missing or structurally invalid indexes trigger a sequential skip. Incorrect row counts or plausible but incorrect offsets can lead to the wrong row.

## Inferred field names

When a reader infers its schema or a writer takes `[]*format.SchemaElement`, each sibling column gets a distinct Go field name. If multiple file names map to the same Go name, a unique exact spelling keeps it. Otherwise, the first sibling in schema order keeps it. The others get the first available numeric suffix starting at `_1`. For example, `foo` and `Foo` become `Foo_1` and `Foo`, while `a-b` and `a45b` in that order become `A45b` and `A45b_1`.

If siblings have identical file names, an inferred reader keeps both fields:

- If the repeated file name is also a Go field name, every occurrence gets a suffix. For example, two `Foo` columns become `Foo_1` and `Foo_2` when those names are available.
- A column path is ambiguous only when several columns share all of it. Under two groups named `g`, `ColumnPath{"g", "a"}` and `ColumnPath{"g", "b"}` still name one column each.
- `Lookup` returns `ErrSchemaMismatch` for an ambiguous path, and so do column keys and typed projections that select it. A projection can still read other columns.
- Read the columns an ambiguous path names through their indexes from `Leaves()`. Each column has its own cursor.

Inferred structs keep the file names as JSON tags, and `parquet.ConvertToJSONFriendly` uses them as object keys:

- When siblings share a file name, the first keeps it. Each later one gets the first numeric suffix from `_1` that no sibling's file name uses. For example, `Foo`, `Foo` and `Foo_1` get the keys `Foo`, `Foo_2` and `Foo_1`.
- Suffixes are counted within each group, so a group's keys do not depend on names in other groups.
- A `json` tag cannot spell a key that is empty, is just `-`, or has a comma. Such a field also gets a `jsonkey` tag with the exact key, which `parquet.ConvertToJSONFriendly` renders as it is.
- A field without a `jsonkey` tag, such as one in a struct you define, keeps the usual reading of its `json` tag: the name before the first comma, or the Go field name when there is no tag.
- `encoding/json` reads only the `json` tag, by its own rules. It reads `a,b` as `a` and skips a field named `-`. For a key with a quote, a backslash or an apostrophe, it uses the Go field name or cuts the key at that character, depending on the Go version.
- The generated Go names serve as field names for a schema-element writer.
- Column paths take file names only, so neither a generated Go name nor a suffixed key reaches a column.

## File handles and cleanup

Every column of a reader reads through the one `io.ReaderAt` it was given, so wide files need no file descriptor or stream per column. Choose a Swift request limit based on the transport and backend connection limits, leaving capacity for other readers. Prefetching can merge several columns into one request; see [Swift stream limits](../source/README.md#swift).

A closed reader rejects reads, skips, `Reset`, and `SetSchemaFromJSON` with a `reader closed` error, and a `Reader` drops the rows it had buffered. Metadata, index, Bloom filter, and page inspection methods keep working while a caller-supplied file handle remains open, and closing a closed reader returns nil.

## Footer and column order

A row group's column chunks follow the file schema's leaves in order, as the format requires, so the reader takes each column's chunk from its leaf's position rather than from the chunk's stored `path_in_schema`. A row group whose chunk count differs from the file's leaf count fails the read. `ReadColumnIndex` also checks page bounds against the leaf at the chunk's position, for every column.

Reader footers expose schema and column paths as stored in the Parquet file.

## Empty schemas

A file whose schema has no columns, such as one PyArrow writes for `pa.table({})`, keeps its rows only in the footer's `num_rows`. `Reader` reads and skips that many empty rows, as Arrow does. The writers produce the same shape from a struct with no fields or a JSON schema with no `Fields`: each row written counts toward `num_rows` and its row group. Such rows take no bytes in the file, so `WithRowGroupSize` splits them by their estimated in-memory size instead.

See [read errors and recovery](errors.md) and [prefetch and memory limits](performance.md).
