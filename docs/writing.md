# Writing Parquet files

Writer types:

| Writer | Use |
| --- | --- |
| `Writer[T]` | Write Go structs, or rows matching a runtime schema |
| `JSONWriter` | Convert JSON rows to Parquet |
| `CSVWriter` | Write flat CSV-like data |

## Choosing a schema

`Writer[T]` takes a struct, a pointer to a struct, or `any` as `T`; its constructor rejects any other type:

- A struct `T` supplies the schema through its tags unless `WithSchema` replaces it with a JSON schema string, a `*SchemaHandler`, a `[]*format.SchemaElement`, or a pointer to another tagged struct.
- `Writer[any]` takes its schema from `WithSchema` or a later `SetSchemaFromJSON` and writes any row that schema can marshal: a struct, a pointer to one, or a `map[string]any`.
- `map[string]any` is not a valid `T`: write maps through `Writer[any]` and read them through `ConvertToJSONFriendly`.

A `map[string]any` row, and a map for a group inside one, is keyed by the schema's Go field names (`inname`), not its column names:

- A key that names no field fails the write, and the error reports that key even when it leaves a REQUIRED field missing. When the key is one field's column name, or differs from one field's Go name only in case, the error names that Go field.
- `JSONWriter` takes column names and still ignores properties that name no field.

## Writing rows

Writers convert each row into column buffers during `Write`. Callers can reuse mutable input immediately.

`Writer.Write` returns an error for a nil row or nil row pointer. `CSVWriter.Write` and `CSVWriter.WriteString` require exactly one field per schema column and return a field-count error before buffering the row.

## Closing the writer

`Close` and `CloseContext` write the footer, and are idempotent after successful finalization.

- `CreateFile`, `CreateCSVFile`, and `CreateJSONFile` own the file they create and close it once finalization starts. `NewWriter`, `NewCSVWriter`, and `NewJSONWriter` leave the `io.Writer` they were given for the caller to close.
- If a deferred writer has no schema yet, supply one with `SetSchemaFromJSON` and retry.
- A failure after finalization begins leaves the writer stopped, and later `Close` calls report that the file is incomplete.
- A flush or `Close` that panics, for example in the `io.Writer`, counts as a failure at that point if the caller recovers, so a later `Close` also reports that the file is incomplete.

See [write errors and recovery](errors.md#write-errors) for when to retry a row or flush.

## Writer options

Common writer options:

- `parquet.WithNP`
- `parquet.WithPageSize`
- `parquet.WithRowGroupSize`
- `parquet.WithFlushThreshold`
- `parquet.WithMaxDictionarySize`
- `parquet.WithBinaryMinMaxTruncateLength`
- `parquet.WithCompressionCodec`
- `parquet.WithCompressionLevel`
- `parquet.WithDataPageVersion`
- `parquet.WithWriteCRC`
- `parquet.WithSortingColumns`

`parquet.WithPageSize` accepts at most 2,147,483,647 bytes (`math.MaxInt32`), the largest size a page header can record; the writer constructor rejects larger values.

## Buffering and row groups

Writers buffer rows and encode them into pages in batches: a batch is encoded once its rows' estimated size reaches `WithNP` × `WithPageSize` × the number of leaf columns. After each batch, the writer ends the row group if its encoded pages, which are compressed, have reached `WithRowGroupSize`, so a group can run up to one batch past that size; `Flush` ends one early. `WithFlushThreshold` lowers each of those sizes that is larger than it: a batch is encoded once its rows' estimated size reaches the threshold, and the row group ends once its encoded pages reach it. It sets when the writer flushes, not how much memory it uses. The writer holds buffered rows and the group's encoded pages at the same time, neither size counts dictionaries or each `WithNP` goroutine's encoding and compression buffers, and row sizes are estimates, so memory use can be well above the threshold, especially for wide or dictionary-encoded schemas.

```go
pw, err := parquet.NewWriter[MyStruct](ctx, fw,
    parquet.WithRowGroupSize(parquet.DefaultRowGroupSize), // default 128M
    parquet.WithPageSize(parquet.DefaultPageSize),         // default 8K
)
```

## Distinct counts

`SetDistinctCount(index, count)` applies to the currently open row group. Validation runs when the row group flushes, so if `Write` automatically finishes a group partway through a batch, a count set beforehand can exceed that group's non-null value count—or be zero for a group with non-null values—and fail validation. A count set afterward applies only to the group then open. The writer clears the supplied counts after each group is written.

To make each bounded batch one row group, use `WithRowGroupSize(math.MaxInt64)`, omit `WithFlushThreshold`, and call `Flush(ctx)` after every batch. This keeps size-based flushing from ending a practical batch early. Choose batches that fit in memory, since the writer buffers the group until you flush it. With encryption, keep each encrypted column below 32,768 data pages per batch. Reaching that limit forces a row-group boundary regardless of the byte settings.

```go
type idBatch struct {
    IDs           []int64
    DistinctCount int64 // Known number of distinct IDs in this batch.
}

func writeIDBatches(ctx context.Context, dst io.Writer, batches []idBatch) error {
    type row struct {
        ID int64 `parquet:"name=id, type=INT64"`
    }
    w, err := parquet.NewWriter[row](ctx, dst, parquet.WithRowGroupSize(math.MaxInt64))
    if err != nil {
        return err
    }
    idColumn, err := w.Schema().Lookup(parquet.ColumnPath{"id"})
    if err != nil {
        return err
    }
    for _, batch := range batches {
        if len(batch.IDs) == 0 {
            continue
        }
        for _, id := range batch.IDs {
            if err := w.Write(ctx, row{ID: id}); err != nil {
                return err
            }
        }
        if err := w.SetDistinctCount(idColumn, batch.DistinctCount); err != nil {
            return err
        }
        if err := w.Flush(ctx); err != nil {
            return err
        }
    }
    return w.Close()
}
```

## File and column metadata

The Parquet footer’s `created_by` field defaults to `github.com/parquet-tools/parquet-go`. To record your application’s name, version, and build hash, pass `parquet.WithCreatedBy` to the typed, CSV, or JSON writer constructor. The value must be a nonblank UTF-8 string.

```go
writer, err := parquet.NewWriter[Student](ctx, fw,
    parquet.WithCreatedBy("my-app version 1.2.3 (build abc123)"),
)
```

Typed, JSON and CSV writers own their schemas. The writer copies caller-supplied schemas at construction. Each call to `Schema()` or `Footer()` returns an independent snapshot. A footer snapshot includes all row groups written so far, so reuse it when inspecting several fields.

Supply the schema with `WithSchema` or call `SetSchemaFromJSON` on a typed writer before the first accepted row. Use `WithCreatedBy` for the application identifier. Readers can retrieve it with `pr.Footer().GetCreatedBy()`.

Use `SetKeyValueMetadata(entries)` for the whole file and `SetColumnKeyValueMetadata(rowGroupIndex, columnChunkIndex, entries)` for one column chunk. Both indexes are zero-based. The column chunk index counts leaf columns in schema order. The row group must already be flushed, either automatically or by calling `Flush`. Set metadata before closing the writer.

Both setters replace the selected entries with a deep copy. Passing nil or an empty slice clears those entries. A nil entry or an out-of-range index returns `ErrInvalidOption` and leaves metadata unchanged.

```go
// Set the unit on the fourth leaf column in the first row group.
if err := writer.Flush(ctx); err != nil {
    return err
}
unit := "kg"
if err := writer.SetColumnKeyValueMetadata(0, 3, []*format.KeyValue{{Key: "unit", Value: &unit}}); err != nil {
    return err
}
```

## Sorting columns

Use `parquet.WithSortingColumns` to declare that the caller supplies rows in a known order. Each `format.SortingColumn.ColumnIdx` is a zero-based leaf-column ordinal; the option applies the same declaration to every row group, and the writer records but does not enforce or produce that ordering. A writer using this option must be constructed with a schema so the column ordinals can be validated.

```go
pw, err := parquet.NewWriter[Student](ctx, fw, parquet.WithSortingColumns(
    &format.SortingColumn{ColumnIdx: 2, Descending: false, NullsFirst: false},
))
```

Readers can inspect a row group's declaration without mutating the loaded footer:

```go
sortingColumns, err := pr.RowGroupSortingColumns(0)
```
