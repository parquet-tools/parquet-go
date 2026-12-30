# Errors and recovery

Use `errors.Is` to identify `parquet.ErrInvalidFile`, `ErrUnsupported`, `ErrSchemaMismatch`, `ErrInvalidOption`, `ErrDecryption`, `ErrMissingKey`, `ErrWriterClosed`, and `ErrIncompleteFile`. Errors preserve their diagnostic messages and underlying causes.

## Read errors

When a read or skip encounters missing page data, it returns an error matching `io.ErrUnexpectedEOF`. The `Rows` iterator yields that error. For compatibility, the reader accepts a page-less chunk with a positive value count when the footer declares both compressed and uncompressed sizes as zero. It supplies one null per row in that row group. A file that incorrectly sets both sizes to zero is indistinguishable from this supported case.

`GetAllPageHeaders` and `GetFirstDataPageHeader` help find what is wrong with a broken column chunk. They return the page headers they could read, as stored in the file, together with the error, so a tool can show both. The error matches `parquet.ErrInvalidFile` when the file is at fault:

```go
headers, err := r.GetAllPageHeaders(ctx, rowGroup, column)
for _, header := range headers {
    fmt.Println(header.Offset, header.PageType, header.NumValues)
}
if err != nil {
    return err // such as: column a.b, row group 0, page at offset 19: page has 21 values, column chunk has 1 of 1 left
}
```

Reading an `UNKNOWN` column that holds a value works the same way. `Read` and `ReadColumn` return what they read, with the value as stored, together with a `*parquet.UnknownValueError` that lists every such column. It matches `parquet.ErrInvalidFile`, so a caller that stops at any error never uses the value. The next call continues after it, so a tool that shows broken files, or a program that wants nulls in those columns, can go on. Check for `ErrResetRequired` first, as after any failed read: an error from the caller's own `io.ReaderAt` keeps its type, and could be an `UnknownValueError` too.

```go
n, err := r.Read(ctx, rows)
var unknown *parquet.UnknownValueError
if !errors.Is(err, parquet.ErrResetRequired) && errors.As(err, &unknown) {
    log.Print(err) // such as: column a.b: values stored in an UNKNOWN column, which allows only nulls
    err = nil      // rows[:n] holds every row read, and unknown.Columns names the columns to distrust
}
```

If those were the last rows, the end shows only on the next call: `Read` returns `0` with `io.EOF`, and `ReadColumn` returns no values and a nil error, as it always does at the end of a column.

`Rows` yields that error before the rows of its batch, then stops. The rows stay buffered, so ranging over `Rows` again yields them.

The columns of a valid file all hold the same number of rows. If `Read` finds columns that do not, it returns a `*parquet.ColumnChunkError` that also matches `ErrResetRequired`, rather than rows with values missing or taken from different rows.

## Identifying invalid files

Every read error that matches `parquet.ErrInvalidFile` has one of the types below, for use with `errors.As`. The type says which part of the file is broken, and so what can still be read. Its fields say where that part is: `Column`, `RowGroup`, and, for a page, `Offset`, the position in the file where the page starts. `Column` is a path in the reader's `Schema()`, except from methods that take the position of a column chunk, such as `GetAllPageHeaders` and `ReadColumnIndex`. There it is a path in the file's schema, as the reader's schema may rename the column or leave it out.

| Type | What is broken | What can still be read |
|---|---|---|
| `*parquet.FooterError` | The footer, including the schema and row counts in it | Nothing |
| `*parquet.ColumnTypeError` | A column's declared type | The other columns |
| `*parquet.ColumnChunkError` | A column chunk that is missing, cut short, or not where or what the footer says | The other columns, unless the row group is missing a chunk |
| `*parquet.PageError` | A page's header, size, levels, encoding, or data | The other columns, and the column's earlier pages |
| `*parquet.ChecksumError` | A page that does not match its CRC, or has none under `CRCStrict` | Everything, with `CRCIgnore` |
| `*parquet.UnknownValueError` | `UNKNOWN` columns that hold values | Everything; the error comes with the values |
| `*parquet.VariantError` | A `VARIANT` column whose shredded parts do not make up valid values | The other columns |
| `*parquet.TextError` | A text column that is not UTF-8, under `WithEnforceUTF8(true)` | Everything, without that option |
| `*parquet.IndexError` | A column index, offset index, or Bloom filter | All rows |

```go
var page *parquet.PageError
if errors.As(err, &page) {
    log.Printf("%s is broken in row group %d at byte %d: %v", page.Column, page.RowGroup, page.Offset, page.Err)
}
```

An error does not match `ErrInvalidFile` if something else is to blame: the caller's `io.ReaderAt`, a key or the key retriever, a limit such as `WithMaxPageSize`, or a feature this library does not support, such as an encoding a later format version adds or a column chunk stored in another file. A file that ends too early and a connection that drops can both match `io.ErrUnexpectedEOF`, but only the first matches `ErrInvalidFile`.

## Resetting a reader

If a read, skip, or reset fails, check `errors.Is(err, parquet.ErrResetRequired)` first. When it matches, the failing call also reports the underlying cause. Later calls that the failure blocks return `ErrResetRequired`:

- On a `Reader`, a failed `Read`, `Rows`, `SkipRows`, or `Reset` blocks every read and skip.
- On a `ColumnReader`, a failed `ReadColumn` or `SkipColumnRows` call blocks that column. Other columns keep their cursors and can still be read and skipped.

To recover, call `Reset`, or `SetSchemaFromJSON` on a `Reader`. Either clears every block once it succeeds and restarts every column at row zero.

A reset requested with an already-cancelled context preserves the current position, including rows `Rows` has fetched but not yet yielded. A reset that fails after it starts drops those rows, and reads report `ErrResetRequired` until a reset succeeds. To resume at a known row, track the number of rows successfully consumed and call `SkipRows` with that count after resetting. If the error only indicates cancellation or deadline expiry, retry the operation with a fresh context.

## Write errors

Typed, CSV, and JSON writers accept a row before attempting an automatic flush. Recovery depends on where the error occurred.

- A `*parquet.RowError` means the writer rejected the row. Correct and retry it, or skip it and continue. The next accepted row takes the rejected row's zero-based position.
- A recoverable automatic-flush error means the writer already accepted the row. Correct the cause and call `Flush(ctx)`. Repeating `Write` would submit the row twice. For example, if the supplied distinct count exceeds the group's non-null value count or is zero for a group with non-null values, correct it with `SetDistinctCount` before retrying the flush.
- If `errors.Is(err, parquet.ErrIncompleteFile)` is true, the writer is unusable. Discard the incomplete output.

Errors from checks before conversion, such as a context already canceled on entry, occur before the writer accepts the row.
