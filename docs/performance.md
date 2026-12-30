# Performance

See [writer buffering](writing.md#buffering-and-row-groups) for page and row group sizing. The [concurrency](#concurrency) and [cancellation](#cancellation) rules apply to both readers and writers.

Readers and writers are configured per instance by passing functional options to their constructors. This keeps independent readers and writers safe to use with different settings in the same process. Options are construction inputs, not a public API for mutating an already-created reader or writer.

## Reader options

Common reader options:

- `parquet.WithBatchSize`
- `parquet.WithByteSlices`
- `parquet.WithNP`
- `parquet.WithCaseInsensitive`
- `parquet.WithCRCMode`
- `parquet.WithMaxPageSize`
- `parquet.WithMaxDecompressedSize`
- `parquet.WithMaxDecodedBatchBytes`
- `parquet.WithTailPrefetchSize`
- `parquet.WithReadCoalesceGap`
- `parquet.WithMaxReadSpan`
- `parquet.WithReadMemoryLimit`

## Prefetch and memory use

Readers read through `io.ReaderAt`, so they make few, large requests:

- **Opening a file.** The reader reads the file's last 64 KiB in one request (`WithTailPrefetchSize`), which usually covers the footer.
- **Reading a row group.** When a column starts a row group, the reader prefetches the column's chunk. It merges chunks separated by at most 64 KiB (`WithReadCoalesceGap`) into reads of at most 8 MiB (`WithMaxReadSpan`), and runs up to `WithNP` of those reads at once.
- **Which chunks.** During `Read`, the first column to reach a row group prefetches the chunks of all the columns being read. A `ColumnReader` reading one column prefetches only that column's chunks.
- **Skipping.** A skip does not always prefetch: it can pass whole row groups using the footer, seek with offset indexes, or step over pages without decoding them.

Pass -1 to `WithTailPrefetchSize` to disable tail prefetch while still reading the footer, or to `WithReadCoalesceGap` to turn off column-chunk prefetch; both suit sources where every read is already cheap.

`WithReadMemoryLimit` (default 64 MiB) bounds the prefetched bytes each reader holds:

- **What it counts.** Column chunks and the gaps merged between them. The limit is per reader, and its `WithNP` goroutines share it. It does not count the 64 KiB tail, page indexes, bloom filters, or decoded pages and values, so a reader's memory use can exceed it.
- **When bytes are freed.** Merged ranges are dropped once every column whose chunk they overlap has read past them.
- **Large row groups.** When a row group's chunks do not fit in half the limit, each column prefetches a window of its chunk and moves it forward as it reads, so the row group is still read in large requests. Windows aim to share half the limit but are at least 64 KiB, so with many columns they can take up to the whole limit. A window is smaller only at the end of a chunk or when less of the limit is free.
- **Reads that skip the window.** A read longer than the window, such as a page larger than it, goes straight to the source in one request. So does a read that needs a new window while less than 64 KiB, or the rest of its chunk, is free.

## Page and batch limits

The three limits below each default to 256 MiB. Parquet allows larger pages and values. If a read exceeds a configured limit, the error names the option you can raise.

| Reader option | What it limits |
| --- | --- |
| `parquet.WithMaxPageSize` | Bytes stored per data or dictionary page. Pages of other types are skipped without being held in memory. |
| `parquet.WithMaxDecompressedSize` | Decoded bytes per page, including level bytes. Applies to compressed and uncompressed pages. |
| `parquet.WithMaxDecodedBatchBytes` | Value bytes decoded per batch for `DELTA_BYTE_ARRAY` and `DELTA_LENGTH_BYTE_ARRAY`. |

- **Configuration.** Set a positive byte count or use `-1` to disable that limit. The reader rejects `0` and values below `-1`. Keep limits enabled for untrusted files.
- **Page headers.** If decompressed output exceeds the size declared in the header, the reader rejects the page as invalid. This check also applies when the configured limit is disabled.
- **Streaming decompression.** Gzip, Brotli, and framed LZ4 normally read one byte past the effective limit to detect excess output. With an unlimited effective size or an effective size of `math.MaxInt64`, they read directly to EOF. At `math.MaxInt64`, adding one would overflow.
- **Block decompression.** `LZ4_RAW` and `ZSTD` allocate their output once, for the declared size or the most the compressed bytes can produce, whichever is smaller. `ZSTD` checks the frame header first, so bytes that are not zstd allocate nothing.
- **Page inspection.** Methods that read page bodies, such as `ReadDictionaryPageValues`, enforce the limits. For a `FIXED_LEN_BYTE_ARRAY` dictionary with zero entries, inspection requires an empty uncompressed body. `GetAllPageHeaders` and `GetFirstDataPageHeader` skip plaintext bodies and check only encrypted page lengths.
- **Dictionary counts.** A dictionary page declaring more entries than its body can hold fails before any entry is decoded, in inspection as in normal reads.
- **Column chunks with no pages.** The reader uses the footer row count to synthesize null rows. Disabling `parquet.WithMaxPageSize` keeps the default cap on those rows.
- **Footer and page indexes.** The reader rejects a footer, column index, or offset index whose length runs past the end of the file, before reading it. No option disables this check.

Data pages are decoded incrementally in batches of at most 1,024 values. Encoded runs remain compressed between reads, so a small page declaring a large value count does not allocate a whole page of decoded levels or values. This also applies to pages processed during skips and preserves support for large, highly compressible pages. Requested rows, including all elements of a repeated row, still require memory proportional to the returned data. Batching does not bound total reader memory: encoded page and decompression buffers remain page-sized. BYTE_STREAM_SPLIT currently copies and retains the entire encoded section for byte-lane access (non-null value count × physical type width), after validating its size against the bytes present.

## Concurrency

Use `WithNP(n)` to set the number of parallel goroutines. The default is 4.

`WithNP` controls parallel work performed inside a single operation. It does not make concurrent method calls on one reader or writer safe. Callers must serialize all operations on each `Writer`, `CSVWriter`, or `JSONWriter` instance—writes must not overlap other writes, flushes, or finalization—with one exception on `JSONWriter`: `Decode` may be called concurrently with other `Decode` calls as well as with `Write`, `Flush`, and `Close`. Callers must also serialize all operations on each `Reader` or `ColumnReader` instance, with one exception: `GetFirstDataPageHeader`, `GetAllPageHeaders`, and `ReadDictionaryPageValues` may be called concurrently with each other on one open reader, as long as they do not overlap with any other method. When `WithKeyRetriever` is configured, the retriever may be called concurrently if parallel page inspection resolves distinct key metadata.

Separate reader or writer instances do not share mutable library state and may be used concurrently. `io.ReaderAt` is stateless and its implementations must allow concurrent calls, so several readers can share one, such as an `*os.File` or an adapter's reader. To read the same file concurrently, construct a separate `Reader` for each goroutine over the same `io.ReaderAt`:

```go
reader1, err := parquet.NewReader[Row](ctx, r, size)
if err != nil {
    return err
}
reader2, err := parquet.NewReader[Row](ctx, r, size)
if err != nil {
    _ = reader1.Close()
    return err
}

// reader1 and reader2 may now be used by separate goroutines.
```

Schema replacement uses context values from the latest reader operation (excluding `GetFirstDataPageHeader`, `GetAllPageHeaders`, and `ReadDictionaryPageValues`, which do not record their context on the reader) and detaches its cancellation. Constructors honor their supplied context throughout schema initialization.

Each `Reader` has its own logical position; reads through one do not advance the other. `Close` releases the reader's buffers and closes a file only if `OpenFile` or `OpenColumnFile` opened it. A `SetSchemaFromJSON` call that fails keeps the reader's previous schema and buffers.

## Cancellation

Constructors, row and column reads, page and index inspection, Bloom filter queries, skips, resets, writes, and flushes take a `context.Context` first. A read, skip, write, or flush checks it before it starts (`Reader.Rows` checks it before every row) and passes it to handles that implement `parquet.ReaderAtContext`, `parquet.WriterContext`, or `parquet.CloserContext`, so those handles can cancel in-flight I/O; other handles run each call to completion. Readers and writers keep `Close()` for `io.Closer` compatibility. It calls `CloseContext(context.Background())`. Use `CloseContext(ctx)` to supply your own context. After cancellation, the writer still attempts to finish the footer and release resources before reporting the error.

> **Note:** `CloseContext` and `Reset` always detach cancellation from the underlying close operations. An application deadline that expires during cleanup will not abort it. Always check the close error because finalization can still fail if the underlying I/O fails. If your backend I/O can hang indefinitely on close, consider adding a separate transport-level timeout on the handle rather than relying on the context given to these methods.

## Integer widths

Use `int32` for row-group, column and schema indexes, batch size, compression level, truncation length, coordinate precision, decimal precision and scale, binary lengths and adapter stream limits. Check the range before converting runtime values. `Reader.Read` returns an `int64` row count and `PageHeaderInfo.Index` is `int64`. Mode and encryption enums use `int32`. Standard Go I/O byte counts and their context counterparts remain `int`.
