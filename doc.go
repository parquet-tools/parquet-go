// Package parquet reads and writes Apache Parquet files.
//
// # Reading and Writing
//
// Row-oriented access uses generic [Reader] and [Writer] types parameterized by a
// struct, a pointer to a struct, or any (for inferred or runtime schemas):
//
//   - [OpenFile] and [NewReader] create a [Reader]; read rows with [Reader.Rows]
//     or [Reader.Read].
//   - [OpenColumnFile] and [NewColumnReader] create a [ColumnReader] for reading
//     and skipping individual leaf columns with repetition and definition levels.
//   - [CreateFile] and [NewWriter] create a typed [Writer]; [CreateJSONFile] /
//     [NewJSONWriter] and [CreateCSVFile] / [NewCSVWriter] write JSON and CSV rows.
//
// Constructors accept any [io.ReaderAt] (with its byte size) or [io.Writer],
// including [*os.File], [*bytes.Reader], and [*bytes.Buffer]. Handles that also
// implement [ReaderAtContext], [WriterContext], or [CloserContext] receive the
// operation context for cancellable I/O. Cloud and remote storage adapters live
// in separate sub-modules under source/{azblob,gcs,gocloud,hdfs,http,s3,swift}.
//
// # Configuration and Schemas
//
// Readers and writers are configured per instance with functional [ReaderOption],
// [WriterOption], and shared [Option] values (such as [WithNP], [WithSchema],
// [WithCompressionCodec], [WithCRCMode], [WithFooterKey], and [WithEnforceUTF8]).
// Schemas can come from Go struct tags, JSON schema strings, CSV metadata slices,
// raw [*format.SchemaElement] slices, or a [*SchemaHandler]. Columns are addressed
// by [ColumnPath] (file field names below the schema root).
//
// # Errors
//
// Use [errors.Is] with sentinel errors such as [ErrInvalidFile], [ErrUnsupported],
// [ErrSchemaMismatch], [ErrInvalidOption], [ErrMissingKey], [ErrDecryption],
// [ErrResetRequired], [ErrWriterClosed], and [ErrIncompleteFile]. Read errors
// matching [ErrInvalidFile] also match one of the concrete format error types
// ([FooterError], [ColumnTypeError], [ColumnChunkError], [PageError],
// [ChecksumError], [UnknownValueError], [VariantError], [TextError], or
// [IndexError]) via [errors.As] to identify which part of the file is damaged.
// Rejected writer rows return a [*RowError].
package parquet
