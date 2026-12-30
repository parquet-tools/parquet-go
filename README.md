# parquet-go

[![](https://img.shields.io/badge/license-Apache%202.0-blue)](https://github.com/parquet-tools/parquet-go/blob/main/LICENSE)
[![](https://img.shields.io/github/v/release/parquet-tools/parquet-go.svg?color=brightgreen&label=version&sort=semver)](https://github.com/parquet-tools/parquet-go/releases)
[![Build on main](https://github.com/parquet-tools/parquet-go/actions/workflows/build.yml/badge.svg?branch=main&event=push)](https://github.com/parquet-tools/parquet-go/actions/workflows/build.yml?query=branch%3Amain+event%3Apush)
[![](https://parquet-tools.github.io/parquet-go/coverage.svg)](https://parquet-tools.github.io/parquet-go/coverage-history.html)

A pure-Go library for reading and writing Apache Parquet files. Use tagged Go structs for a known schema, infer rows from an existing file, or convert JSON and CSV records to Parquet.

[Go API](https://pkg.go.dev/github.com/parquet-tools/parquet-go) · [Examples](docs/examples.md) · [Type mapping](docs/type-mapping.md) · [Compatibility](docs/compatibility.md)

## Installation

For a new project, start in an empty directory and initialize a Go module. Skip this step if your project already has a `go.mod`.

```sh
go mod init example.com/parquet-demo
```

Install the library in that module.

```sh
go get github.com/parquet-tools/parquet-go
```

The package name is `parquet`. The [format package](https://pkg.go.dev/github.com/parquet-tools/parquet-go/format) provides the Parquet Thrift definitions.

CI tests the current Go release and the two preceding releases. See [go.mod](go.mod) for the minimum version. Storage adapters are [separate modules](source/README.md).

## Quick start

After [installation](#installation), save this as `main.go` in the same module and run `go run main.go`. It creates `students.parquet` in the working directory and prints `Ada 20` when it reads the row back. The writer overwrites any existing file at that path.

```go
package main

import (
    "context"
    "fmt"
    "log"

    "github.com/parquet-tools/parquet-go"
)

type Student struct {
    Name string `parquet:"name=name, type=BYTE_ARRAY, logicaltype=STRING"`
    Age  int32  `parquet:"name=age, type=INT32"`
}

func main() {
    if err := run(context.Background()); err != nil {
        log.Fatal(err)
    }
}

func run(ctx context.Context) error {
    const path = "students.parquet"
    w, err := parquet.CreateFile[Student](ctx, path)
    if err != nil {
        return err
    }
    if err := w.Write(ctx, Student{Name: "Ada", Age: 20}); err != nil {
        _ = w.CloseContext(ctx)
        return err
    }
    if err := w.CloseContext(ctx); err != nil {
        return err
    }

    r, err := parquet.OpenFile[Student](ctx, path)
    if err != nil {
        return err
    }
    defer r.CloseContext(ctx)

    for student, err := range r.Rows(ctx) {
        if err != nil {
            return err
        }
        fmt.Println(student.Name, student.Age)
    }
    return nil
}
```

Close the writer before opening the reader. Closing writes the footer that readers need to locate the data. Always check the writer's close error.

## Choosing an API

Each constructor links to its signature on pkg.go.dev.

| Task | Local file | Existing handle |
| --- | --- | --- |
| Read into a tagged struct | [`OpenFile[T]`](https://pkg.go.dev/github.com/parquet-tools/parquet-go#OpenFile) | [`NewReader[T]`](https://pkg.go.dev/github.com/parquet-tools/parquet-go#NewReader) |
| Infer the schema | [`OpenFile[any]`](https://pkg.go.dev/github.com/parquet-tools/parquet-go#OpenFile) | [`NewReader[any]`](https://pkg.go.dev/github.com/parquet-tools/parquet-go#NewReader) |
| Read individual columns | [`OpenColumnFile`](https://pkg.go.dev/github.com/parquet-tools/parquet-go#OpenColumnFile) | [`NewColumnReader`](https://pkg.go.dev/github.com/parquet-tools/parquet-go#NewColumnReader) |
| Write structs | [`CreateFile[T]`](https://pkg.go.dev/github.com/parquet-tools/parquet-go#CreateFile) | [`NewWriter[T]`](https://pkg.go.dev/github.com/parquet-tools/parquet-go#NewWriter) |
| Convert JSON records | [`CreateJSONFile`](https://pkg.go.dev/github.com/parquet-tools/parquet-go#CreateJSONFile) | [`NewJSONWriter`](https://pkg.go.dev/github.com/parquet-tools/parquet-go#NewJSONWriter) |
| Convert flat CSV records | [`CreateCSVFile`](https://pkg.go.dev/github.com/parquet-tools/parquet-go#CreateCSVFile) | [`NewCSVWriter`](https://pkg.go.dev/github.com/parquet-tools/parquet-go#NewCSVWriter) |

The file constructors own the files they open. For an existing handle, pass an `io.ReaderAt` and its byte size for reads or an `io.Writer` for writes. You own the handle and close it after closing the Parquet reader or writer.

## Common tasks

### Read an unfamiliar file

Use `parquet.OpenFile[any](ctx, path)` to infer a Go struct from the file. Inspect `r.Schema().Columns()` to see the column paths. Use `parquet.ConvertToJSONFriendly` to turn inferred rows into JSON-compatible objects.

See [reading without a predefined schema](example/read_without_schema_predefined) and [converting to JSON](example/convert_to_json).

### Read selected columns

Declare just the fields you need. This example reads only the name column from `students.parquet`, the file created in the [Quick start](#quick-start).

```go
type NameOnly struct {
    Name string `parquet:"name=name, type=BYTE_ARRAY, logicaltype=STRING"`
}

r, err := parquet.OpenFile[NameOnly](ctx, "students.parquet")
if err != nil {
    return err
}
defer r.CloseContext(ctx)

for row, err := range r.Rows(ctx) {
    if err != nil {
        return err
    }
    fmt.Println(row.Name)
}
```

The column path, physical type and repetition must match the file. See [projection rules](docs/reading.md#reading-a-subset-of-columns) or use a [column reader](example/column_read) for raw values and levels.

### Process large files

`Rows(ctx)` iterates over rows in batches of 256 by default. Use `parquet.WithBatchSize` to tune this, or pass your own slice to `Read`. Process the returned rows even if the same call reports `io.EOF`. See [batch reads](docs/reading.md#reading-in-batches).

Writers buffer rows and encoded pages. Use `parquet.WithRowGroupSize` to set the target row group size or `Flush(ctx)` to end a group early. See [buffering and memory use](docs/writing.md#buffering-and-row-groups).

### Write JSON or CSV

Pass a [JSON schema](docs/schema.md#json-schema) to `NewJSONWriter` or a [slice of column descriptions](docs/schema.md#csv-metadata) to `NewCSVWriter`. Each write supplies one record. See [JSON rows](example/json_write) and [CSV file conversion](example/csv_to_parquet).

### Use memory or remote storage

Write to a `bytes.Buffer` and read from a `bytes.Reader` as in the [in-memory round trip](example/buffer). The [storage adapters](source/README.md) cover S3, Google Cloud Storage, Azure Blob Storage, Go CDK, HDFS, OpenStack Swift and read-only HTTP.

## Schemas and types

Only exported fields with `parquet` tags participate in a struct schema, including promoted tagged fields. Use a pointer such as `*int32` for an optional integer. Use `string` for text and `[]byte` for binary data.

## Reference

| Guide | Topics |
| --- | --- |
| [Reading](docs/reading.md) | Inferred schemas, projections, batching and skipping rows |
| [Writing](docs/writing.md) | Runtime schemas, flushing, metadata and sorting declarations |
| [Schema definition](docs/schema.md) | Struct tags, JSON schemas, CSV metadata and column paths |
| [Go type mapping](docs/type-mapping.md) | Nullability, nested lists and maps, and lossy conversions |
| [Type system](docs/types.md) | Physical and logical types, numeric ranges, decimals and timestamps |
| [Value conversion](docs/values.md) | Interpreted and raw values, JSON, BSON, UTF-8 and VARIANT |
| [Performance](docs/performance.md) | Prefetching, memory limits, concurrency and cancellation |
| [Errors and recovery](docs/errors.md) | Invalid files, retrying writes and resetting readers |
| [Encoding and compression](docs/encoding.md) | Codecs, data page versions, statistics, checksums and Bloom filters |
| [Encryption](docs/encryption.md) | Footer and column keys, plaintext footers and key retrieval |
| [Geospatial data](docs/geospatial.md) | GeoParquet, GEOMETRY, GEOGRAPHY and GeoJSON |
| [Compatibility](docs/compatibility.md) | Interoperability with other Parquet libraries |
| [Examples](docs/examples.md) | Build instructions and runnable programs |

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for local setup, tests and documentation builds.

## Acknowledgements

This project began as [xitongsys/parquet-go](https://github.com/xitongsys/parquet-go) and its storage adapters, [xitongsys/parquet-go-source](https://github.com/xitongsys/parquet-go-source), both created by Xitong Zhang. It continued from August 2024 as the [hangxie/parquet-go](https://github.com/hangxie/parquet-go) fork, which merged the adapters in during 2025, before moving here. Thanks to Xitong Zhang and everyone who contributed to those projects.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
