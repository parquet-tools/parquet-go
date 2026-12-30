# Examples

From the repository root, run `make example` to build every program against the current checkout, including the cloud adapters. Binaries go in `build/example/`.

Run either command below from `example/` to use the published versions pinned in its `go.mod`. The first builds all examples.

```sh
GOWORK=off go build -tags example -o ../build/example/ ./...
```

To build selected programs, replace `./...` with directories from the table. This selection covers local files, S3 and HTTP.

```sh
GOWORK=off go build -tags example -o ../build/example/ ./local_flat ./all_types ./s3 ./http_reader
```

| Example | Description |
| --- | --- |
| [local_flat](../example/local_flat) | Write/read flat parquet file |
| [local_nested](../example/local_nested) | Write/read nested structures |
| [read_without_schema_predefined](../example/read_without_schema_predefined) | Read without predefined schema |
| [json_schema](../example/json_schema) | Define schema with JSON |
| [json_write](../example/json_write) | Convert JSON to Parquet |
| [convert_to_json](../example/convert_to_json) | Convert Parquet to JSON |
| [json_nan](../example/json_nan) | Round trip NaN and infinite values through JSON and inspect their bounds |
| [csv_write](../example/csv_write) | CSV writer |
| [csv_to_parquet](../example/csv_to_parquet) | CSV file to Parquet |
| [column_read](../example/column_read) | Read raw column data |
| [compression_level](../example/compression_level) | Per-column codecs and compression levels |
| [type](../example/type) | Type examples |
| [type_alias](../example/type_alias) | Type alias examples |
| [named_types](../example/named_types) | Every column type written, read and rendered through types defined from built-ins |
| [byte_representation](../example/byte_representation) | `string` versus `[]byte` on byte-backed columns |
| [new_logical](../example/new_logical) | New logical types including FLOAT16 and INTEGER |
| [unknown_type](../example/unknown_type) | UNKNOWN logical type (always-null columns) |
| [geospatial](../example/geospatial) | GEOMETRY and GEOGRAPHY examples |
| [bloom_filter](../example/bloom_filter) | Bloom filter |
| [encrypt_write](../example/encrypt_write) | Write and read back encrypted Parquet files |
| [encrypt_read](../example/encrypt_read) | Read encrypted Parquet file |
| [encrypt_read_aad](../example/encrypt_read_aad) | Read encrypted Parquet file with external AAD prefix |
| [encrypt_read_no_key](../example/encrypt_read_no_key) | Read the plaintext columns of an encrypted file without keys |
| [encrypt_read_plaintext_footer](../example/encrypt_read_plaintext_footer) | Read encrypted Parquet file with plaintext footer |
| [encrypt_read_uniform](../example/encrypt_read_uniform) | Read uniformly encrypted Parquet file |
| [datapagev2](../example/datapagev2) | Data Page V2 |
| [date](../example/date) | Date type |
| [all_types](../example/all_types) | Comprehensive type support |
| [dot_in_name](../example/dot_in_name) | Dot in field name |
| [keyvalue_metadata](../example/keyvalue_metadata) | Key-value metadata |
| [writer](../example/writer) | `Writer[T]` over an `io.Writer` |
| [buffer](../example/buffer) | In-memory buffer round trip |
| [s3](../example/s3) | S3 round trip |
| [gcs](../example/gcs) | Google Cloud Storage round trip |
| [azblob](../example/azblob) | Azure Blob Storage round trip |
| [gocloud](../example/gocloud) | Go CDK blob bucket round trip |
| [hdfs](../example/hdfs) | Write to and read from HDFS |
| [swift](../example/swift) | Write to and read from OpenStack Swift |
| [http_reader](../example/http_reader) | Read over HTTP |
| [http_multipart](../example/http_multipart) | Read from a multipart HTTP upload |
