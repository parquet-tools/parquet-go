# Encryption

The reader and writer support Apache Parquet modular encryption for encrypted footers (`PARE`) and plaintext footers signed with AES-GCM (`PAR1`). Page headers, data pages, dictionary pages, column metadata, column indexes, offset indexes, and bloom filter headers/bitsets are encrypted and decrypted when encryption metadata and the required keys are available.

When encryption is enabled, this writer supports up to 32,768 leaf columns and 32,768 row groups per file. As soon as an encrypted column chunk reaches 32,768 data pages, the writer closes the row group, even if it is smaller than the configured row group size. An optional dictionary page does not count toward the limit. As the limit approaches, the writer converts fewer rows per batch so even one data page per row will fit. This can produce smaller pages in every column and fewer rows per row group. The writer returns an error if the schema or file exceeds the column or row group limit.

Footer mode and column classification interact as follows:

| Footer mode | Plaintext column | Footer-key column | Column-key column |
| --- | --- | --- | --- |
| Encrypted footer (`PARE`) | Page/index/bloom modules are plaintext. The footer key is required to open the encrypted file metadata, regardless of column classification. | Page/index/bloom modules use the footer key; column metadata stays in the encrypted footer. | Page/index/bloom modules use the column key; column metadata is stored only in encrypted column metadata, so readers without the column key see none. |
| Signed plaintext footer (`PAR1`) | Page/index/bloom modules and column statistics are plaintext; readers without keys can read projected plaintext columns. | Page/index/bloom modules use the footer key; plaintext footer metadata is present but statistics are stripped. | Page/index/bloom modules use the column key; plaintext footer metadata is present but statistics are stripped. |

## Choosing column keys

The examples assume a `Student` schema with `name`, `ssn` and `age` columns. Select each encrypted column with `parquet.WithColumnEncrypted(path, opts...)`, where `path` is the leaf's `parquet.ColumnPath`:

- It matches Parquet names, the `name=` value in a struct tag, and never Go field names, the same as `parquet.WithColumnKey`.
- It leaves out the schema root, so `parquet.ColumnPath{"parquet_go_root", "ssn"}` matches only a nested column whose first component is named `parquet_go_root`.

```go
// Omitted path: column is plaintext. Only the footer is encrypted.
pw, err := parquet.NewWriter[Student](ctx, fw,
    parquet.WithFooterKey(footerKey),
)
```

```go
// Footer-key column; sibling unkeyed columns remain plaintext.
pw, err := parquet.NewWriter[Student](ctx, fw,
    parquet.WithFooterKey(footerKey),
    parquet.WithColumnEncrypted(parquet.ColumnPath{"name"}, parquet.ColumnFooterKey()),
)
```

```go
// Encrypt the footer and ssn with separate keys. Other columns stay plaintext.
pw, err := parquet.NewWriter[Student](ctx, fw,
    parquet.WithFooterKey(footerKey),
    parquet.WithColumnEncrypted(parquet.ColumnPath{"ssn"}, parquet.ColumnKey(ssnKey)),
)
```

```go
// Literal column key plus stored key metadata for downstream KMS readers.
pw, err := parquet.NewWriter[Student](ctx, fw,
    parquet.WithFooterKey(footerKey),
    parquet.WithColumnEncrypted(parquet.ColumnPath{"ssn"}, parquet.ColumnKey(ssnKey, []byte("ssn-key-id"))),
)
```

```go
// Writer resolves the column key from metadata through its KeyRetriever.
pw, err := parquet.NewWriter[Student](ctx, fw,
    parquet.WithFooterKey(footerKey),
    parquet.WithColumnEncrypted(parquet.ColumnPath{"ssn"}, parquet.ColumnKeyByMetadata([]byte("ssn-key-id"))),
    parquet.WithKeyRetriever(keyRetriever),
)
```

## Configuring encryption

For callers that build `EncryptionConfig` literally, `ColumnKeys` lists each encrypted column once; an empty or repeated path is a construction error. `parquet.EncryptionColumnKey{Path: p}` is equivalent to `WithColumnEncrypted(p)` and produces `ENCRYPTION_WITH_FOOTER_KEY`. To retrieve by metadata, set non-empty `KeyMetadata` and configure `KeyRetriever`; to use the footer key, leave `Key` and `KeyMetadata` empty or use `ColumnFooterKey()`.

| `ColumnKeys` entry for `p` | How to produce | Resolved behavior |
| --- | --- | --- |
| none | omit `WithColumnEncrypted(p, ...)` | plaintext |
| `{Path: p}` | `WithColumnEncrypted(p)` or `WithColumnEncrypted(p, ColumnFooterKey())` | footer-key, no `KeyMetadata` stored |
| `{Path: p, Key: bytes}` | `WithColumnEncrypted(p, ColumnKey(key))` | column-key, no `KeyMetadata` stored |
| `{Path: p, Key: bytes, KeyMetadata: md}` | `WithColumnEncrypted(p, ColumnKey(key, md))` | column-key plus `KeyMetadata` stored in file |
| `{Path: p, KeyMetadata: md}` plus writer `KeyRetriever` | `WithColumnEncrypted(p, ColumnKeyByMetadata(md))` | retriever called at construction; empty result is an error |
| `{Path: p, KeyMetadata: md}` with no writer `KeyRetriever` | same call without retriever | construction error |

- `ColumnKey` rejects a nil or empty key, so a missing key never falls back to the footer key or the retriever.
- Encryption options copy their byte slices when called, so changing or zeroing a key afterwards reaches no reader or writer.
- `WithEncryption` copies its config the same way. Later options change neither the caller's config nor another writer built from the same option.
- `WithEncryption` replaces everything earlier encryption options set, so pass it before the options that adjust it.

Repeated column options for one path keep the last call, and no conflict detection runs. Applications that compose options dynamically should keep a single owner for each column path.

```go
parquet.WithColumnEncrypted(parquet.ColumnPath{"ssn"}, parquet.ColumnKey(oldKey))
parquet.WithColumnEncrypted(parquet.ColumnPath{"ssn"}, parquet.ColumnFooterKey()) // final state
```

Both `Reader[T]` and `ColumnReader` expose `FileCryptoMetaData()` for inspecting the encryption algorithm and footer key metadata. It returns `nil` for a plaintext footer, including when individual columns are encrypted.

Reader key options, including `parquet.WithColumnKey`, supply key bytes directly. The writer API uses the structured `WithColumnEncrypted` to express column treatment — key metadata, the `ColumnKeyByMetadata` retriever path, and explicit `ColumnFooterKey` selection — none of which have a reader-side analogue.

## Combining footer and column options

To sign the plaintext footer and encrypt only `ssn`, enable `WithPlaintextFooter`.

```go
pw, err := parquet.NewWriter[Student](ctx, fw,
    parquet.WithFooterKey(footerKey),
    parquet.WithPlaintextFooter(true),
    parquet.WithColumnEncrypted(parquet.ColumnPath{"ssn"}, parquet.ColumnKey(ssnKey)),
)
```

Omitting the key option in `WithColumnEncrypted` is equivalent to passing `ColumnFooterKey()`. Here `name` uses the footer key, `ssn` uses a separate key and `age` stays plaintext.

```go
pw, err := parquet.NewWriter[Student](ctx, fw,
    parquet.WithFooterKey(footerKey),
    parquet.WithColumnEncrypted(parquet.ColumnPath{"name"}),
    parquet.WithColumnEncrypted(parquet.ColumnPath{"ssn"}, parquet.ColumnKey(ssnKey)),
)
```

## Retrieving keys by metadata

Writers pass the constructor context to `KeyRetriever`. Readers pass the context of the operation that needs the key. Forward that context to your key service. Return or wrap `ctx.Err()` on cancellation so callers can use `errors.Is`. Readers cache results by metadata. If the retriever hits its own timeout during an optional column lookup, plaintext columns remain readable and reading the encrypted column returns the cached error. If the operation itself is canceled or times out, a later operation can retry the lookup.

```go
keyRetriever := func(ctx context.Context, keyMetadata []byte) ([]byte, error) {
    return lookupKey(ctx, keyMetadata)
}

pw, err := parquet.NewWriter[Student](ctx, fw,
    parquet.WithFooterKeyMetadata([]byte("footer-key-id")),
    parquet.WithColumnEncrypted(parquet.ColumnPath{"ssn"}, parquet.ColumnKeyByMetadata([]byte("ssn-key-id"))),
    parquet.WithKeyRetriever(keyRetriever),
)
```

## AAD prefixes

`WithAADPrefix` sets the file AAD prefix. How a reader treats `parquet.WithAADPrefix` depends on how the file was written:

| File | Reader passes no prefix | Reader passes a prefix |
|------|-------------------------|------------------------|
| Encrypted with `WithSupplyAADPrefix(true)` (prefix not stored) | Fails with "AAD prefix is required" | Used to decrypt; must equal the writer's prefix |
| Encrypted, prefix stored | Stored prefix is used | Must match the stored prefix, or opening fails |
| Encrypted, no prefix | Reads normally | Opening fails |
| Unencrypted | Reads normally | Ignored; add `parquet.WithRequireEncryption(true)` to reject the file at open |

An empty prefix is treated as not supplied.

## Encryption algorithms

- `EncryptionAESGCMV1`: AES-GCM for all modules.
- `EncryptionAESGCMCTRV1`: AES-CTR for page bodies, AES-GCM for metadata modules.

## Security guidance

- Plaintext columns expose values, statistics, indexes, and bloom filters in the clear. Use `ColumnKey(...)` or `ColumnFooterKey()` for sensitive fields.
- Encrypted columns under plaintext-footer mode have `Statistics`, `SizeStatistics`, and `GeospatialStatistics` stripped from the plaintext `ColumnMetaData` and stored only in authenticated `EncryptedColumnMetadata`.
- Under an encrypted footer, a column-key column's `ColumnMetaData` is stored only in `EncryptedColumnMetadata`, as in Arrow and parquet-java. A reader with only the footer key still opens the file and reads the other columns:
  - the column's `MetaData` is nil in the reader's `Footer()`, and in the writer's after closing;
  - reading or inspecting the column fails with `ErrMissingKey` (also aliased as `ErrColumnKeyRequired`), or with the error a failing `KeyRetriever` returned while opening.
- Plaintext-footer encrypted columns still expose page counts, encodings, value counts, offsets, compressed sizes, key metadata, and column names through the plaintext footer. Use encrypted footer mode when those metadata are sensitive.
- Each file should use a unique `(AADPrefix, AADFileUnique)` pair. Reusing the same pair with the same key weakens module-swap protection.
- When a plaintext-footer file is read without the footer key, the footer is not authenticated: `parquet.WithAADPrefix` is compared with the stored prefix as a consistency check only, and the file's identity is proven only when an encrypted column is decrypted.
- By default a reader configured with keys or an AAD prefix still reads an unencrypted file, so an encrypted file swapped for a plaintext one goes unnoticed. `parquet.WithRequireEncryption(true)` rejects unencrypted files at open. Because anyone can write a plaintext footer that claims encryption, the option also requires the footer key for plaintext-footer files and fails at open if the footer signature cannot be verified; readers holding only column keys cannot use it on such files.
- `AES_GCM_CTR_V1` does not authenticate page bodies; use `AES_GCM_V1` when page-data tamper detection is required.

Reader behavior is driven by the file's per-column `CryptoMetadata`: nil means plaintext, `ENCRYPTION_WITH_FOOTER_KEY` means footer-key column, and `ENCRYPTION_WITH_COLUMN_KEY` means column-key column. `parquet.WithColumnKey(path, key)` supplies a direct key for the leaf at `path`, matched against the file's Parquet names; `WithCaseInsensitive(true)` accepts case-only differences, but Go struct field names with different spelling are not accepted. `parquet.WithKeyRetriever` resolves keys from stored `key_metadata`. The reader checks these paths against the file's own schema when it opens, so a reader schema that projects columns or names its root differently does not change which column a key belongs to. Like writer column options, reader column-key paths must omit the schema root; a root name in the option value is treated as an ordinary path component. If a writer intentionally stores `ENCRYPTION_WITH_COLUMN_KEY` while using bytes equal to the footer key, downstream readers can decrypt it either with `parquet.WithColumnKey(path, footerKey)` or with a retriever that returns `footerKey` for that column metadata.

Writer metadata-based keys are strict: `ColumnKeyByMetadata(md)` requires the writer's `KeyRetriever` to return a non-empty AES key at construction time. The reader API still treats missing column-key material as a read-time decryption failure because `parquet.WithColumnKey` carries only key bytes, not expected key metadata.

Compatibility: `apache/parquet-testing` includes mixed plaintext/encrypted plaintext-footer fixtures generated through Parquet C++/parquet-mr test paths, and this repository reads them in interop tests. It does not currently include parquet-cpp 1.x mixed writer fixtures, so compatibility with older readers on writer-produced mixed files is based on Parquet spec compliance rather than direct fixture coverage. Files produced by this library should interoperate with spec-compliant readers when the same keys and AAD configuration are used.

Spec references:

- Modular encryption: https://parquet.apache.org/docs/file-format/data-pages/encryption/
- Bloom filter encryption: https://parquet.apache.org/docs/file-format/bloomfilter/
