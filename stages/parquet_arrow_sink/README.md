# parquet_arrow_sink

Reads Arrow IPC stream payloads (RecordBatch stream format) into a table and writes Parquet files
using Apache Arrow.

## Configuration

See `parquet_arrow_sink.proto` for full options. Key settings:

- `path`: Parquet file path to write.
- `row_group_size`: optional row group size to use when writing.
- `common.filesystem`: select local, s3, gcs, hdfs, azure, or auto-detect from URI; `common.filesystem_options` holds the per-backend settings (see [`proto/arrow/README.md`](../../proto/arrow/README.md): unset fields keep Arrow's defaults, S3 credentials, flat HDFS fields).
- `compression`: compression codec for parquet output (uncompressed, snappy, gzip, brotli, zstd, lz4, lz4_frame, lzo, bz2).
- `writer_properties`: optional block for all Parquet writer properties, including page sizes, encoding,
  statistics, page index, sorting columns, bloom filters, and content-defined chunking options.
- `write_opts`: optional block to write via Arrow Dataset with hive partitioning. When set, `path`
  is treated as the dataset base directory, and `partition_columns` controls hive partition keys.
- Input payloads must be Arrow IPC streams (for example, produced by `parquet_arrow_source`).

## Single-file mode (no `write_opts`)

Every payload of a run goes into one Parquet file:

- The file is opened on the first payload, with that payload's schema. Each payload (a whole
  table or a record batch) is appended through Parquet's buffered row groups, so row groups
  hold `row_group_size` (or `writer_properties.max_row_group_length`, default 1Mi) rows
  whatever the payload size. A source streaming `OUTPUT_TYPE_RECORD_BATCH` payloads is
  written without ever holding the whole table.
- The footer is written when the stage is destroyed (end of the flow). Until then the file
  is not readable Parquet.
- A payload whose schema differs from the first (field names, types or nullability;
  metadata is ignored) throws and fails the flow; the rows written before it remain a
  valid file.
- An unreadable payload, a filesystem that cannot be resolved, a file that cannot be
  opened and any write error throw and fail the flow. A failure while closing the file in
  the destructor can only be logged.
- With `threads > 1` the one writer is shared under a mutex: row groups follow payload
  arrival order, which is then not deterministic.

## Hive dataset mode (`write_opts`)

Each payload is written as its own dataset write; errors are logged, not thrown.
