# parquet_arrow_source

Reads a Parquet file with Apache Arrow's Parquet reader and emits Arrow IPC stream payloads
(RecordBatch stream format).

## Configuration

See `parquet_arrow_source.proto` for full options. Key settings:

- `path`: Parquet file path.
- `output_type`: `OUTPUT_TYPE_TABLE` (single payload) or `OUTPUT_TYPE_RECORD_BATCH` (one payload per batch);
  both are serialized as Arrow IPC streams.
- `common.filesystem`: select local, s3, gcs, hdfs, azure, or auto-detect from URI; `common.filesystem_options` holds the per-backend settings (see [`proto/arrow/README.md`](../../proto/arrow/README.md): unset fields keep Arrow's defaults, S3 credentials, flat HDFS fields).
- `batch_size`: optional record batch size when emitting batches.
- `columns`: optional list of columns to read, in that order (empty reads all). Only those
  columns' pages are read, so a query that needs four columns of a wide table reads four.
  A name that is not in the file (or a duplicate) fails `configure()`.
