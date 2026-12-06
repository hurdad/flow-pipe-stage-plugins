# csv_arrow_source

Reads a CSV file with Apache Arrow's CSV reader and emits Arrow IPC stream payloads.

## Configuration

See `csv_arrow_source.proto` for full options. Key settings:

- `path`: CSV file path.
- `output_type`: `OUTPUT_TYPE_TABLE` (single payload) or `OUTPUT_TYPE_RECORD_BATCH` (one payload per batch).
  - `OUTPUT_TYPE_TABLE` reads the whole file when the stage is configured and
    holds it in memory as one table.
  - `OUTPUT_TYPE_RECORD_BATCH` streams: each payload is one parsed block
    (`read_options.block_size`), read when it is produced, so memory stays at a
    few blocks however large the file. A parse error part-way through the
    file fails the flow; the batches before it have already been emitted.
- `common.filesystem`: select local, s3, gcs, hdfs, azure, or auto-detect from URI; `common.filesystem_options` holds the per-backend settings (see [`proto/arrow/README.md`](../../proto/arrow/README.md): unset fields keep Arrow's defaults, S3 credentials, flat HDFS fields).
- `compression`: select compression codec (auto, uncompressed, snappy, gzip, brotli, zstd, lz4, lz4_frame, lzo, bz2).
- Arrow CSV options mapped from `ReadOptions`, `ParseOptions`, and `ConvertOptions`.
