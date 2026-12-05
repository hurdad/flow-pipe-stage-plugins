# csv_arrow_sink

Consumes Arrow IPC stream payloads and writes CSV using Apache Arrow's CSV writer.

## Configuration

See `csv_arrow_sink.proto` for full options. Key settings:

- `path`: CSV output path.
- `append`: append to existing file when true.
- `common.filesystem`: select local, s3, gcs, hdfs, azure, or auto-detect from URI; `common.filesystem_options` holds the per-backend settings (see [`proto/arrow/README.md`](../../proto/arrow/README.md): unset fields keep Arrow's defaults, S3 credentials, flat HDFS fields).
- `compression`: select compression codec (auto, uncompressed, snappy, gzip, brotli, zstd, lz4, lz4_frame, lzo, bz2).
- Arrow CSV `WriteOptions` mapped via delimiter, header, quoting style, null string, batch size, IO context, EOL, and header quoting.
