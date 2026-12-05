# orc_arrow_sink

Consumes Arrow IPC stream payloads and writes ORC using Apache Arrow's ORC adapter.

## Configuration

See `orc_arrow_sink.proto` for full options. Key settings:

- `path`: ORC output path.
- `common.filesystem`: select local, s3, gcs, hdfs, azure, or auto-detect from URI; `common.filesystem_options` holds the per-backend settings (see [`proto/arrow/README.md`](../../proto/arrow/README.md): unset fields keep Arrow's defaults, S3 credentials, flat HDFS fields).
- `write_options`: ORC write options such as stripe size, compression, batch size, and bloom filters.
