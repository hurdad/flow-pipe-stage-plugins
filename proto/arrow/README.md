# Arrow protos

A protobuf mirror of Arrow's filesystem option types, so the Arrow stages
(`csv_arrow_*`, `json_arrow_source`, `orc_arrow_*`, `parquet_arrow_*`) can
express object-store settings in their YAML `config`. Packages are
`flowpipe.v1.arrow.*`, built as the `stage_arrow_proto` library.

The filesystem protos are ported from payload-manager's `proto/arrow/` and
should stay in step with it (only the package names differ).

| Proto | Messages |
|---|---|
| `arrow_common.proto` | `Common`, `FileSystemOptions` (oneof), `FileSystem`, `Compression`, `OutputType` enums |
| `arrow_schema.proto` | `ColumnType` |
| `arrow_fs_s3.proto` | `S3Options`, `S3ProxyOptions`, `S3CredentialsKind` |
| `arrow_fs_gcs.proto` | `GcsOptions`, `GcsCredentials` |
| `arrow_fs_azure.proto` | `AzureOptions`, `AzureCredentials`, `AzureCredentialKind` |
| `arrow_fs_hdfs.proto` | `HdfsOptions` |

## They mirror an external shape

These messages track Arrow's own `arrow::fs::*Options` structs and describe
nothing about flow-pipe. Do not rename fields to suit local taste.

The `flowpipe.v1.` prefix keeps the generated C++ out of Arrow's namespace, so
`flowpipe::v1::arrow::fs::s3::S3Options` (the proto mirror) and
`arrow::fs::S3Options` (the live struct) coexist. `util/arrow.h` converts
between them (`ToArrowS3Options`, `ToArrowGcsOptions`, `ToArrowAzureOptions`,
`ToArrowHdfsOptions`, used by `ResolveFileSystem`).

## Namespace mapping

```
flowpipe.v1.arrow.common.Common            -> flowpipe::v1::arrow::common::Common
flowpipe.v1.arrow.common.FileSystemOptions -> flowpipe::v1::arrow::common::FileSystemOptions
flowpipe.v1.arrow.fs.s3.S3Options          -> flowpipe::v1::arrow::fs::s3::S3Options
flowpipe.v1.arrow.fs.gcs.GcsOptions        -> flowpipe::v1::arrow::fs::gcs::GcsOptions
flowpipe.v1.arrow.fs.azure.AzureOptions    -> flowpipe::v1::arrow::fs::azure::AzureOptions
flowpipe.v1.arrow.fs.hdfs.HdfsOptions      -> flowpipe::v1::arrow::fs::hdfs::HdfsOptions
```

## Unset fields keep Arrow's defaults

Several Arrow options default to something other than the proto3 zero value:
`S3Options.tls_verify_certificates` (true), `scheme` ("https"), the timeouts
(-1), `load_frequency` (900), `background_writes` (true), `smart_defaults`
("standard"), the proxy port (-1), and the Azure authorities, schemes and
`background_writes`. Those fields are proto3 `optional`, and the conversion
starts from Arrow's own defaults, overriding a field only when the
configuration sets it. That includes setting it to false or zero.

Before, every field was copied unconditionally: a minimal `s3:` block turned
TLS certificate verification off, left the scheme empty and set both timeouts
to zero. When you mirror a new Arrow option whose default is not zero, make it
`optional` too and guard it with `has_*()`.

### S3 credentials

`credentials_kind` unset means the default AWS provider chain (environment,
profile, instance metadata), as in Arrow. Anonymous access must be asked for
with `S3_CREDENTIALS_KIND_ANONYMOUS`.

| `credentials_kind` | Needs |
|---|---|
| unset / `S3_CREDENTIALS_KIND_DEFAULT` | nothing |
| `S3_CREDENTIALS_KIND_ANONYMOUS` | nothing (public buckets only) |
| `S3_CREDENTIALS_KIND_EXPLICIT` | `access_key` and `secret_key`; `session_token` optional |
| `S3_CREDENTIALS_KIND_ROLE` | `role_arn`; `session_name`, `external_id`, `load_frequency` optional |
| `S3_CREDENTIALS_KIND_WEB_IDENTITY` | the `AWS_WEB_IDENTITY_TOKEN_FILE` / `AWS_ROLE_ARN` environment |

Setting `access_key`/`secret_key` without a kind implies `EXPLICIT`.
`EXPLICIT` without both keys, or keys alongside another kind, is refused when
the stage is configured. Prefer the default chain with the standard AWS
environment variables where possible: keys in a flow file must be protected
like any other secret.

`retry_max_attempts` selects the AWS standard retry strategy with that many
attempts; unset keeps the SDK default. `scheme` must be `http` or `https`;
`sse_customer_key` must be the raw 32-byte key.

### HDFS

HDFS follows Arrow 23+ `HdfsOptions`, where the connection settings went
private behind `Configure*()`. The fields are flat (`host`, `port`, `user`,
`kerb_ticket`, `extra_conf`, `buffer_size`, `replication`,
`default_block_size`); the old nested `connection_config` (field 1) is
reserved. `replication` unset keeps Arrow's 3.

## Backends

S3 is always built; on Arrow 26+ it lives in `libarrow_s3` (`libarrow-s3-dev`,
CMake package `ArrowS3`) and every target that includes `util/arrow.h` links
it through the `stage_arrow_fs` interface library. GCS, Azure and HDFS follow
how the installed Arrow was built (`ARROW_GCS`, `ARROW_AZURE`, `ARROW_HDFS` in
`arrow/util/config.h`); a backend Arrow lacks answers `NotImplemented` at
configure time of the stage rather than failing to compile.

## Arrow type support by format

What each Arrow data type becomes when written by a sink stage and read back by the matching
source stage (`json_arrow_source`: read from JSON lines, with `explicit_schema` where
`ColumnType` can express the type). Generated by `tests/arrow_types_roundtrip_tests.cc`
(Arrow 26), which checks every cell; nulls and edge values (integer limits, NaN/±inf, empty
and non-UTF-8 binary, unicode, years 0001 and 9999) are in every column.

- **yes**: same type, same values.
- **as `T`**: read back as `T`, values unchanged.
- **sink error**: the sink cannot write the type. It **logs the error and does not throw**,
  so a flow keeps running and a job still exits 0 with no output (see below).
- **sink throws**: the sink cannot write the type and throws, which fails the flow
  (parquet_arrow_sink).
- **read error**: the file is written but the source refuses it (error logged, the source
  fails to configure).
- **n/a**: JSON has no spelling for the type.

| Type | Parquet | ORC | CSV | JSON |
|---|---|---|---|---|
| `null` | yes | sink error | yes | yes |
| `bool` | yes | yes | yes | yes |
| `int8` | yes | yes | yes | yes |
| `int16` | yes | yes | yes | yes |
| `int32` | yes | yes | yes | yes |
| `int64` | yes | yes | yes | yes |
| `uint8` | yes | sink error | yes | yes |
| `uint16` | yes | sink error | yes | yes |
| `uint32` | yes | sink error | yes | yes |
| `uint64` | yes | sink error | yes | yes |
| `float16` | yes | sink error | read error | read error |
| `float32` | yes | yes | yes | yes |
| `float64` | yes | yes | yes | yes |
| `decimal32(9,2)` | as `decimal128(9, 2)` | sink error | as `double` | n/a |
| `decimal64(18,4)` | as `decimal128(18, 4)` | sink error | as `double` | n/a |
| `decimal128(38,10)` | yes | yes | yes | yes |
| `decimal128(5,0)` | yes | yes | yes | yes |
| `decimal256(76,20)` | yes | sink error | read error | yes |
| `string` | yes | yes | yes | yes |
| `large_string` | as `string` | as `string` | yes | yes |
| `string_view` | as `string` | sink error | sink error | n/a |
| `binary` | yes | yes | sink error | n/a |
| `large_binary` | as `binary` | as `binary` | sink error | n/a |
| `binary_view` | as `binary` | sink error | sink error | n/a |
| `fixed_size_binary(3)` | yes | as `binary` | sink error | n/a |
| `date32` | yes | yes | yes | yes |
| `date64` | as `date32[day]` | read error | yes | yes |
| `time32[s]` | as `time32[ms]` | sink error | yes | yes |
| `time32[ms]` | yes | sink error | yes | yes |
| `time64[us]` | yes | sink error | yes | yes |
| `time64[ns]` | yes | sink error | yes | yes |
| `timestamp[s]` | as `timestamp[ms]` | read error | yes | yes |
| `timestamp[ms]` | yes | read error | yes | yes |
| `timestamp[us]` | yes | read error | yes | yes |
| `timestamp[ns]` | yes | yes | yes | yes |
| `timestamp[s,UTC]` | as `timestamp[ms, tz=UTC]` | read error | yes | as `timestamp[s]` |
| `timestamp[ms,UTC]` | yes | read error | as `string` | as `string` |
| `timestamp[us,UTC]` | yes | read error | as `string` | as `string` |
| `timestamp[ns,UTC]` | yes | yes | yes | as `string` |
| `timestamp[us,Asia/Kolkata]` | as `timestamp[us, tz=UTC]` | read error | as `string` | as `string` |
| `timestamp[us] (1900..2200)` | yes | as `timestamp[ns]` | yes | yes |
| `timestamp[ms,UTC] (1900..2200)` | yes | as `timestamp[ns, tz=UTC]` | as `timestamp[ns, tz=UTC]` | as `string` |
| `duration[s]` | as `int64` | sink error | yes | read error |
| `duration[ms]` | as `int64` | sink error | yes | read error |
| `duration[us]` | as `int64` | sink error | yes | read error |
| `duration[ns]` | as `int64` | sink error | yes | read error |
| `interval[month]` | sink throws | sink error | sink error | n/a |
| `interval[day_time]` | sink throws | sink error | sink error | n/a |
| `interval[month_day_nano]` | sink throws | sink error | sink error | n/a |
| `list<int32>` | yes | yes | sink error | as `list<item: int64>` |
| `large_list<string>` | as `list<element: string>` | as `list<item: string>` | sink error | as `list<item: string>` |
| `list_view<int32>` | as `list<element: int32>` | sink error | sink error | n/a |
| `fixed_size_list<int16,2>` | as `list<element: int16>` | as `list<item: int16>` | sink error | as `list<item: int64>` |
| `struct<a,b<c,d>>` | yes | yes | sink error | as `struct<a: int64, b: struct<c: string, d: list<item: double>>>` |
| `map<string,int32>` | yes | yes | sink error | n/a |
| `dense_union<int32,string>` | sink throws | as `sparse_union` | sink error | n/a |
| `sparse_union<int32,string>` | sink throws | as `sparse_union` | sink error | n/a |
| `dictionary<int32,string>` | as `string` | sink error | as `string` | n/a |
| `run_end_encoded<int32,string>` | sink throws | sink error | sink error | n/a |

Notes:

- Parquet: `parquet_arrow_sink` does not store the Arrow schema in the file
  (`ArrowWriterProperties::store_schema` is not set), so the reader returns Parquet's own
  mapping: `duration` comes back as `int64`, `timestamp[s]`/`time32[s]` as milliseconds,
  `date64` as `date32`, large/view/dictionary types as their plain forms, and a time zone
  name as `UTC` (the instants are unchanged). Unions, intervals and run-end encoded arrays
  cannot be written.
- ORC: no unsigned integers, `float16`, `decimal32/64/256`, `time`, `duration`, interval,
  view, dictionary or run-end encoded types. `orc_arrow_source` reads timestamps (and
  `date64`) at nanosecond resolution, so values outside 1677-09-21..2262-04-11 are written
  but cannot be read back. Writing timestamps needs the IANA time zone database
  (`/usr/share/zoneinfo/GMT`, or `TZDIR`): without it `orc_arrow_sink` fails with "Time zone
  file ... does not exist". The flow-pipe runtime image has no tzdata; the plugin image
  (this repo's Dockerfile) installs it.
- CSV: scalar types only; binary must be valid UTF-8. The source was read with
  `null_values: [""]`, `strings_can_be_null: true`, `quoted_strings_can_be_null: false`
  (so empty strings and nulls stay apart) and `column_types` set from the written type where `ColumnType` can express it.
  `ColumnType` has no time zone and no `decimal32/64`, so those are inferred (as string /
  double / `timestamp[ns, tz=UTC]`). Reading `float16` or `decimal256` is not supported
  by Arrow's CSV reader.
- JSON: `float16` and `duration` conversions are not supported by Arrow's JSON reader;
  lists and structs are inferred (integers as `int64`).
- `csv_arrow_sink` and `orc_arrow_sink` log write errors and never throw
  (`csv_arrow_sink.cc:200`, `orc_arrow_sink.cc:202`): an unsupported type does not fail the
  flow. `parquet_arrow_sink` throws in single-file mode, so the flow fails; its hive dataset
  mode (`write_opts`) still only logs.
