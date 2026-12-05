# Flow Pipe Stage Plugins

[![CI](https://github.com/hurdad/flow-pipe-stage-plugins/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hurdad/flow-pipe-stage-plugins/actions/workflows/ci.yml)
[![CodeQL](https://github.com/hurdad/flow-pipe-stage-plugins/actions/workflows/codeql.yml/badge.svg?branch=main)](https://github.com/hurdad/flow-pipe-stage-plugins/actions/workflows/codeql.yml)
[![codecov](https://codecov.io/gh/hurdad/flow-pipe-stage-plugins/branch/main/graph/badge.svg)](https://codecov.io/gh/hurdad/flow-pipe-stage-plugins)

Collection of Flow-Pipe stage plugins implemented in C++20.

## Plugins

- Arrow Acero transform (filter / project / aggregate / join / sort queries)
- CSV Arrow source
- CSV Arrow sink
- File source
- File sink
- HTTP sink
- JSON Arrow source
- Kafka source
- Kafka sink
- NATS source
- NATS sink
- NATS JetStream source
- NATS JetStream sink
- OpenCV DNN inference transform
- OpenCV resize letterbox transform
- ORC Arrow source
- ORC Arrow sink
- Parquet Arrow source
- Parquet Arrow sink
- Redis pub/sub source
- Redis pub/sub sink
- Redis stream source
- Redis stream sink
- TCP source
- TCP sink
- UDP source
- UDP sink

## Requirements

- Flow-Pipe runtime installed at `/opt/flow-pipe` (headers + runtime shared library).
- CMake 3.20+ and a C++20 compiler.
- Protobuf development libraries.
- libcurlpp development libraries.
- librdkafka development libraries (Kafka stages).
- hiredis development libraries (Redis stages).
- libnats development libraries (NATS stages).
- Apache Arrow 26+ from the Apache Arrow apt repository (Arrow stages):
  `libarrow-dev`, `libarrow-compute-dev`, `libarrow-dataset-dev`,
  `libarrow-acero-dev`, `libparquet-dev` and `libarrow-s3-dev` (Arrow 26 moved
  S3 into its own library). Ubuntu universe's `libarrow-dev` is built without
  S3 and is refused at configure time. Filesystem options for the Arrow stages
  are described in [`proto/arrow/README.md`](proto/arrow/README.md).

## Build

```sh
cmake -S . -B build
cmake --build build
```

Plugins link with `-Wl,--no-undefined`, so a missing library fails the build
rather than the `dlopen()` at run time. Configure with
`-DFLOWPIPE_PLUGINS_NO_UNDEFINED=OFF` for sanitizer builds.

### Format

The CMake build provides a `format` target when `clang-format` is available.

```sh
cmake --build build --target format
```

### S3 integration tests

`arrow_s3_integration_tests` runs the Arrow sinks and sources against a live
S3 server ([SeaweedFS](https://github.com/seaweedfs/seaweedfs); MinIO no
longer publishes community images). It creates and deletes its own bucket, and
skips every test unless the endpoint and credentials are set:

```sh
docker compose -f tests/seaweedfs/compose.yml up -d --wait
export FLOWPIPE_TEST_S3_ENDPOINT=127.0.0.1:8333
export FLOWPIPE_TEST_S3_ACCESS_KEY=flowpipe-test          # tests/seaweedfs/s3.json
export FLOWPIPE_TEST_S3_SECRET_KEY=flowpipe-test-secret
ctest --test-dir build -R arrow_s3_integration_tests --output-on-failure
docker compose -f tests/seaweedfs/compose.yml down -v
```

The credentials in `tests/seaweedfs/s3.json` are for this local test server only.

## Install

The shared libraries install to `/opt/flow-pipe/plugins`.

```sh
cmake --install build
```

## Flow examples

Sample flow definitions live in `flows/`, including a CSV-to-Parquet Arrow
pipeline that uses the `csv_arrow_source` and `parquet_arrow_sink` stages.
