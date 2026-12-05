# file_sink

See `file_sink.proto` for full options.

With `append: false` the file is truncated once, when the first payload after
`configure()` arrives; later payloads of the stream are appended. Write errors
(missing directory, full disk) fail the flow.
## Configuration

```yaml
path: "/data/output.bin"
append: false
compression: COMPRESSION_NONE
compression_level: 6
```

## Inputs

- Payload: raw bytes to write to the file. Schema: `bytes` (opaque binary data).

## Outputs

- None (sink stage).
