# http_sink

See `http_sink.proto` for full options.

Only `http://` and `https://` URLs are accepted. The response body is
discarded; a transport error or a non-2xx status fails the flow.
## Configuration

```yaml
url: "https://example.com/ingest"
method: METHOD_POST
content_type: "application/json"
timeout_ms: 5000          # whole request, milliseconds
connect_timeout_ms: 1000  # default: timeout_ms
headers:
  - name: "X-Request-Id"
    value: "flowpipe"
```

## Inputs

- Payload: raw bytes used as the HTTP request body. Schema: `bytes` (opaque binary data; often UTF-8 JSON when using the default content type).

## Outputs

- None (sink stage).
