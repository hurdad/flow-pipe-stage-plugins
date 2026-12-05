# Test driver for tests/e2e: python:3.14-slim (standard library, 3.14 for
# compression.zstd) plus pyarrow pinned by hash for the all-types scenarios.
FROM python:3.14-slim@sha256:f57c4c23b985d95deea5bc5249e2f9c8a512b4cc9d5d3fd31900cbd2f5f0a604
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --require-hashes --only-binary=:all: -r /tmp/requirements.txt \
 && rm /tmp/requirements.txt
