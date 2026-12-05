# ============================================================
# Build stage plugin (dev image target)
# ============================================================
ARG FLOW_PIPE_TAG=main-ubuntu26.04
# Apache Arrow from the Arrow apt repository, pinned so the dev (headers)
# and runtime (shared libraries) stages always get the same release. The
# runtime package names carry the major version (libarrow2600 for 26.x):
# update ARROW_SOVERSION together with ARROW_VERSION. Since Arrow 26, S3 is a
# separate library: libarrow-s3-dev / libarrow-s3-2600 (note the hyphen).
ARG ARROW_VERSION=26.0.1-1
ARG ARROW_SOVERSION=2600

FROM ghcr.io/hurdad/flow-pipe-dev:${FLOW_PIPE_TAG} AS dev
ARG ARROW_VERSION

USER root

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
    ca-certificates \
    tzdata \
    lsb-release \
    wget \
 && wget https://packages.apache.org/artifactory/arrow/$(lsb_release --id --short | tr 'A-Z' 'a-z')/apache-arrow-apt-source-latest-$(lsb_release --codename --short).deb \
 && apt-get install -y --no-install-recommends \
    ./apache-arrow-apt-source-latest-$(lsb_release --codename --short).deb \
 && rm apache-arrow-apt-source-latest-$(lsb_release --codename --short).deb \
 && apt-get update \
 && apt-get install -y --no-install-recommends \
    libarrow-dev=${ARROW_VERSION} \
    libarrow-compute-dev=${ARROW_VERSION} \
    libarrow-dataset-dev=${ARROW_VERSION} \
    libarrow-acero-dev=${ARROW_VERSION} \
    libparquet-dev=${ARROW_VERSION} \
    libarrow-s3-dev=${ARROW_VERSION} \
    libhiredis-dev \
    librdkafka-dev \
    libcurlpp-dev \
    libnats-dev \
    libopencv-dev \
    libgtest-dev \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /build
COPY . .

RUN cmake -S . -B build -G Ninja \
    -DBUILD_TESTING=ON \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_INSTALL_PREFIX=${CMAKE_PREFIX_PATH} \
 && cmake --build build \
 && ctest --test-dir build --output-on-failure \
 && cmake --install build


# ============================================================
# Runtime image with plugin
# ============================================================
FROM ghcr.io/hurdad/flow-pipe-runtime:${FLOW_PIPE_TAG} AS runtime
ARG ARROW_VERSION
ARG ARROW_SOVERSION

# The flow-pipe runtime image runs as 65532; install as root, then drop
# back at the end of the file.
USER root

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
    ca-certificates \
    tzdata \
    lsb-release \
    wget \
 && wget https://packages.apache.org/artifactory/arrow/$(lsb_release --id --short | tr 'A-Z' 'a-z')/apache-arrow-apt-source-latest-$(lsb_release --codename --short).deb \
 && apt-get install -y --no-install-recommends \
    ./apache-arrow-apt-source-latest-$(lsb_release --codename --short).deb \
 && rm apache-arrow-apt-source-latest-$(lsb_release --codename --short).deb \
 && apt-get update \
 && apt-get install -y --no-install-recommends \
    libarrow${ARROW_SOVERSION}=${ARROW_VERSION} \
    libarrow-compute${ARROW_SOVERSION}=${ARROW_VERSION} \
    libarrow-dataset${ARROW_SOVERSION}=${ARROW_VERSION} \
    libarrow-acero${ARROW_SOVERSION}=${ARROW_VERSION} \
    libparquet${ARROW_SOVERSION}=${ARROW_VERSION} \
    libarrow-s3-${ARROW_SOVERSION}=${ARROW_VERSION} \
    libhiredis1.1.0 \
    librdkafka1 \
    libcurlpp0t64 \
    libnats3.12 \
    libopencv-core410 \
    libopencv-dnn410 \
    libopencv-imgcodecs410 \
    libopencv-imgproc410 \
 && rm -rf /var/lib/apt/lists/*

COPY --from=dev \
  /opt/flow-pipe/plugins/*.so \
  /opt/flow-pipe/plugins/

COPY --from=dev \
  /opt/flow-pipe/lib/ \
  /opt/flow-pipe/lib/

ENV FLOW_PIPE_PLUGIN_PATH=/opt/flow-pipe/plugins

USER 65532:65532
