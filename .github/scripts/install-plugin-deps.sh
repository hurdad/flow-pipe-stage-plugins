#!/usr/bin/env bash
# Installs the plugins' build dependencies into an Ubuntu (flow-pipe dev)
# container: Apache Arrow from the Arrow apt repository, pinned to
# ARROW_VERSION, plus the client libraries every stage links.
#
# Used by .github/actions/setup-plugin-deps (container jobs) and by jobs that
# start the dev container themselves with `docker run`.
#
#   ARROW_VERSION   Arrow apt version, e.g. 26.0.1-1 (default below)
#   EXTRA_PACKAGES  space-separated extra apt packages
ARROW_VERSION=${ARROW_VERSION:-26.0.1-1}
EXTRA_PACKAGES=${EXTRA_PACKAGES:-}
set -euo pipefail
# EXTRA_PACKAGES is deliberately unquoted below: word-split into packages.
export DEBIAN_FRONTEND=noninteractive
# nats-server and redis-server (used as extra packages) are in universe.
if [ -f /etc/apt/sources.list.d/ubuntu.sources ]; then
  sed -i 's/^Components: main$/Components: main universe/' /etc/apt/sources.list.d/ubuntu.sources
fi
apt-get update
apt-get install -y --no-install-recommends ca-certificates lsb-release wget curl gnupg git tzdata

distro=$(lsb_release --id --short | tr '[:upper:]' '[:lower:]')
codename=$(lsb_release --codename --short)
wget -q -O /tmp/arrow-apt-source.deb \
  "https://packages.apache.org/artifactory/arrow/${distro}/apache-arrow-apt-source-latest-${codename}.deb"
apt-get install -y --no-install-recommends /tmp/arrow-apt-source.deb
rm /tmp/arrow-apt-source.deb
apt-get update

# shellcheck disable=SC2086 # EXTRA_PACKAGES is word-split on purpose
apt-get install -y --no-install-recommends \
  "libarrow-dev=${ARROW_VERSION}" \
  "libarrow-compute-dev=${ARROW_VERSION}" \
  "libarrow-dataset-dev=${ARROW_VERSION}" \
  "libarrow-acero-dev=${ARROW_VERSION}" \
  "libparquet-dev=${ARROW_VERSION}" \
  "libarrow-s3-dev=${ARROW_VERSION}" \
  libhiredis-dev librdkafka-dev libcurlpp-dev libnats-dev libopencv-dev libgtest-dev \
  ${EXTRA_PACKAGES}
rm -rf /var/lib/apt/lists/*
