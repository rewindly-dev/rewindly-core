#!/usr/bin/env bash
set -euo pipefail

# Use CentOS 7 only as an isolated compatibility fixture. Mount just the executable.
binary=${1:?expected a Linux binary}
image=centos:7.9.2009@sha256:be65f488b7764ad3638f236b7b515b3678369a5124c47b8d32916d6487418ea4
docker run --rm --network none --read-only --cap-drop ALL --user 65534:65534 \
  --security-opt no-new-privileges -v "$(realpath "$binary"):/rewindlyd:ro" \
  "$image" bash -ec '
    test "$(getconf GNU_LIBC_VERSION)" = "glibc 2.17"
    /rewindlyd --version
    /rewindlyd --db-type sqlite &
    pid=$!
    for attempt in {1..50}; do
      if [ "$(curl -fs --max-time 1 http://127.0.0.1:13000/healthz)" = ok ]; then
        kill -TERM "$pid"
        wait "$pid"
        exit 0
      fi
      kill -0 "$pid"
      sleep 0.1
    done
    echo "Daemon did not become healthy on glibc 2.17" >&2
    exit 1
  '
