#!/bin/sh
set -eu

if [ "$(uname -s)" != Darwin ] || [ ! -x /usr/bin/sandbox-exec ]; then
  echo "This real-process test requires macOS with /usr/bin/sandbox-exec." >&2
  exit 2
fi
if [ "$#" -gt 1 ]; then
  echo "Usage: $0 [/absolute/path/to/opencode]" >&2
  exit 2
fi
binary=${1:-}
if [ -z "$binary" ]; then
  binary=$(command -v opencode || true)
fi
case "$binary" in
  /*) ;;
  *) echo "Supply an existing OpenCode v2.0.29 executable by absolute path." >&2; exit 2 ;;
esac
if [ ! -f "$binary" ] || [ ! -x "$binary" ]; then
  echo "OpenCode executable is unavailable." >&2
  exit 2
fi

cd "$(dirname "$0")/.."
# A set binary selects the opt-in test. A failed sandbox, wrong version, or
# incomplete turn fails the command. It never falls back to a mock runtime.
GOOSECAB_TEST_OPENCODE_BIN="$binary" GOTOOLCHAIN=local \
  go test -mod=readonly ./cmd/server -run '^TestOpenCode(WakeRunnerProcess|NativeSessionsThroughGateway)$' -count=1 -v
