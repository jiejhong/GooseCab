#!/bin/sh
set -eu

if [ "$(uname -s)" != Darwin ] || [ ! -x /usr/bin/sandbox-exec ]; then
  echo "This real-process test requires macOS with /usr/bin/sandbox-exec." >&2
  exit 2
fi
if [ "$#" -gt 1 ]; then
  echo "Usage: $0 [/absolute/path/to/codex]" >&2
  exit 2
fi
binary=${1:-}
if [ -z "$binary" ]; then
  binary=$(command -v codex || true)
fi
case "$binary" in
  /*) ;;
  *) echo "Supply an existing Codex 0.170.0 executable by absolute path." >&2; exit 2 ;;
esac
if [ ! -f "$binary" ] || [ ! -x "$binary" ]; then
  echo "Codex executable is unavailable." >&2
  exit 2
fi

cd "$(dirname "$0")/.."
GOOSECAB_TEST_CODEX_BIN="$binary" GOTOOLCHAIN=local \
  go test -mod=readonly ./cmd/server -run '^TestCodex(WakeRunner|InviteRunner)Process$' -count=1 -v
