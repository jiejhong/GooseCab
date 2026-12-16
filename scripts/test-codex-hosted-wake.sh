#!/bin/sh
set -eu

if [ "$#" -ne 4 ] || [ "$1" != "--run-two-synthetic-turns" ]; then
  echo "Usage: $0 --run-two-synthetic-turns /absolute/path/to/native-codex /tmp/goosecab-codex-hosted.XXXXXX approved-model-id" >&2
  exit 2
fi
if [ "$(uname -s)" != Darwin ] || [ ! -x /usr/bin/sandbox-exec ]; then
  echo "The hosted Codex test requires macOS Seatbelt." >&2
  exit 2
fi
case "$2" in
  /*) ;;
  *) echo "Supply an absolute native Codex executable." >&2; exit 2 ;;
esac
if [ ! -f "$2" ] || [ ! -x "$2" ]; then
  echo "The native Codex executable is unavailable." >&2
  exit 2
fi

cd "$(dirname "$0")/.."
GOOSECAB_CODEX_HOSTED_BIN="$2" GOOSECAB_CODEX_HOSTED_HOME="$3" GOOSECAB_CODEX_HOSTED_MODEL="$4" \
  GOOSECAB_CODEX_HOSTED_CONFIRM=two-synthetic-codex-turns \
  GOPROXY=off GOFLAGS= GOWORK=off GOTOOLCHAIN=local \
  go test -mod=readonly -tags goosecab_hosted_codex ./cmd/server -run '^TestCodexHostedSyntheticWake$' -count=1 -v
