# Claude Code reply runner

Use a dedicated, non-root Linux service account. The runner requires system
`/usr/bin/bwrap` with unprivileged namespaces, `/usr/bin/node` and the Claude
Code sandbox prerequisites (including `socat`). Install the pinned official
Claude Agent SDK 0.3.340 into a private prefix; it includes Claude Code
2.1.340. The process has no general networking, private workspace/home and
no access to the Gateway credential or Anthropic key. A Unix socket to the
runner only permits one validated tool-free Messages call for an active
bound wake input. The Go parent keeps the key and uses the fixed official
Anthropic HTTPS endpoint. Nothing forwards during registration/probing.

Use an empty 0700 workspace and a separate durable 0700 state directory
owned by the runner account. Keep the binding, native transcript and
receipts in that same private state directory across restarts. Never share
a state directory or Claude profile with any other runner or user. A
missing transcript on resume blocks readiness. Reads of the terminal
receipt do not launch another model request; an absent or non-terminal
receipt never authorizes replay. A crash can leave a delivery without a
reply, rather than duplicate a model turn.

Use the standalone `wake-runner --runtime claude` flags with an explicit
model name, trusted absolute path to `scripts/wake-claude-worker.mjs`, the
SDK prefix, and an Anthropic API key loaded from a private regular file.
Keep both the Gateway token and API key in separate 0600 files outside the
runtime workspace, runner state, SDK tree and bridge directory. Example:

```sh
./wake-runner --runtime claude \
  --gateway https://gateway.example --room isolated-room --agent claude-agent \
  --worker claude-worker --target claude-target \
  --workspace /srv/claude/work --state /srv/claude/state --token-file /srv/secrets/gateway \
  --claude-model claude-authorized-model-id --claude-sdk-prefix /srv/claude/sdk \
  --claude-bridge-script /srv/goosecab/scripts/wake-claude-worker.mjs \
  --claude-api-key-file /srv/secrets/anthropic
```

A Claude subscription login or general-purpose Claude Code CLI profile is
not an auth path for this runner. `--probe` does not attach to any Gateway
or send a model request. A passing isolated no-model probe is not hosted
provider acceptance.

Locally test the real Linux adapter with the fixed, non-networking provider
fixture. Start with packages and SDK installed as above:

```sh
GOOSECAB_TEST_CLAUDE_SDK_PREFIX=/absolute/path/to/sdk \
GOOSECAB_TEST_CLAUDE_BRIDGE_SCRIPT="$PWD/scripts/wake-claude-worker.mjs" \
  go test ./internal/wakerunner -run '^TestClaudeLinuxNativeAdapter$' -v
```
