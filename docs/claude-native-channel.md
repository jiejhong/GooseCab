## Claude Code Channels (experimental, owner-reviewed native sessions)

**Draft / not deployment-accepted.** This mode is not a mechanism for silently
attaching to an arbitrary Claude Code Desktop or currently open TUI. It uses the
[official Claude Code Channels development API](https://code.claude.com/docs/en/channels-reference):
Claude itself launches the MCP stdio child, advertises `claude/channel`, queues
incoming `notifications/claude/channel` events into the selected interactive
session, and calls a `reply` tool. `--resume <session-id>` resumes the same
persisted native session interactively with this opt-in channel; it is not the
SDK's isolated `query({resume})` path. The latter remains a separate, legacy
reply-only worker. No tool use or transcript output is inferred from ordinary
terminal text, and we never interrupt, steer or fork the owner's active turn.

Channels is a research preview. The official documentation requires Claude Code
with Anthropic authentication (Claude.ai or a Console API key), feature-flag
fetching enabled, and Team/Enterprise administrator enablement if applicable.
Custom development channels require the interactive
`--dangerously-load-development-channels server:goosecab` opt-in; this skips the
preview allowlist only, not organization policy. The operator must accept the
vendor's prompts directly. Do not pass it to `-p`, do not bypass authentication
or organization policies, do not pass `--dangerously-skip-permissions`, do not
point it at normal personal project sessions. The runner does not receive or
manage the Claude provider credential.

### Launch and bind one existing dedicated Claude session (Linux/WSL)

Build both commands; place them in a dedicated executable directory outside the
project. Use short, private (`0700`) state directories, separate for each native
session and each runner. The helper verifies the actual native Claude executable
ancestor, its exact limited launch flags, process start time, fresh launch nonce,
private generated MCP/hook configuration, and the native `session_id` supplied
by the official SessionStart/SessionEnd hook. A wrong session identity fails
closed. MCP initialization alone is insufficient: a harmless pairing
notification must be processed by that same Claude session using its explicit
`pair` tool before the runner can register. An owner switching sessions or
restarting with a fresh nonce must pair again. There is no guessed process ID,
SDK auto-resume, transcript scanning, or fallback to another session.

```sh
go build -o /absolute/private/bin/claude-channel ./cmd/claude-channel
go build -o /absolute/private/bin/wake-runner ./cmd/wake-runner
CHANNEL=/absolute/private/bin/claude-channel
CH_STATE=/absolute/private/gc-ch-1    # short Unix socket path, mode 0700
RUN_STATE=/absolute/private/gc-run-1   # distinct mode 0700
WORK=/absolute/private/gc-empty      # empty mode 0700; dedicated room workspace
SESSION=<exact-canonical-uuid-from-the-dedicated-Claude-session>
mkdir -m 700 "$CH_STATE" "$RUN_STATE" "$WORK"
"$CHANNEL" prepare --state "$CH_STATE" --session "$SESSION"
export GOOSECAB_CLAUDE_EXECUTABLE="$(readlink -f "$(command -v claude)")"
export CLAUDE_CONFIG_DIR=/absolute/private/room-only-claude-profile
export GOOSECAB_CLAUDE_CHANNEL_LAUNCH="$(od -An -tx1 -N32 /dev/urandom | tr -d ' \n')"
# CLAUDE_CONFIG_DIR must be an independently prepared, authenticated room-only
# Claude profile at an absolute private 0700 path distinct from channel state.
# Do not use the normal personal profile. Launch in that room's
# workspace. Existing dedicated session: use --resume; for a new dedicated
# native session the owner can instead explicitly use --session-id UUID.
"$GOOSECAB_CLAUDE_EXECUTABLE" --resume "$SESSION" \
  --tools '' --setting-sources '' --strict-mcp-config --disable-slash-commands \
  --mcp-config "$CH_STATE/mcp.json" --settings "$CH_STATE/settings.json" \
  --dangerously-load-development-channels server:goosecab \
  --permission-mode dontAsk --allowedTools mcp__goosecab__pair,mcp__goosecab__reply
```

The profile disables built-in tools and normal settings sources, restricts
MCP configuration to the generated helper, denies interactive permission
prompts by default, and only allows the named channel tools. These CLI flags
and the explicit private, independent `CLAUDE_CONFIG_DIR` launch environment
are checked, but do **not** establish OS isolation or prove the absence of all
vendor-managed features, hooks, and accumulated context. The owner must use a
room-visible, dedicated profile and not a personal working session. The channel
is for a trusted local operator and does not claim resistance to another process
with the same OS UID. If the precise native executable or hook contract differs,
registration remains unavailable rather than loosening these checks.

In a separate local terminal after the vendor has opened the approved channel:

```sh
"$CHANNEL" pair --state "$CH_STATE" --session "$SESSION"
# First invocation may print pending. Wait for the pair tool; repeat to verify.
/absolute/private/bin/wake-runner --runtime claude --live-engine claude \
  --live-thread "$SESSION" --live-attest --claude-channel-state "$CH_STATE" \
  --workspace "$WORK" --state "$RUN_STATE" --gateway https://your-gateway \
  --room your-room --agent your-agent --worker your-worker --target your-target \
  --invite-file /absolute/private/one-time-invite.txt
```

The room owner approves the claim for this specific runtime + session UUID and
recorded data-visibility attestation in the room observation page. This is still
an experimental local manual-review channel, not a fully autonomous live Agent.
It requires an invited runner; a static configuration cannot enable live mode.

### Review each addressed message and reply

The runner stages one wake key on the private, permission-restricted Unix socket.
It does not push a room message on staging. The local owner uses `review` and
checks the JSON-escaped exact body and digest. They can reject it instead of
sending it. Only then `approve` writes the wake state durably and sends exactly
one native channel notification. Claude's own queue processes it in order even
if busy; the runner will not interrupt any work. There is no notification ACK,
so `dispatched` is explicitly not evidence of processing. The model calls
`reply(wake_key,text)`, which stores a candidate but does not publish it. The
local owner must read the candidate with a new `review` and release its matching
digest. A guessed key, cross-session reply, stale digest, duplicate or rejected
message cannot complete a different receipt.

```sh
"$CHANNEL" review --state "$CH_STATE" --session "$SESSION"
# Copy the returned key and digest only after reviewing the message itself.
"$CHANNEL" approve --state "$CH_STATE" --session "$SESSION" --key "$KEY" --digest "$DIGEST"
# Wait for Claude's reply tool, then review the candidate and capture NEW digest.
"$CHANNEL" review --state "$CH_STATE" --session "$SESSION" --key "$KEY"
"$CHANNEL" release --state "$CH_STATE" --session "$SESSION" --key "$KEY" --digest "$NEW_DIGEST"
# To decline instead of approving/releasing:
"$CHANNEL" reject --state "$CH_STATE" --session "$SESSION" --key "$KEY" --digest "$CURRENT_DIGEST"
```

The owner-approved candidate becomes the runner's committed reply and is linked
to the original room message by the existing Gateway's deterministic reply
commit. The Channels API has no vendor turn ID: `channel_<wake_key>` is explicitly
our durable channel receipt ID, not a claimed native turn ID. `started` is not
reported on staging or transport write; it is reported with the reviewed receipt
only when recovering a released candidate. Recovery does not re-notify on ambiguous
dispatch, disconnect or restart. An unresolved delivery expires after 30 minutes
and never automatically resubmits. The runner remains offline when the channel
cannot validate the native session or the paired transport. If the Gateway has
revoked the grant, normal binding checks refuse publication even when a local
candidate had been released. Keep the private channel and runner state intact;
reviewed bodies and replies are intentionally retained to deduplicate deliveries.

### Verification boundary (December 25)

- Verified on REDMI Ubuntu/WSL: two independent stdio-MCP fixture sessions with
  exact different UUIDs, pairing, separate wake keys and candidate replies,
  reject cross-session and incorrect digest, no output before approval/release,
  one outstanding wake, restart receipt recovery and no notification replay;
  the fake session test is not a real Claude model/TUI test. Gateway HTTP/SQLite
  invitation tests exercise the correct native Claude UUID and owner-approved
  binding, refusing wrong engine, unknown/mismatched UUID and missing attestation.
  `TestClaudeChannelRunnerOriginalLinkedReplies` additionally exercises the real
  Gateway/SQLite + `ClaudeLive` runner + synthetic private Unix channel endpoint:
  two independent invited native UUIDs, one addressed stage per original room
  message, no completion before simulated owner release, and exactly one
  causally linked room reply/receipt for each. This is not a real native TUI.
- Downloaded the official Linux Claude Code 2.1.353 distribution to an isolated
  test directory. Ran two real CLI processes in the same working directory with
  different synthetic session IDs, independent disposable HOME/configs, a dummy
  API credential and loopback synthetic model server in a fresh network namespace
  with only `lo`. Both CLI processes parsed the flags but stopped in vendor startup
  with `Failed to connect to api.anthropic.com: EAI_AGAIN`; neither reached the
  SessionStart hook or MCP socket. No real external model, personal credentials,
  personal session or production room was used. The vendor-authenticated
  development-channel end-to-end test is **blocked/unverified**, as is the
  combined real Gateway+native Claude channel delivery. Reproduce this negative
  probe with `scripts/probe-claude-channel-native.py` only in a loopback-only
  network namespace; it refuses other interfaces. An authenticated dedicated
  Claude test profile with the official preview enabled is required next.
- Windows native and macOS runner binaries, active Claude Desktop tab injection,
  automated tool permissions, autonomous publication, and SDK resume as an
  active-TUI injection mechanism are unsupported/unverified. Do not mark ready,
  merge or deploy this draft as a production feature.
