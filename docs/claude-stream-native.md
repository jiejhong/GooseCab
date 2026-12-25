# Claude Code managed native stream-json runner (third-party provider)

**Draft, not deployment-accepted.** `claude-stream` is a separate explicit
runtime/engine. It does not require Claude.ai/Console login or Channels feature
flags. It owns a dedicated, already launched native Claude Code CLI from the
start, and binds its exact canonical session UUID. It is **not** an attachment to
an arbitrary already-open personal TUI or Desktop session, and never falls back
to launching a replacement session when a bound UUID is missing. The existing
`claude` isolated SDK worker and `claude` experimental Channels adapter remain
unchanged. The official documented [`--input-format stream-json` and
`--output-format stream-json`](https://code.claude.com/docs/en/cli-reference)
interface is the transport used by this runner, not keyboard injection or an
undocumented socket frame.

## Scope and safety

- Linux/WSL and native Windows builds: `cmd/claude-stream-runner`. Windows runs
  the provider on Windows itself; no copying auth keys to WSL, a different
  machine, a room, or a generated config. A supplied `--provider-settings`
  path is read **on the same authorized computer**. Only the explicit
  Anthropic-compatible provider URL/credential/model fields are inherited in
  process memory. Existing hooks, status line, permissions and plugin config
  are not loaded. Alternatively establish the provider environment locally
  before launching. Do not supply provider keys to the Gateway or put them in
  shell arguments. Credentials are not logged or persisted by the runner.
- Create separate private runner-state and native-state roots; no shared
  personal profile, working directory, or existing active session. On Linux
  require owned 0700 directories and 0600 private files, non-root. On Windows
  create a protected ACL owned by the current user, with only current user,
  SYSTEM and Administrators principals. The private state is locked, and a
  previous still-live or ambiguous native launch prevents another consumer.
  An unreachable process cannot authorize a replacement UUID. The app avoids
  scanning arbitrary profiles/transcripts and does not claim OS-level sandbox
  isolation. The dedicated context and owner attestation are mandatory.
- The native launch uses a separate HOME, CLAUDE_CONFIG_DIR, empty workspace,
  strict empty MCP config, no built-in tools, no normal settings sources,
  deny-by-default permissions, and `crossSessionInbound: refuse`. Tool output,
  unrelated user replay, unexpected peer origins or wrong UUID fail closed.
  Feature-flag fetching is disabled using the documented environment option;
  no vendor login/availability checks are bypassed.
- The operator provides `--live-attest`; the room owner independently approves
  the exact engine/runtime and UUID through a one-time invitation. Native state
  binds provider endpoint/model fingerprint, session UUID, binary and room
  scope. The operator cannot silently move that state to a different room,
  provider model or review mode. No static live grant or implicit legacy fallback.
- Default mode reviews exact inbound body and outbound result separately at the
  local terminal. Only the operator can approve the displayed digest. For the
  dedicated synthetic acceptance, `--synthetic-only` accepts only exact
  `GC-CLAUDE-TEST-<16 lowercase hex>` (or the exact own @mention followed by it),
  creates a deterministic synthetic marker request, and releases **only** the
  exact `GC-CLAUDE-PONG-…` response. Arbitrary room content is rejected without
  sending it to a model. This automatic test mode is not autonomous normal-room
  message authorization.
- `--replay-user-messages` echoes the exact request UUID, session UUID and body
  before accepting the native `result` event. Result UUID and text are persisted
  for that wake before any publication; no correlation from terminal banners,
  old transcripts or untrusted model claims. The actual native result UUID is
  used as the Gateway's turn correlation ID, not claimed to be the provider's
  opaque internal execution ID. Each approved start is journaled before the
  only write; a duplicate key with a different body fails. Ambiguous start
  fails closed without resubmission; a completed/released result recovers
  from durable local receipt on restart. Gateway publishes with its existing
  deterministic original-message causation ID and atomic completion. Windows
  uses a fsynced temporary file plus `MoveFileEx` write-through replacement
  rather than unsupported directory fsync.

## REDMI Windows setup example

Run as the authorized user who already has legitimate third-party Claude
provider config. Use the explicit installed native `claude.exe` path.

```powershell
go build -o .\claude-stream-runner.exe ./cmd/claude-stream-runner
$uuid = [guid]::NewGuid().ToString()
$runner = 'C:\Users\YOU\AppData\Local\GooseCab\gc-run-test-1'
$native = 'C:\Users\YOU\AppData\Local\GooseCab\gc-native-test-1'
# Create only the common parent if necessary; prepare creates protected roots.
.\claude-stream-runner.exe --state $runner --native-state $native --prepare
# Place the owner's private, fresh invitation in $runner\invite.url. Do not
# publish the invite or copy provider credentials. The file inherits the ACL.
.\claude-stream-runner.exe --state $runner --native-state $native `
  --live-thread $uuid --live-attest --synthetic-only `
  --claude-binary 'C:\absolute\path\to\claude.exe' `
  --provider-settings "$HOME\.claude\settings.json" `
  --gateway https://YOUR-ISOLATED-GATEWAY --room your-room `
  --agent claude-redmi --worker redmi-stream --target dedicated-native `
  --invite-file "$runner\invite.url"
```

For normal/manual review, omit `--synthetic-only` while creating a **new**
dedicated binding; the local owner reviews the exact JSON-escaped content and
enters `approve <digest>` in the runner's terminal for both phases. A rejected
or expired approval fails visibly. On restart specify **the same** saved UUID,
roots, binding, and mode, plus `--resume`; a previously approved invitation is
not re-claimed. No automatic new session on resume failure, and no arbitrary
personal `--resume`. For a local-only two-turn synthetic probe instead of
Gateway joining, use `--probe --synthetic-only` with fresh private roots,
UUID, binary, provider path and attestation; this **does** invoke the configured
model with minimal synthetic prompts. An explicit resume probe recovers older
released receipts and exercises two new synthetic messages without rerunning
old wakes. Linux uses the same flags and a locally authorized provider config
or environment. The binary must run in the same OS environment where that
provider is authorized. A Gateway connection may use a locally configured
HTTPS proxy (not passed to the provider child); normal TLS checks remain.

## Verification and boundaries

- REDMI native Windows, official Claude Code 2.1.353, existing legitimate
  Anthropic-compatible third-party provider, no official login: two synthetic
  stream turns and two turns following explicit same-UUID resume passed using
  the actual Go runner. The actual native replay and result UUIDs were checked.
- `TestClaudeStreamNativeOriginalLinkedReplies` runs real TLS Gateway, SQLite,
  owner invitations and two actual native runner sessions. The default uses
  a deterministic stream fixture; an explicit local real-native invocation
  was also executed on REDMI Windows with the existing provider and only
  synthetic content, PASS. Both original message causation IDs and native
  result UUIDs matched, and restart recovered the released receipt without
  re-waking completed room messages. To repeat on a legitimately configured
  local machine, explicitly set `GC_CLAUDE_STREAM_REAL_NATIVE` to the native
  CLI executable and `GC_CLAUDE_STREAM_REAL_PROVIDER_SETTINGS` to that
  machine's settings path; then run only this test. These variables are never
  required by CI and values need not leave the computer.
- `internal/claudestream` tests: exact two-session isolation, duplicate
  same-wake and changed-body suppression, same-ID restart recovery, mismatched
  scope/UUID refusal, concurrent consumer refusal, ambiguous dispatch no
  resubmission, wrong-session/tool rejection, arbitrary synthetic/non-approved
  normal prompt rejection. Actual SJ/Gateway remote acceptance remains a
  separate test; local Gateway proof is not that deployment.
- Separate research proof `scripts/probe-claude-peer-inbox.py`: two actual
  WSL Claude Code 2.1.353 CLI sessions with independent profiles and only
  loopback Anthropic-compatible fixture; no real credentials. Official
  SessionStart hook exposed distinct same-user 0600 inbox sockets under 0700
  dirs and per-session tokens. The installed CLI debug hint documented the
  existing user frame; authenticated posting targeted one native UUID only,
  triggered exactly one idle peer turn (`origin.kind=peer`), and same-session
  result, with no other session conversation or model request. Public docs
  currently document the auth line and controls but not the full user wire
  schema/ack; see [upstream docs issue #103048](https://github.com/anthropics/claude-code/issues/103048).
  The production-shaped stream runner deliberately does **not** rely on this
  version-limited peer wire, does not use unauthenticated posting or discover
  arbitrary sockets, and does not claim Windows named-pipe or TUI injection.
  The research probe refuses non-loopback network namespaces and keeps its
  generated socket token private. No official login was needed for the managed
  stream path. The older Channels adapter still has its official preview gate.

Do not merge or deploy this draft merely because local fixtures pass.
