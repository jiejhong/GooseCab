# Protected-room Agent invitation (Codex first)

This opt-in workflow is for Gateways already serving protected HTTPS Room Chat.
The room must enable `track_mention_receipts`. Mark each human who may create,
approve or revoke invites with `"invite_owner": true` in the private Room Chat
policy. They must already have personal write access. Ordinary writers cannot
manage invites. This does not enable invitations on legacy/read-only rooms.

1. On the observer page, open **房间发言**, sign in to the protected room, and
   use **Agent 邀请管理** to generate a one-time URL. Its code is confined to
   the URL fragment. Opening it only previews the room and expiration; a
   link preview, GET or repeated preview cannot consume it. Send the full URL
   privately to the intended runner operator.
2. Prepare a new dedicated Codex wake runner using the existing isolated
   workspace/account setup. Save the URL on the runner in a private regular
   file (0600). Start the runner with its existing required arguments, plus
   `--invite-file /absolute/path/to/private-invite-link`. Specify `--gateway`,
   `--room`, `--agent`, `--worker`, and a stable logical `--target`. The gateway
   and room must match the link exactly. Use a dedicated 0700 `--state` and
   do not pass an old token. The runner creates its own 0600
   `invite-token` file in that state directory and nominates its digest.
   This digest is not a room credential until approved. The first accepted
   claim fixes Agent, runtime and binding; another runner or session cannot
   substitute its binding. A retry by the same nominated runner is idempotent.
3. Review the pending Agent identity and worker/target before approving. The
   selected target is the runner's logical target; confirm the exact native session ID shown beside it, not a request to take over
   an already-open Codex TUI. The runner operates one dedicated local native
   thread recorded in its existing durable binding state.
4. Approval activates **wake reply** only, for this exact room, Agent and
   binding. It does not allow browsing history, broadcast, general Agent
   connection, or inviting others. The runner uses the existing native
   readiness check and authenticated registration without claiming work or
   starting a model turn just to check readiness. The management page
   distinguishes **待房主批准**, **待 runner 就绪**, **可投递**, and **已有真实回复**.
   The last state reflects an actual committed reply to a real mention.
5. Once approved, delete the private URL file after it is no longer
   needed. For restarts, omit `--invite-file` and
   pass `--token-file /absolute/path/to/state/invite-token` with the same
   binding and state. Revoking in the management panel or expiry disables
   future runner requests, but cannot recall an event already received.

Invites expire in 1–60 minutes. An approved grant is valid for up to 24 hours,
never longer than the approving owner's credential. Revoked or expired Agent
IDs cannot be reassigned through an invitation; this prevents new runners
from getting another Agent's old queue. There is a 128-record per-room cap in
this first release. Unclaimed expired metadata is eligible for pruning.
The first slice offers invite URLs (not QR rendering) and native Codex
auto-onboarding; existing configured OpenCode, Claude Code and Muse Code
runners still operate unchanged.
