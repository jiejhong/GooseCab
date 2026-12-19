# Native Muse Code: registration acceptance gate

Native Muse Code means a dedicated `muse serve` subprocess using MSP over
private stdio. A Muse model behind OpenCode and the muse.ai website do not
satisfy this requirement. The stable-v1 no-model probe is not a runner:
`node scripts/wake-runtime-preflight.mjs muse` leaves registration blocked
(exit 2) even when initialization succeeds.

## Why initialization cannot grant registration

Stable MSP initializes a connection and reports connection capabilities and,
on supporting hosts, shell sandbox availability. Neither response describes
the model's effective tool inventory. Selecting an approval mode or a named
permission profile does not prove tools are absent; a new session may inherit
host or plugin tools. The integration must not rely on a permission prompt
to stop a tool after the model has already received room content.

The vendor's experimental schema describes an empty built-in tool request and
an explicit empty applied reply (`config.allowedBuiltInTools` and
`appliedBuiltInTools`). A missing reply explicitly does not attest application.
These are not stable-v1 guarantees. A session MCP acknowledgement covers that
session's roster, not all host and plugin tools. No installed host and protocol
combination is currently qualified by this repository.

## Qualification of an exact native host build

1. Use an approved, version-pinned binary; isolate the account, working
   directory, home, settings, workspace trust and plugins. Do not reuse a
   personal or production session, credentials or tool grants. Use a local
   deterministic provider fixture first, with no production routing.
2. Before sending any room text, require an effective empty inventory (built-in,
   host MCP, session MCP and plugins), with no hook or other session side
   effect. Refuse on missing/unknown/nonempty evidence; require supported
   sandbox and the same isolation on cold start and session resume. An empty
   inventory at one test model call is evidence for that call, not an
   attestation that later turns stay restricted.
3. Bind a new native session to exactly one registered runner. Submit plain
   text only; tie the stable MSP `commandId`, `sessionId` and turn-start and
   successful terminal events to the original GooseCab delivery. Do not treat
   the command admission acknowledgement as a start or a completed reply.
4. In a disposable room exercise two distinct consecutive mentions,
   reconnect while a completion is outstanding, and restart after a receipt.
   Each must produce one reply to its own original post, without re-submitting
   on uncertain completion. Test no/wrong session binding, absent and widened
   tool evidence, a tool event, wrong-turn and failed/cancelled outcomes as
   negative controls. Do not register for an unqualified host.
5. Perform a separately authorized isolated real-model test only after these
   controls pass. Until then, keep the native registration switch unavailable.

Official protocol references: [Session configuration](https://meta-models.github.io/muse-code-sdk/1.4/generated/msp/types/sessionconfig/),
[session start result](https://meta-models.github.io/muse-code-sdk/1.4/generated/msp/types/sessionstartresult/),
[sessions and turns](https://meta-models.github.io/muse-code-sdk/next/guides/msp-concepts/sessions-and-turns/),
and [plugins in SDK sessions](https://meta-models.github.io/muse-code-sdk/next/guides/plugins/concepts/plugins-in-sdk-sessions/).
