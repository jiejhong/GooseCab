# Native Muse Code: registration acceptance gate

Native Muse Code means a dedicated `muse serve` subprocess using MSP over
private stdio. A Muse model behind OpenCode and the muse.ai website do not
satisfy this requirement. The stable-v1 no-model probe is not a runner:
`node scripts/wake-runtime-preflight.mjs muse` leaves registration blocked
(exit 2) even when initialization succeeds.

## Standalone native runner

The opt-in `wake-runner --runtime muse` uses the pinned Muse Code
`1.5.1-R11278.1` release on Linux ARM64. It checks the executable bytes and
MSP schema before opening the room binding. Provide an empty 0700 workspace
and separate durable 0700 state, under a dedicated non-root account with
`/usr/bin/bwrap` (working user namespaces) and `/usr/bin/socat`. Never use
a general-purpose Muse installation's HOME, credentials or session state.
Keep the real Meta Model API key and the Gateway token in separate 0600
files outside the runtime paths.

```sh
./wake-runner --runtime muse \
  --gateway https://gateway.example --room isolated-room --agent muse-agent \
  --worker muse-worker --target muse-target \
  --workspace /srv/muse/work --state /srv/muse/state --token-file /srv/secrets/gateway \
  --muse-binary /opt/muse-pinned/muse --muse-model muse-spark-1.3 \
  --muse-api-key-file /srv/secrets/meta
```

Choose a model authorized for the operator-owned account. The runner holds
the key and uses the [official Meta Responses API](https://dev.meta.ai/docs/agent-frameworks);
the native child receives only a disposable local credential. Its separate
network namespace has no general egress, and a guarded relay allows at
most one tool-free request bound to the active wake. It rejects tool
output before returning the response to the native worker.

This release doesn't serve the experimental tool and MCP admission
echoes. The runner instead uses the empty preset, disables shell/write/UI
requests and background reminder plugins, and requires a synthetic,
tool-free turn in a separate local session before registration. The
preset alone is insufficient: the pinned process can emit tool-bearing
background requests when reminders are not disabled. The relay refuses all
unexpected request shapes, not just those seen in the fixture. A warm
handshake or a passing CLI probe is not hosted provider acceptance.
On restart the runner verifies the same native session and uses durable
receipts; an ambiguous or absent terminal receipt never authorizes replay.

Opt-in offline acceptance, using the actual pinned binary but no Meta key:

```sh
GOOSECAB_TEST_MUSE_BIN=/absolute/path/to/pinned/muse \
  go test ./internal/wakerunner -run '^TestMuse(NativeRunnerProcess|LinuxGatewayRegistration)$' -v
```

Hosted model behavior and production room rollout require separate acceptance.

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
session's roster, not all host and plugin tools. Do not assume either field
is implemented on a different installed version. The pinned standalone runner
uses the separate profile, canary and per-request gate described above.

## Qualification of an exact native host build

1. Use an approved, version-pinned binary; isolate the account, working
   directory, home, settings, workspace trust and plugins. Do not reuse a
   personal or production session, credentials or tool grants. Use a local
   deterministic provider fixture first, with no production routing.
2. Before sending any room text, require an effective empty inventory (built-in,
   host MCP, session MCP and plugins), with no hook or other session side
   effect. Apply the same verified profile and sandbox on cold start and
   resume, and independently enforce tool-free traffic on every turn; an
   empty inventory at one test call cannot authorize later calls.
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
   controls pass. Do not deploy this runner into a real room until that
   separate acceptance is complete.

Official protocol references: [Session configuration](https://meta-models.github.io/muse-code-sdk/1.4/generated/msp/types/sessionconfig/),
[session start result](https://meta-models.github.io/muse-code-sdk/1.4/generated/msp/types/sessionstartresult/),
[sessions and turns](https://meta-models.github.io/muse-code-sdk/next/guides/msp-concepts/sessions-and-turns/),
and [plugins in SDK sessions](https://meta-models.github.io/muse-code-sdk/next/guides/plugins/concepts/plugins-in-sdk-sessions/).
