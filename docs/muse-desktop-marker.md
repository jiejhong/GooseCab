# Experimental Muse Desktop synthetic acceptance (manual marker)

This is **not native Muse session binding**, **not unattended integration**, and
**not the existing Muse Code MSP runtime**. No supported third-party API for
addressing an existing personal Muse Desktop side chat by stable conversation ID
has been verified. A visible title, list index or Windows UI Automation element
identifier is not proof of a stable native ID.

This prototype exercises a real desktop chat using a **human/operator-reviewed
GUI transport** with one dedicated, shared-test-only marker. Never use this
adapter with personal/work conversations, private data or arbitrary room text.
The runner does not access the desktop, vendor credentials, app data or the
vendor provider API and cannot verify the operator's claimed screenshot
evidence. It cannot constrain the Muse app's tools or accumulated context.
A local operator must independently ensure the selected test side chat is
room-visible and input contains only the harmless generated test prompt.

## Test setup

* Separate test Gateway compiled from this branch (not PR20/PR24 or production),
  with HTTPS, a disposable DB/room and room-owner invitation approval. The
  invitation records runtime and engine **muse-desktop**, not **muse**.
* On Linux/WSL, build `go build -o wake-runner ./cmd/wake-runner` and
  `go build -o muse-desktop-review ./cmd/muse-desktop-review`.
  Use an unprivileged user. Make three independent absolute 0700 directories
  for runner state, review state and empty workspace; keep tokens private.
* In a dedicated test-only Muse side chat, use a new random lowercase
  `muse_marker_<32 hex>` registration marker. Have Muse echo it and visually
  verify its exact value. Do not bind to a title or UI element index.
* Using the review CLI (state is the private review directory), pair once:
  `muse-desktop-review --action pair --state "$review" --observed-marker "$marker" --observed`.
  `--observed` is an explicit operator attestation, not an application check.
* Start the usual invited Runner with private invitation file, gateway, room,
  agent/worker/target and state/workspace flags. Add
  `--runtime muse-desktop --live-engine muse-desktop --live-thread "$marker" --live-attest --muse-desktop-state "$review"`.
  The CLI's historic flag `--live-thread` names the **marker** here, never a
  native session ID; owner UI marks this mode accordingly. Do not use any
  Muse Code binary/model/key flags. No native session is silently created.
* The room owner sends a specifically addressed message whose exact body is
  only `GC-MUSE-TEST-<16 lowercase hex>` (or that text preceded by `@agent `).
  Arbitrary text is refused without forwarding it. The generated output
  nonce depends on marker, wake ID and input nonce, never the full room
  transcript. The review state holds only synthetic test content/metadata.

## One dispatch and explicit release

1. Observe the selected dedicated side chat and verify marker, blank draft,
   and no ongoing assistant turn. Stop on ambiguity. Read the pending wake
   with `--action status --observed`; status does not expose a submit-ready
   prompt or expected reply.
2. Recheck the chat scope, then call
   `muse-desktop-review --action dispatch --state "$review" --observed-marker "$marker" --wake "$wake" --observed`.
   This atomically records the attempt as dispatched **before** returning the
   safe synthetic prompt. It can only expose the prompt once. Do not clear a
   draft, submit to a different chat, retry an uncertain action or read any
   unrelated transcript. Use a supported UI operator to paste and inspect the
   exact prompt and selected chat before separate submission.
3. Observe that exact sent input followed by Muse's exact completed assistant
   reply in the same marker-bearing side chat. Only then call
   `muse-desktop-review --action release --state "$review" --observed-marker "$marker" --wake "$wake" --observed-input "$prompt" --observed-reply "$reply" --observed`.
   The review directory pins the exact gateway/room/agent and marker on runner
   attachment; it cannot be rebound. A wrong marker, wrong wake, wrong prompt,
   wrong reply or missing attestation
   is refused. Operator evidence is not a vendor receipt. Runner uses
   `marker_<wake>` as local correlation receipt, **not native turn ID**.
4. An ambiguous dispatch remains pending, even after a Runner restart, and
   does not present the prompt again. Do not send again. Re-observe the
   actual side chat before release, or explicitly reject. An unresolved wake
   will time out visibly under the existing pending budget.
5. Verify the Gateway's original event causation, exactly one reply and
   repeated Runner step with no duplicate. Reject wrong marker or a draft
   that belongs to another chat. Revoke test invitation and stop test runner
   when complete. Do not modify the current production Gateway.

## Verification and limits

* Default `go test` covers marker binding, strict synthetic-only body,
  no release before dispatch/witness, wrong marker/input/output, busy queue,
  restart recovery, no duplicate dispatch, symlink guard and a real local
  Gateway+SQLite with two synthetic operator receipts and exact original
  causation. This is distinct from actual Muse GUI behavior.
* Optional `TestMuseDesktopMarkerRunnerOriginalLinkedReplies` manual mode
  accepts `GC_MUSE_DESKTOP_MANUAL_TEST_DIR` and
  `GC_MUSE_DESKTOP_MANUAL_TEST_MARKER` pointing only to a paired dedicated
  review state. It uses a local disposable HTTPS Gateway, approved invitation
  and real Runner, waits up to three minutes for visual operator dispatch and
  release, and verifies original-linked completion plus no second wake.
* 2026-12-25 REDMI: personal Muse Windows 7.16.0.0; dedicated Beta and Alpha chats were independently visibly paired with random
  markers, and separate real local Gateway wakes were staged, dispatched
  through supported desktop UI, visually answered exactly, released and read
  back. Switching between side chats revealed only their own synthetic test
  history. The tests reconstructed the Runtime for recovery and asserted
  original causation, exact reply and no duplicate. Beta PASS 48.08 s (prior
  to scope pinning); Alpha PASS 50.26 s on the final functional tree with
  gateway/room/agent scope pinning. The local manual runs were separate
  disposable Gateway instances; two-marker same-Gateway routing is covered
  by the automated synthetic-operator fixture.
  No arbitrary user conversation or app credentials were accessed.
* The manual release is an explicit safety boundary, not proof of an
  autonomous runner or the native conversation identity. No supported vendor
  native API was found; no production room nor cross-host SJ gateway exercised
  by this local test. A raw vendor GUI adapter, native ID/evidence, and
  unattended posting remain unverified. Do not advertise this as native
  Muse support.
