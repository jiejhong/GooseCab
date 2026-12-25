//go:build linux

package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jiejhong/GooseCab/internal/protocol"
)

func TestRuntimeOptionsDoNotFallBackToAnotherRuntime(t *testing.T) {
	claude := bindingState{
		Runtime: "claude", ClaudeSDKPrefix: "/tmp/sdk",
		ClaudeBridgeScript: "/tmp/claude-bridge.mjs", ClaudeModel: "pinned-model",
	}
	codex := claude
	codex.Runtime = "codex"
	unpinned := claude
	unpinned.ClaudeModel = " "
	mixed := claude
	mixed.OpenCodeOrigin = "http://127.0.0.1:4096"
	muse := bindingState{Runtime: "muse", MuseBinary: "/bin/vendor/muse", MuseModel: "pinned-muse-model"}
	museOnCodex := muse
	museOnCodex.Runtime = "codex"
	for _, tc := range []struct {
		name                                  string
		binding                               bindingState
		openCodeKey, claudeKey, museKey, want string
	}{
		{name: "legacy Codex", binding: bindingState{Runtime: "codex"}},
		{name: "OpenCode", binding: bindingState{Runtime: "opencode"}, openCodeKey: "/tmp/opencode-key"},
		{name: "Claude", binding: claude, claudeKey: "/tmp/claude-key"},
		{name: "Claude channel", binding: bindingState{Runtime: "claude", Binding: protocol.RunnerBinding{Engine: "claude"}, ClaudeChannelState: "/tmp/channel"}},
		{name: "Claude channel refuses isolated credential", binding: bindingState{Runtime: "claude", Binding: protocol.RunnerBinding{Engine: "claude"}, ClaudeChannelState: "/tmp/channel"}, claudeKey: "/tmp/key", want: "live Claude requires"},
		{name: "Claude channel cannot be used by Codex", binding: bindingState{Runtime: "codex", ClaudeChannelState: "/tmp/channel"}, want: "claude-channel-state requires"},
		{name: "unknown runtime", binding: bindingState{Runtime: "not-a-runtime"}, want: "unknown reply runtime"},
		{name: "reject Claude options for Codex", binding: codex, want: "Claude flags require"},
		{name: "reject OpenCode options for Claude", binding: mixed, claudeKey: "/tmp/claude-key", want: "OpenCode flags require"},
		{name: "require an explicit model", binding: unpinned, claudeKey: "/tmp/claude-key", want: "explicit model"},
		{name: "reject relative key path", binding: claude, claudeKey: "claude-key", want: "absolute SDK"},
		{name: "Muse", binding: muse, museKey: "/tmp/muse-key"},
		{name: "Muse Desktop requires review state", binding: bindingState{Runtime: "muse-desktop", Binding: protocol.RunnerBinding{Engine: "muse-desktop"}}, want: "private review directory"},
		{name: "Muse Desktop", binding: bindingState{Runtime: "muse-desktop", Binding: protocol.RunnerBinding{Engine: "muse-desktop"}, MuseDesktopState: "/tmp/muse-review"}},
		{name: "Muse Desktop refuses credentials", binding: bindingState{Runtime: "muse-desktop", Binding: protocol.RunnerBinding{Engine: "muse-desktop"}, MuseDesktopState: "/tmp/muse-review"}, museKey: "/tmp/muse-key", want: "Muse flags require"},
		{name: "reject Muse options for Codex", binding: museOnCodex, want: "Muse flags require"},
		{name: "require Muse credential", binding: muse, want: "absolute binary"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateRuntimeOptions(tc.binding, tc.openCodeKey, tc.claudeKey, tc.museKey)
			if tc.want == "" && err != nil {
				t.Fatalf("valid runtime options rejected: %v", err)
			}
			if tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("got %v, want error containing %q", err, tc.want)
			}
		})
	}
}

func TestRuntimeCredentialMustBeOutsideMountedPaths(t *testing.T) {
	home := t.TempDir()
	mount := filepath.Join(home, "sdk")
	near := filepath.Join(home, "sdk-credentials")
	for _, p := range []string{mount, near} {
		if err := os.Mkdir(p, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(p, "key"), []byte("non-secret fixture"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	link := filepath.Join(home, "link")
	if err := os.Symlink(mount, link); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{mount, link} {
		if err := requireCredentialOutsideRuntimeMounts(filepath.Join(p, "key"), []string{mount}); err == nil {
			t.Fatalf("credential under %s was not rejected", p)
		}
	}
	if err := requireCredentialOutsideRuntimeMounts(filepath.Join(near, "key"), []string{mount}); err != nil {
		t.Fatalf("separate credential path was rejected: %v", err)
	}
}

func TestIntegratedLiveRuntimeOptions(t *testing.T) {
	const nativeUUID = "01929c3e-7a2f-7c30-9f6b-5d2b1a0c4e8f"
	for _, tc := range []struct {
		name, runtime, engine, session string
		attest, invite, valid          bool
	}{
		{name: "legacy Codex", runtime: "codex", invite: true, valid: true},
		{name: "legacy OpenCode", runtime: "opencode", valid: true},
		{name: "legacy Claude", runtime: "claude", valid: true},
		{name: "legacy Muse", runtime: "muse", valid: true},
		{name: "Codex live", runtime: "codex", engine: "codex", session: nativeUUID, attest: true, invite: true, valid: true},
		{name: "OpenCode live", runtime: "opencode", engine: "opencode", session: "ses_native-fixture", attest: true, invite: true, valid: true},
		{name: "Claude live", runtime: "claude", engine: "claude", session: nativeUUID, attest: true, invite: true, valid: true},
		{name: "Muse Desktop synthetic marker", runtime: "muse-desktop", engine: "muse-desktop", session: "muse_marker_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", attest: true, invite: true, valid: true},
		{name: "Muse Desktop denies native UUID", runtime: "muse-desktop", engine: "muse-desktop", session: nativeUUID, attest: true, invite: true},
		{name: "Muse unsupported live", runtime: "muse", engine: "muse", session: "native-fixture", attest: true},
		{name: "mismatched engine", runtime: "opencode", engine: "claude", session: nativeUUID, attest: true},
		{name: "Codex needs attestation", runtime: "codex", engine: "codex", session: nativeUUID, invite: true},
		{name: "OpenCode needs attestation", runtime: "opencode", engine: "opencode", session: "ses_native-fixture", invite: true},
		{name: "Claude needs attestation", runtime: "claude", engine: "claude", session: nativeUUID, invite: true},
		{name: "missing OpenCode ID", runtime: "opencode", engine: "opencode", attest: true, invite: true},
		{name: "wrong OpenCode ID", runtime: "opencode", engine: "opencode", session: nativeUUID, attest: true, invite: true},
		{name: "wrong Claude ID", runtime: "claude", engine: "claude", session: "ses_native-fixture", attest: true, invite: true},
		{name: "nil Claude ID", runtime: "claude", engine: "claude", session: "00000000-0000-0000-0000-000000000000", attest: true, invite: true},
		{name: "session without engine", runtime: "codex", session: nativeUUID, invite: true},
		{name: "attest without engine", runtime: "codex", attest: true, invite: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			binding := bindingState{Runtime: tc.runtime, Binding: protocol.RunnerBinding{Engine: tc.engine}}
			if got := invitationRuntimeAllowed(tc.runtime, tc.engine); got != tc.invite {
				t.Fatalf("invite eligibility = %v, want %v", got, tc.invite)
			}
			err := validateLiveRuntimeOptions(binding, tc.session, tc.attest)
			if (err == nil) != tc.valid {
				t.Fatalf("native binding validation = %v, valid=%v", err, tc.valid)
			}
		})
	}
}
