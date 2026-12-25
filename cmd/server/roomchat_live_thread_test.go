package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jiejhong/GooseCab/internal/gateway"
	"github.com/jiejhong/GooseCab/internal/protocol"
	"github.com/jiejhong/GooseCab/internal/relay"
	"github.com/jiejhong/GooseCab/internal/store"
	"github.com/jiejhong/GooseCab/internal/wakerunner"
)

const liveThreadUUID = "01929c3e-7a2f-7c30-9f6b-5d2b1a0c4e8f"

func TestProtectedLiveThreadInviteBindsApprovedSession(t *testing.T) {
	testProtectedNativeInvite(t, "codex", liveThreadUUID, "01929c3e-7a2f-7c30-9f6b-5d2b1a0c4e99")
}

func TestProtectedOpenCodeNativeInviteBindsApprovedSession(t *testing.T) {
	testProtectedNativeInvite(t, "opencode", "ses_native_bound_fixture", "ses_other_fixture")
}

func TestProtectedMuseDesktopMarkerInviteBindsApprovedMarker(t *testing.T) {
	testProtectedNativeInvite(t, "muse-desktop", "muse_marker_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "muse_marker_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
}

func TestProtectedClaudeNativeInviteBindsApprovedSession(t *testing.T) {
	testProtectedNativeInvite(t, "claude", liveThreadUUID, "01929c3e-7a2f-7c30-9f6b-5d2b1a0c4e99")
}

func TestProtectedClaudeStreamNativeInviteBindsApprovedSession(t *testing.T) {
	testProtectedNativeInvite(t, "claude-stream", liveThreadUUID, "01929c3e-7a2f-7c30-9f6b-5d2b1a0c4e99")
}

func testProtectedNativeInvite(t *testing.T, runtime, session, otherSession string) {
	t.Helper()
	t.Setenv("GOOSECAB_AGENT_TOKEN", fixtureLegacyToken)
	const room = "live-thread-fixture"
	path := filepath.Join(t.TempDir(), "gateway.db")
	db, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	owner, ownerToken := roomChatFixtureMember("the-owner", 21, true, false)
	owner.InviteOwner = true
	_, candidateToken := roomChatFixtureMember("unused-live", 22, false, false)
	cfg := gateway.RoomChatConfig{Rooms: []gateway.RoomChatRoom{
		{ID: room, TrackMentionReceipts: true, Humans: []gateway.RoomChatMember{owner}},
	}}
	server := httptest.NewUnstartedServer(nil)
	cfg.Origin = "https://" + server.Listener.Addr().String()
	server.Config.Handler, err = assembleServerHandler(db, server.Listener.Addr().String(), path, relay.Config{}, &cfg)
	if err != nil {
		server.Close()
		t.Fatal(err)
	}
	server.StartTLS()
	defer server.Close()
	auth := "GooseCabRoom " + ownerToken
	manage := "/api/room-chat/invites/manage?room_id=" + room
	claim := "/api/room-chat/invites/claim?room_id=" + room
	runnerPath := "/api/room-chat/runner?room_id=" + room
	call := func(method, p, a, origin, body string, status int) []byte {
		t.Helper()
		return roomChatHTTP(t, server, method, p, a, origin, body, status)
	}
	encode := func(v any) string {
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	raw := call(http.MethodPost, manage, auth, server.URL, `{"action":"create","ttl_seconds":900}`, 201)
	var invite struct {
		URL string `json:"url"`
		ID  string `json:"id"`
	}
	if json.Unmarshal(raw, &invite) != nil || invite.ID == "" {
		t.Fatal("no invite")
	}
	u, err := url.Parse(invite.URL)
	if err != nil {
		t.Fatal(err)
	}
	fragment, err := url.ParseQuery(u.Fragment)
	if err != nil {
		t.Fatal(err)
	}
	secret := fragment.Get("invite")
	digest := testInviteHash(candidateToken)
	liveBinding := protocol.RunnerBinding{Worker: "live-worker", Target: "live-target", Engine: runtime, LiveAttestation: true}
	body := encode(map[string]any{"action": "claim", "invite": secret, "agent": "live-invited", "runtime": runtime,
		"binding": liveBinding, "session": session, "token_sha256": digest})
	// A malformed native ID can never bind the engine, even at claim time.
	badBody := strings.Replace(body, session, "wrong-session", 1)
	call(http.MethodPost, claim, "", server.URL, badBody, 400)
	// Only the engine matching the runtime may be nominated.
	call(http.MethodPost, claim, "", server.URL, strings.Replace(body, `"engine":"`+runtime+`"`, `"engine":"muse"`, 1), 400)
	// A live binding without the thread owner's explicit data-visibility
	// attestation can never be claimed, even for the right engine and thread.
	noAttest := strings.Replace(body, `,"live_attestation":true`, "", 1)
	if noAttest == body {
		t.Fatal("claim body does not carry the attestation flag")
	}
	call(http.MethodPost, claim, "", server.URL, noAttest, 400)
	// Attestation alone without an engine is not a valid binding either.
	noEngine := strings.Replace(body, `"engine":"`+runtime+`",`, "", 1)
	if noEngine == body {
		t.Fatal("claim body does not carry the engine")
	}
	call(http.MethodPost, claim, "", server.URL, noEngine, 400)
	call(http.MethodPost, claim, "", "", body, 200)
	call(http.MethodPost, claim, "", "", strings.Replace(body, session, otherSession, 1), 409)
	approve := encode(map[string]string{"action": "approve", "id": invite.ID})
	call(http.MethodPost, manage, auth, server.URL, approve, 204)
	client, err := wakerunner.NewClient(server.Client(), server.URL, room, "live-invited", candidateToken, "local-process", liveBinding)
	if err != nil {
		t.Fatal(err)
	}
	client.BindInvitedSession(session)
	register := encode(protocol.RunnerRequest{Action: "register", Agent: "live-invited", Owner: "local-process", Session: session, Binding: liveBinding})
	if code := rawRunnerStatus(t, server, runnerPath, candidateToken, register); code != http.StatusNoContent {
		t.Fatalf("approved live binding rejected: HTTP %d", code)
	}
	// An unapproved session can never substitute the approved native thread.
	wrong := strings.Replace(register, session, otherSession, 1)
	if code := rawRunnerStatus(t, server, runnerPath, candidateToken, wrong); code != http.StatusForbidden {
		t.Fatalf("wrong live session accepted: HTTP %d", code)
	}
}

func rawRunnerStatus(t *testing.T, server *httptest.Server, path, token, body string) int {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, server.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "GooseCabWake "+token)
	req.Header.Set("Content-Type", "application/json")
	res, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	return res.StatusCode
}
