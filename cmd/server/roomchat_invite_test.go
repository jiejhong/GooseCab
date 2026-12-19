package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jiejhong/GooseCab/internal/gateway"
	"github.com/jiejhong/GooseCab/internal/protocol"
	"github.com/jiejhong/GooseCab/internal/relay"
	"github.com/jiejhong/GooseCab/internal/store"
	"github.com/jiejhong/GooseCab/internal/wakerunner"
)

func TestProtectedInviteLifecycle(t *testing.T) {
	runProtectedInviteLifecycle(t, &fixtureWakeRuntime{t: t}, "fixture response for synthetic invite message")
}

func runProtectedInviteLifecycle(t *testing.T, rt wakerunner.Runtime, expectedReply string) {
	t.Helper()
	t.Setenv("GOOSECAB_AGENT_TOKEN", fixtureLegacyToken)
	const room = "invite-fixture"
	path := filepath.Join(t.TempDir(), "gateway.db")
	db, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	owner, ownerToken := roomChatFixtureMember("the-owner", 11, true, false)
	owner.InviteOwner = true
	writer, writerToken := roomChatFixtureMember("ordinary-writer", 12, true, false)
	_, candidateToken := roomChatFixtureMember("unused", 13, false, false)
	other, otherToken := roomChatFixtureMember("not-owner-here", 14, true, false)
	other.InviteOwner = true
	cfg := gateway.RoomChatConfig{Rooms: []gateway.RoomChatRoom{
		{ID: room, TrackMentionReceipts: true, Humans: []gateway.RoomChatMember{owner, writer}},
		{ID: "other", TrackMentionReceipts: true, Humans: []gateway.RoomChatMember{other}},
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
	writerAuth := "GooseCabRoom " + writerToken
	manage := "/api/room-chat/invites/manage?room_id=" + room
	list := "/api/room-chat/invites?room_id=" + room
	claim := "/api/room-chat/invites/claim?room_id=" + room
	post := "/api/room-chat/messages?room_id=" + room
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
	create := `{"action":"create","ttl_seconds":900}`
	call(http.MethodPost, manage, writerAuth, server.URL, create, 403)
	call(http.MethodPost, manage, auth, "https://other.invalid", create, 403)
	call(http.MethodGet, list, writerAuth, "", "", 403)
	call(http.MethodGet, list, "GooseCabRoom "+otherToken, "", "", 401)
	raw := call(http.MethodPost, manage, auth, server.URL, create, 201)
	var invite struct {
		URL string `json:"url"`
		ID  string `json:"id"`
	}
	if json.Unmarshal(raw, &invite) != nil || invite.ID == "" {
		t.Fatal("no invite")
	}
	u, err := url.Parse(invite.URL)
	if err != nil || u.RawQuery != "" || u.Path != "/room-chat/invite" {
		t.Fatal("invite must use only a fragment")
	}
	fragment, err := url.ParseQuery(u.Fragment)
	if err != nil || fragment.Get("room_id") != room || len(fragment.Get("invite")) != 43 {
		t.Fatal("invite fragment mismatch")
	}
	secret := fragment.Get("invite")
	call(http.MethodGet, u.Path, "", "", "", 200)
	call(http.MethodGet, u.Path+"?invite="+secret, "", "", "", 404)
	preview := encode(map[string]string{"action": "preview", "invite": secret})
	call(http.MethodPost, claim, "", server.URL, preview, 200)
	call(http.MethodPost, claim, "", "", preview, 200)
	check := func(state string, ready, replied bool) {
		t.Helper()
		data := call(http.MethodGet, list, auth, "", "", 200)
		if strings.Contains(string(data), secret) || strings.Contains(string(data), candidateToken) || strings.Contains(string(data), testInviteHash(candidateToken)) {
			t.Fatal("owner list leaked secret")
		}
		var v struct {
			Invites []store.RoomInvite `json:"invites"`
		}
		if json.Unmarshal(data, &v) != nil || len(v.Invites) != 1 {
			t.Fatalf("invalid invite list %s", data)
		}
		item := v.Invites[0]
		if item.State != state || (item.Delivery == "ready") != ready || item.Replied != replied {
			t.Fatalf("unexpected state %+v", item)
		}
	}
	check("open", false, false)
	sessionID := "fixture-native-session"
	if n, ok := rt.(interface{ ThreadID() string }); ok {
		sessionID = n.ThreadID()
	}
	binding := protocol.RunnerBinding{Worker: "dedicated-worker", Target: "fixed-codex-session"}
	body := encode(map[string]any{"action": "claim", "invite": secret, "agent": "invited", "runtime": "codex", "binding": binding, "session": sessionID, "token_sha256": testInviteHash(candidateToken)})
	register := encode(protocol.RunnerRequest{Action: "register", Agent: "invited", Owner: "local-process", Session: sessionID, Binding: binding})
	call(http.MethodPost, runnerPath, "GooseCabWake "+candidateToken, "", register, 401)
	call(http.MethodPost, claim, "", "https://not-gateway.invalid", body, 403)
	call(http.MethodPost, claim, "", "", body, 200)
	call(http.MethodPost, claim, "", "", strings.Replace(body, "fixed-codex-session", "rebound-session", 1), 409)
	call(http.MethodPost, claim, "", "", strings.Replace(body, testInviteHash(candidateToken), testInviteHash("another credential"), 1), 409)
	call(http.MethodPost, claim, "", server.URL, preview, 409)
	check("pending", false, false)
	call(http.MethodPost, runnerPath, "GooseCabWake "+candidateToken, "", register, 401)
	message := `{"text":"synthetic invite message","mention":{"kind":"agent","id":"invited"}}`
	call(http.MethodPost, post, auth, server.URL, message, 400)
	approve := encode(map[string]string{"action": "approve", "id": invite.ID})
	call(http.MethodPost, manage, writerAuth, server.URL, approve, 403)
	call(http.MethodPost, manage, auth, server.URL, approve, 204)
	call(http.MethodPost, manage, auth, server.URL, approve, 409)
	check("approved", false, false)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err = wakerunner.AwaitCodexInvite(ctx, server.Client(), invite.URL, server.URL, room, "invited", candidateToken, sessionID, binding, nil); err != nil {
		t.Fatal(err)
	}
	call(http.MethodPost, runnerPath, "GooseCabWake "+candidateToken, "", strings.Replace(register, "fixed-codex-session", "wrong-target", 1), 403)
	call(http.MethodPost, runnerPath, "GooseCabWake "+candidateToken, "", strings.Replace(register, sessionID, "wrong-session", 1), 403)
	call(http.MethodPost, "/api/room-chat/runner?room_id=other", "GooseCabWake "+candidateToken, "", register, 401)
	call(http.MethodGet, "/api/room-chat/history?room_id="+room, "GooseCabRoom "+candidateToken, "", "", 401)
	client, err := wakerunner.NewClient(server.Client(), server.URL, room, "invited", candidateToken, "local-process", binding)
	if err != nil {
		t.Fatal(err)
	}
	client.BindInvitedSession(sessionID)
	runner := wakerunner.Runner{Client: client, Runtime: rt, Journal: filepath.Join(t.TempDir(), "journal")}
	if err = runner.Register(ctx); err != nil {
		t.Fatal(err)
	}
	check("approved", true, false)
	call(http.MethodPost, post, auth, server.URL, message, 201)
	if worked, err := runner.Step(ctx); err != nil || !worked {
		t.Fatalf("runner did not reply: %v %v", worked, err)
	}
	check("approved", true, true)
	history := string(call(http.MethodGet, "/api/room-chat/history?room_id="+room, auth, "", "", 200))
	if !strings.Contains(history, expectedReply) {
		t.Fatalf("missing reply: %s", history)
	}
	call(http.MethodPost, manage, auth, server.URL, encode(map[string]string{"action": "revoke", "id": invite.ID}), 204)
	check("revoked", false, false)
	call(http.MethodPost, runnerPath, "GooseCabWake "+candidateToken, "", register, 401)
	call(http.MethodPost, post, auth, server.URL, message, 400)
}

func testInviteHash(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:])
}
