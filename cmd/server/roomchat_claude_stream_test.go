//go:build linux || windows

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jiejhong/GooseCab/internal/claudestream"
	"github.com/jiejhong/GooseCab/internal/gateway"
	"github.com/jiejhong/GooseCab/internal/protocol"
	"github.com/jiejhong/GooseCab/internal/relay"
	"github.com/jiejhong/GooseCab/internal/store"
	"github.com/jiejhong/GooseCab/internal/wakerunner"
)

// Default CI uses a deterministic native-stream contract subprocess. An
// explicit local operator can instead supply the official CLI path and their
// same-machine provider config for the real-model synthetic acceptance.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "-p" {
		fakeClaudeStreamForGateway()
		os.Exit(0)
	}
	os.Exit(m.Run())
}
func fakeClaudeStreamForGateway() {
	session := ""
	for i := 1; i+1 < len(os.Args); i++ {
		if os.Args[i] == "--session-id" || os.Args[i] == "--resume" {
			session = os.Args[i+1]
		}
	}
	sc := bufio.NewScanner(os.Stdin)
	enc := json.NewEncoder(os.Stdout)
	marker := regexp.MustCompile(`GC_STREAM_READY_[0-9a-f]+|GC-CLAUDE-PONG-[0-9a-f]+`)
	for sc.Scan() {
		var msg struct {
			Session string `json:"session_id"`
			UUID    string `json:"uuid"`
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		}
		if json.Unmarshal(sc.Bytes(), &msg) != nil || msg.Session != session {
			os.Exit(3)
		}
		enc.Encode(map[string]any{"type": "user", "session_id": session, "uuid": msg.UUID, "message": map[string]string{"role": "user", "content": msg.Message.Content}})
		enc.Encode(map[string]any{"type": "result", "session_id": session, "uuid": uuid.NewString(), "subtype": "success", "result": marker.FindString(msg.Message.Content)})
	}
}
func TestClaudeStreamNativeOriginalLinkedReplies(t *testing.T) {
	binary := os.Getenv("GC_CLAUDE_STREAM_REAL_NATIVE")
	provider := os.Getenv("GC_CLAUDE_STREAM_REAL_PROVIDER_SETTINGS")
	model := ""
	if binary == "" {
		var e error
		binary, e = os.Executable()
		if e != nil {
			t.Fatal(e)
		}
		t.Setenv("ANTHROPIC_BASE_URL", "http://127.0.0.1:9")
		t.Setenv("ANTHROPIC_API_KEY", "non-secret-fixture")
		model = "fixture"
	} else {
		if !filepath.IsAbs(provider) {
			t.Fatal("explicit real native test requires same-machine provider settings file")
		}
		t.Log("running explicit official CLI / configured provider with synthetic prompts only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Second)
	defer cancel()
	t.Setenv("GOOSECAB_AGENT_TOKEN", fixtureLegacyToken)
	room := "claude-stream-fixture"
	path := filepath.Join(t.TempDir(), "db.sqlite")
	db, e := store.Open(path)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	owner, ownerToken := roomChatFixtureMember("owner", 51, true, false)
	owner.InviteOwner = true
	cfg := gateway.RoomChatConfig{Rooms: []gateway.RoomChatRoom{{ID: room, TrackMentionReceipts: true, Humans: []gateway.RoomChatMember{owner}}}}
	server := httptest.NewUnstartedServer(nil)
	cfg.Origin = "https://" + server.Listener.Addr().String()
	server.Config.Handler, e = assembleServerHandler(db, server.Listener.Addr().String(), path, relay.Config{}, &cfg)
	if e != nil {
		server.Close()
		t.Fatal(e)
	}
	server.StartTLS()
	defer server.Close()
	auth := "GooseCabRoom " + ownerToken
	manage := "/api/room-chat/invites/manage?room_id=" + room
	claim := "/api/room-chat/invites/claim?room_id=" + room
	post := "/api/room-chat/messages?room_id=" + room
	type entry struct {
		agent, session, nonce string
		options               claudestream.Options
		runtime               *claudestream.Runtime
		runner                *wakerunner.Runner
		original              protocol.Event
	}
	es := []entry{{agent: "claude-a", session: uuid.NewString(), nonce: "GC-CLAUDE-TEST-1234567890abcdef"}, {agent: "claude-b", session: uuid.NewString(), nonce: "GC-CLAUDE-TEST-0123456789abcdef"}}
	defer func() {
		for i := range es {
			if es[i].runtime != nil {
				es[i].runtime.Close()
			}
		}
	}()
	enc := func(v any) string {
		b, e := json.Marshal(v)
		if e != nil {
			t.Fatal(e)
		}
		return string(b)
	}
	for i := range es {
		a := &es[i]
		_, token := roomChatFixtureMember(a.agent, byte(52+i), false, false)
		binding := protocol.RunnerBinding{Worker: "worker-" + a.agent, Target: "native-" + a.agent, Engine: "claude-stream", LiveAttestation: true}
		create := roomChatHTTP(t, server, http.MethodPost, manage, auth, server.URL, `{"action":"create","ttl_seconds":900}`, 201)
		var inv struct{ URL, ID string }
		if json.Unmarshal(create, &inv) != nil || inv.ID == "" {
			t.Fatal("invalid invite")
		}
		u, e := url.Parse(inv.URL)
		if e != nil {
			t.Fatal(e)
		}
		fragment, e := url.ParseQuery(u.Fragment)
		if e != nil {
			t.Fatal(e)
		}
		nom := map[string]any{"action": "claim", "invite": fragment.Get("invite"), "agent": a.agent, "runtime": "claude-stream", "binding": binding, "session": a.session, "token_sha256": testInviteHash(token)}
		roomChatHTTP(t, server, http.MethodPost, claim, "", "", enc(nom), 200)
		roomChatHTTP(t, server, http.MethodPost, manage, auth, server.URL, enc(map[string]string{"action": "approve", "id": inv.ID}), 204)
		if e = wakerunner.AwaitRuntimeInvite(ctx, server.Client(), inv.URL, server.URL, room, a.agent, token, a.session, "claude-stream", binding, nil); e != nil {
			t.Fatal(e)
		}
		a.options = claudestream.Options{NativeRoot: filepath.Join(t.TempDir(), "native"), Session: a.session, Binary: binary, ProviderSettings: provider, Model: model, Agent: a.agent, Scope: strings.Repeat(string(rune('a'+i)), 64), SyntheticOnly: true}
		a.runtime, e = claudestream.Start(ctx, a.options)
		if e != nil {
			t.Fatal(e)
		}
		client, e := wakerunner.NewClient(server.Client(), server.URL, room, a.agent, token, "local-"+a.agent, binding)
		if e != nil {
			t.Fatal(e)
		}
		client.BindInvitedSession(a.session)
		a.runner = &wakerunner.Runner{Client: client, Runtime: a.runtime, Journal: filepath.Join(t.TempDir(), "journal.json")}
		if e = a.runner.Register(ctx); e != nil {
			t.Fatal(e)
		}
		if i > 0 {
			time.Sleep(550 * time.Millisecond)
		}
		data := roomChatHTTP(t, server, http.MethodPost, post, auth, server.URL, enc(map[string]any{"text": a.nonce, "mention": map[string]string{"kind": "agent", "id": a.agent}}), 201)
		if json.Unmarshal(data, &a.original) != nil || a.original.EventID == "" {
			t.Fatal("source missing")
		}
	}
	for i := range es {
		a := &es[i]
		if ok, e := a.runner.Step(ctx); !ok || e != nil {
			t.Fatal("native stream delivery failed", ok, e)
		}
		if ok, e := a.runner.Step(ctx); ok || e != nil {
			t.Fatal("duplicate delivery", ok, e)
		}
		data := roomChatHTTP(t, server, http.MethodGet, "/api/room-chat/mentions/status?room_id="+room+"&event_id="+a.original.EventID, auth, "", "", 200)
		var v struct{ Recipients []store.MentionStatus }
		if json.Unmarshal(data, &v) != nil || len(v.Recipients) != 1 || v.Recipients[0].Runner == nil {
			t.Fatal("receipt missing")
		}
		rr := v.Recipients[0].Runner
		reply, e := db.EventByID(ctx, room, rr.ReplyID)
		if rr.State != "completed" || !claudestream.ValidSession(rr.TurnID) || e != nil || reply == nil || reply.CausationID != a.original.EventID || reply.Actor.ID != a.agent {
			t.Fatalf("wrong original-linked native result %+v", rr)
		}
		p, _ := reply.Payload.(map[string]any)
		text, _ := p["text"].(string)
		if !strings.HasPrefix(text, "GC-CLAUDE-PONG-") {
			t.Fatal("unexpected synthetic reply")
		}
		if got, e := a.runtime.ProbeRecoverReleased(ctx); e != nil || got != 1 {
			t.Fatal("cross-session receipt or duplicate", got, e)
		}
		// Resume the same dedicated session; the existing room receipt must stay
		// complete and recover locally without any older native resubmit.
		a.runtime.Close()
		a.options.Resume = true
		a.runtime, e = claudestream.Start(ctx, a.options)
		if e != nil {
			t.Fatal(e)
		}
		a.runner.Runtime = a.runtime
		if got, e := a.runtime.ProbeRecoverReleased(ctx); e != nil || got != 1 {
			t.Fatal("native restart recovery", got, e)
		}
		if ok, e := a.runner.Step(ctx); ok || e != nil {
			t.Fatal("restart re-woke completed message", ok, e)
		}
	}
}
