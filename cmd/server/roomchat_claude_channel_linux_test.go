//go:build linux

package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jiejhong/GooseCab/internal/claudechannel"
	"github.com/jiejhong/GooseCab/internal/gateway"
	"github.com/jiejhong/GooseCab/internal/protocol"
	"github.com/jiejhong/GooseCab/internal/relay"
	"github.com/jiejhong/GooseCab/internal/store"
	"github.com/jiejhong/GooseCab/internal/wakerunner"
)

// Real Gateway, SQLite, invitation, Runner and ClaudeLive adapter against the
// private channel transport's synthetic endpoint. The actual Claude channel
// stdio contract and manual review state machine are tested separately in
// internal/claudechannel. This is not evidence of vendor TUI authentication.
type mockClaudeChannel struct {
	mu      sync.Mutex
	session string
	record  *claudechannel.Record
	stages  int
}

func (f *mockClaudeChannel) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var q struct{ Session, Key, Body string }
	_ = json.NewDecoder(r.Body).Decode(&q)
	out := map[string]any{"session": f.session}
	if q.Session != f.session {
		w.WriteHeader(409)
		out["error"] = "denied"
		_ = json.NewEncoder(w).Encode(out)
		return
	}
	switch r.URL.Path {
	case "/stage":
		f.stages++
		f.record = &claudechannel.Record{Session: f.session, Key: q.Key, Receipt: "channel_" + q.Key, Status: "staged", Body: q.Body, CreatedAt: time.Now()}
		out["record"] = f.record
	case "/result":
		if f.record == nil || f.record.Key != q.Key {
			w.WriteHeader(409)
			out["error"] = "rejected"
		} else {
			out["record"] = f.record
		}
	}
	_ = json.NewEncoder(w).Encode(out)
}
func (f *mockClaudeChannel) release(t *testing.T, body, reply string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.stages != 1 || f.record == nil || f.record.Body != body {
		t.Fatalf("expected exactly one addressed stage: %+v", f.record)
	}
	f.record.Status = "released"
	f.record.Reply = reply
}
func TestClaudeChannelRunnerOriginalLinkedReplies(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("private channel refuses root")
	}
	t.Setenv("GOOSECAB_AGENT_TOKEN", fixtureLegacyToken)
	room := "claude-channel-room"
	path := filepath.Join(t.TempDir(), "db.sqlite")
	db, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	owner, ownerToken := roomChatFixtureMember("owner", 26, true, false)
	owner.InviteOwner = true
	cfg := gateway.RoomChatConfig{Rooms: []gateway.RoomChatRoom{{ID: room, TrackMentionReceipts: true, Humans: []gateway.RoomChatMember{owner}}}}
	server := httptest.NewUnstartedServer(nil)
	cfg.Origin = "https://" + server.Listener.Addr().String()
	server.Config.Handler, err = assembleServerHandler(db, server.Listener.Addr().String(), path, relay.Config{}, &cfg)
	if err != nil {
		server.Close()
		t.Fatal(err)
	}
	server.StartTLS()
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	auth := "GooseCabRoom " + ownerToken
	manage := "/api/room-chat/invites/manage?room_id=" + room
	post := "/api/room-chat/messages?room_id=" + room
	type entry struct {
		agent, session, body, reply string
		fixture                     *mockClaudeChannel
		runner                      *wakerunner.Runner
		source                      protocol.Event
	}
	es := []entry{{agent: "claude-a", session: "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", body: "message A", reply: "reply A"}, {agent: "claude-b", session: "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb", body: "message B", reply: "reply B"}}
	for i := range es {
		e := &es[i]
		_, token := roomChatFixtureMember(e.agent, byte(27+i), false, false)
		binding := protocol.RunnerBinding{Worker: "worker-" + e.agent, Target: "native-" + e.agent, Engine: "claude", LiveAttestation: true}
		create := roomChatHTTP(t, server, http.MethodPost, manage, auth, server.URL, `{"action":"create","ttl_seconds":900}`, 201)
		var invite struct{ URL, ID string }
		if json.Unmarshal(create, &invite) != nil || invite.ID == "" {
			t.Fatal("invalid invite")
		}
		claimed := make(chan error, 1)
		go func() {
			claimed <- wakerunner.AwaitRuntimeInvite(ctx, server.Client(), invite.URL, server.URL, room, e.agent, token, e.session, "claude", binding, nil)
		}()
		deadline := time.Now().Add(3 * time.Second)
		for {
			pending, err := db.ListRoomInvites(ctx, room, time.Now(), false)
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, v := range pending {
				if v.ID == invite.ID && v.State == "pending" {
					found = true
				}
			}
			if found {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("native invitation did not reach pending")
			}
			time.Sleep(20 * time.Millisecond)
		}
		raw, _ := json.Marshal(map[string]string{"action": "approve", "id": invite.ID})
		roomChatHTTP(t, server, http.MethodPost, manage, auth, server.URL, string(raw), 204)
		if err := <-claimed; err != nil {
			t.Fatal(err)
		}
		dir, err := os.MkdirTemp("", "gc-cr-")
		if err != nil {
			t.Fatal(err)
		}
		defer os.RemoveAll(dir)
		ln, err := net.Listen("unix", filepath.Join(dir, "channel.sock"))
		if err != nil {
			t.Fatal(err)
		}
		if err = os.Chmod(filepath.Join(dir, "channel.sock"), 0600); err != nil {
			t.Fatal(err)
		}
		e.fixture = &mockClaudeChannel{session: e.session}
		httpd := &http.Server{Handler: e.fixture}
		defer httpd.Close()
		go httpd.Serve(ln)
		rt, err := wakerunner.StartClaudeLive(ctx, dir, e.session)
		if err != nil {
			t.Fatal(err)
		}
		client, err := wakerunner.NewClient(server.Client(), server.URL, room, e.agent, token, "fixture-"+e.agent, binding)
		if err != nil {
			t.Fatal(err)
		}
		client.BindInvitedSession(e.session)
		e.runner = &wakerunner.Runner{Client: client, Runtime: rt, Journal: filepath.Join(t.TempDir(), "journal.json")}
		if err = e.runner.Register(ctx); err != nil {
			t.Fatal(err)
		}
		raw, _ = json.Marshal(map[string]any{"text": e.body, "mention": map[string]string{"kind": "agent", "id": e.agent}})
		data := roomChatHTTP(t, server, http.MethodPost, post, auth, server.URL, string(raw), 201)
		if json.Unmarshal(data, &e.source) != nil || e.source.EventID == "" {
			t.Fatal("missing source event")
		}
	}
	for i := range es {
		e := &es[i]
		if worked, err := e.runner.Step(ctx); worked || !errors.Is(err, wakerunner.ErrRuntimeLost) {
			t.Fatal("staging must not confirm a reply", worked, err)
		}
		if worked, err := e.runner.Step(ctx); worked || !errors.Is(err, wakerunner.ErrRuntimePending) {
			t.Fatal("unreleased candidate must remain pending", worked, err)
		}
		e.fixture.release(t, e.body, e.reply)
		if worked, err := e.runner.Step(ctx); !worked || err != nil {
			t.Fatal("released candidate did not complete", worked, err)
		}
		if worked, err := e.runner.Step(ctx); worked || err != nil {
			t.Fatal("duplicate wake", worked, err)
		}
		raw := roomChatHTTP(t, server, http.MethodGet, "/api/room-chat/mentions/status?room_id="+room+"&event_id="+e.source.EventID, auth, "", "", 200)
		var v struct{ Recipients []store.MentionStatus }
		if json.Unmarshal(raw, &v) != nil || len(v.Recipients) != 1 || v.Recipients[0].Runner == nil {
			t.Fatalf("unexpected receipt %s", raw)
		}
		status := v.Recipients[0].Runner
		reply, err := db.EventByID(ctx, room, status.ReplyID)
		if status.State != "completed" || err != nil || reply == nil || reply.CausationID != e.source.EventID || reply.Actor.ID != e.agent {
			t.Fatalf("wrong reply association %+v %+v %v", status, reply, err)
		}
		if status.TurnID != "channel_"+e.fixture.record.Key {
			t.Fatal("wrong channel receipt")
		}
	}
}
