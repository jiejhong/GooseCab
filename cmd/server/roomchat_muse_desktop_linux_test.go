//go:build linux

package main

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/jiejhong/GooseCab/internal/gateway"
	"github.com/jiejhong/GooseCab/internal/protocol"
	"github.com/jiejhong/GooseCab/internal/relay"
	"github.com/jiejhong/GooseCab/internal/store"
	"github.com/jiejhong/GooseCab/internal/wakerunner"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Actual Gateway+SQLite+Runner, synthetic operator witness only. It does not
// validate the Muse GUI or assert a vendor-native conversation/turn ID.
func TestMuseDesktopMarkerRunnerOriginalLinkedReplies(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("private marker review refuses root")
	}
	t.Setenv("GOOSECAB_AGENT_TOKEN", fixtureLegacyToken)
	room := "muse-marker-room"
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
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	auth := "GooseCabRoom " + ownerToken
	manage := "/api/room-chat/invites/manage?room_id=" + room
	post := "/api/room-chat/messages?room_id=" + room
	type entry struct {
		agent, session, body, reply string
		dir                         string
		runner                      *wakerunner.Runner
		source                      protocol.Event
	}
	es := []entry{{agent: "muse-a", session: "muse_marker_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", body: "GC-MUSE-TEST-0123456789abcdef"}, {agent: "muse-b", session: "muse_marker_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", body: "GC-MUSE-TEST-fedcba9876543210"}}
	manualDir := os.Getenv("GC_MUSE_DESKTOP_MANUAL_TEST_DIR")
	if manualDir != "" {
		es = es[:1]
		es[0].session = os.Getenv("GC_MUSE_DESKTOP_MANUAL_TEST_MARKER")
	}
	for i := range es {
		e := &es[i]
		_, token := roomChatFixtureMember(e.agent, byte(27+i), false, false)
		binding := protocol.RunnerBinding{Worker: "worker-" + e.agent, Target: "native-" + e.agent, Engine: "muse-desktop", LiveAttestation: true}
		create := roomChatHTTP(t, server, http.MethodPost, manage, auth, server.URL, `{"action":"create","ttl_seconds":900}`, 201)
		var invite struct{ URL, ID string }
		if json.Unmarshal(create, &invite) != nil || invite.ID == "" {
			t.Fatal("invalid invite")
		}
		claimed := make(chan error, 1)
		go func() {
			claimed <- wakerunner.AwaitRuntimeInvite(ctx, server.Client(), invite.URL, server.URL, room, e.agent, token, e.session, "muse-desktop", binding, nil)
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
		if manualDir != "" {
			e.dir = manualDir
		} else {
			e.dir = t.TempDir()
			if err := os.Chmod(e.dir, 0700); err != nil {
				t.Fatal(err)
			}
			if err := wakerunner.MuseDesktopPair(ctx, e.dir, e.session, true); err != nil {
				t.Fatal(err)
			}
		}
		rt, err := wakerunner.StartMuseDesktop(ctx, e.dir, e.session, e.agent, server.URL, room)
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
		st, err := wakerunner.MuseDesktopReview(ctx, e.dir, e.session, "status", "", "", "", true)
		if err != nil {
			t.Fatal(err)
		}
		if manualDir == "" {
			d, err := wakerunner.MuseDesktopReview(ctx, e.dir, e.session, "dispatch", st.Wake, "", "", true)
			if err != nil {
				t.Fatal(err)
			}
			rt, err := wakerunner.StartMuseDesktop(ctx, e.dir, e.session, e.agent, server.URL, room)
			if err != nil {
				t.Fatal(err)
			}
			e.runner.Runtime = rt
			if _, err := wakerunner.MuseDesktopReview(ctx, e.dir, e.session, "release", st.Wake, d.Prompt, d.Expected, true); err != nil {
				t.Fatal(err)
			}
			e.reply = d.Expected
			if worked, err := e.runner.Step(ctx); !worked || err != nil {
				t.Fatal("released candidate did not complete", worked, err)
			}
		} else {
			t.Logf("Await coordinated GUI operator in %s marker %s wake %s", e.dir, e.session, st.Wake)
			rt, err := wakerunner.StartMuseDesktop(ctx, e.dir, e.session, e.agent, server.URL, room)
			if err != nil {
				t.Fatal(err)
			}
			e.runner.Runtime = rt
			for {
				worked, err := e.runner.Step(ctx)
				if worked && err == nil {
					break
				}
				if !errors.Is(err, wakerunner.ErrRuntimePending) {
					t.Fatalf("manual review failed: %v %v", worked, err)
				}
				select {
				case <-ctx.Done():
					t.Fatal("manual review timed out")
				case <-time.After(time.Second):
				}
			}
			_, e.reply, err = rt.Recover(ctx, st.Wake, "")
			if err != nil {
				t.Fatal(err)
			}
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
		if status.State != "completed" || err != nil || reply == nil || reply.CausationID != e.source.EventID || reply.Actor.ID != e.agent || reply.Payload.(map[string]any)["text"] != e.reply {
			t.Fatalf("wrong reply association %+v %+v %v", status, reply, err)
		}
		if status.TurnID != "marker_"+st.Wake {
			t.Fatal("wrong operator marker receipt")
		}
	}
}
