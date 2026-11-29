package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jiejhong/GooseCab/internal/chatmcp"
	"github.com/jiejhong/GooseCab/internal/gateway"
	"github.com/jiejhong/GooseCab/internal/mentionbridge"
	"github.com/jiejhong/GooseCab/internal/protocol"
	"github.com/jiejhong/GooseCab/internal/store"
)

type fixtureMentionSession struct {
	acceptedPath string
	reject       bool
	afterAccept  func()
	beforeReply  func()
}

func (s fixtureMentionSession) Accept(_ context.Context, notice mentionbridge.Notice) error {
	if s.reject {
		return errors.New("fixture session unavailable")
	}
	if notice.SessionID != "existing-fixture" || notice.RoomID != "bridge-room" ||
		notice.EventID != "sender:live" || notice.Sender != (protocol.Actor{Kind: "agent", ID: "sender"}) ||
		notice.Text != "@target live" || len(notice.Key) != 64 {
		return errors.New("unexpected session input")
	}
	stored, err := os.ReadFile(s.acceptedPath)
	if err == nil && string(stored) == notice.Key {
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return errors.New("session input changed across reconnect")
	}
	if err := os.WriteFile(s.acceptedPath, []byte(notice.Key), 0600); err != nil {
		return err
	}
	if s.afterAccept != nil {
		s.afterAccept()
	}
	return nil
}

func (s fixtureMentionSession) Reply(_ context.Context, sessionID, key string) (string, error) {
	if s.beforeReply != nil {
		s.beforeReply()
	}
	stored, err := os.ReadFile(s.acceptedPath)
	if sessionID != "existing-fixture" || err != nil || string(stored) != key {
		return "", errors.New("session has not accepted this key")
	}
	return "@sender synthetic reply", nil
}

func TestProtectedMentionSessionResumesAfterReceipt(t *testing.T) {
	t.Setenv("GOOSECAB_AGENT_TOKEN", fixtureLegacyToken)
	dir := t.TempDir()
	path := filepath.Join(dir, "gateway.db")
	db, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	const room = "bridge-room"
	sender, senderToken := roomChatFixtureMember("sender", 1, true, false)
	target, targetToken := roomChatFixtureMember("target", 2, true, false)
	observer, observerToken := roomChatFixtureMember("observer", 3, false, false)
	otherSender, otherSenderToken := roomChatFixtureMember("sender", 4, true, false)
	otherTarget, _ := roomChatFixtureMember("target", 5, true, false)
	human, _ := roomChatFixtureMember("human", 6, true, false)
	otherHuman, _ := roomChatFixtureMember("human", 7, true, false)
	server := startProtectedRoomFixture(t, db, path, &gateway.RoomChatConfig{Rooms: []gateway.RoomChatRoom{
		{ID: room, TrackMentionReceipts: true, AgentMentionPosts: true, Humans: []gateway.RoomChatMember{human}, Agents: []gateway.RoomChatMember{sender, target, observer}},
		{ID: "other-room", TrackMentionReceipts: true, AgentMentionPosts: true, Humans: []gateway.RoomChatMember{otherHuman}, Agents: []gateway.RoomChatMember{otherSender, otherTarget}},
	}})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	endpoint := "ws" + strings.TrimPrefix(server.URL, "http")
	dialSender := func(roomID, token string) *chatmcp.GatewayBackend {
		t.Helper()
		client, err := chatmcp.Connect(ctx, chatmcp.Config{
			URL: endpoint + "/api/v1/agent/connect", Room: roomID, AgentID: "sender", Token: token,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = client.Close() })
		return client
	}
	client := dialSender(room, senderToken)
	send := func(b *chatmcp.GatewayBackend, id, body string) {
		t.Helper()
		if _, err := b.Send(ctx, chatmcp.SendArgs{MessageID: id, Text: body}); err != nil {
			t.Fatal(err)
		}
	}
	check := func(id, want string) store.MentionStatus {
		t.Helper()
		rows, err := db.MentionStatuses(ctx, room, protocol.Actor{Kind: "agent", ID: "sender"}, id)
		if err != nil || len(rows) != 1 || rows[0].State != want {
			t.Fatalf("%s: want %s, got %+v (%v)", id, want, rows, err)
		}
		return rows[0]
	}

	send(client, "sender:old", "@target history")
	old, err := db.EventByID(ctx, room, "sender:old")
	if err != nil || old == nil {
		t.Fatalf("activation event unavailable: %v", err)
	}
	activation := old.Seq
	binding := mentionbridge.Binding{
		GatewayURL: endpoint + "/api/room-chat/agent", RoomID: room, AgentID: target.ID,
		SessionID: "existing-fixture", ActivationSeq: &activation,
	}
	session := fixtureMentionSession{acceptedPath: filepath.Join(dir, "session-accepted")}
	connect := func(adapter fixtureMentionSession) *mentionbridge.Bridge {
		t.Helper()
		b, err := mentionbridge.Connect(ctx, binding, targetToken, adapter)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = b.Close() })
		return b
	}
	for _, invalid := range []struct {
		room  string
		token string
	}{{room, fixtureLegacyToken}, {"other-room", targetToken}} {
		untrusted := binding
		untrusted.RoomID = invalid.room
		if b, err := mentionbridge.Connect(ctx, untrusted, invalid.token, session); err == nil {
			_ = b.Close()
			t.Fatal("untrusted credential opened the session inbox")
		}
	}
	unarmed := binding
	unarmed.ActivationSeq = nil
	if b, err := mentionbridge.Connect(ctx, unarmed, targetToken, session); err == nil {
		_ = b.Close()
		t.Fatal("bridge enabled without an explicit activation watermark")
	}
	readOnly := binding
	readOnly.AgentID = observer.ID
	readClient, err := mentionbridge.Connect(ctx, readOnly, observerToken, session)
	if err != nil {
		t.Fatal(err)
	}
	defer readClient.Close()
	if done, err := readClient.Step(ctx); err == nil || done {
		t.Fatal("read-only membership could request session work")
	}

	send(dialSender("other-room", otherSenderToken), "sender:other", "@target elsewhere")
	send(dialSender("demo", fixtureLegacyToken), "sender:shared", "@target unauthenticated")
	send(client, "sender:plain", "literal @target chat")
	send(client, "sender:live", "@target live")

	refusing := session
	refusing.reject = true
	bridge := connect(refusing)
	if done, err := bridge.Step(ctx); err == nil || done {
		t.Fatal("unavailable session was reported as accepted")
	}
	check("sender:live", "pending")
	_ = bridge.Close()
	lostAck := session
	lostAck.afterAccept = func() { _ = bridge.Close() }
	bridge = connect(lostAck)
	if done, err := bridge.Step(ctx); err == nil || done {
		t.Fatal("connection loss after acceptance was reported as a reply")
	}
	check("sender:live", "pending")

	interrupted := session
	interrupted.beforeReply = func() {
		check("sender:live", "received")
		_ = bridge.Close()
	}
	bridge = connect(interrupted)
	if done, err := bridge.Step(ctx); err == nil || done {
		t.Fatal("closed connection committed a reply")
	}
	check("sender:live", "received")

	bridge = connect(session)
	if done, err := bridge.Step(ctx); err != nil || !done {
		t.Fatalf("authenticated reply did not resume: %v", err)
	}
	id := check("sender:live", "replied").ReplyEventID
	reply, err := db.EventByID(ctx, room, id)
	if err != nil || reply == nil ||
		reply.Actor != (protocol.Actor{Kind: "agent", ID: target.ID}) {
		t.Fatalf("reply is not correlated to the original: %+v (%v)", reply, err)
	}
	_ = bridge.Close()
	bridge = connect(session)
	if done, err := bridge.Step(ctx); err != nil || done {
		t.Fatalf("history, ordinary chat, or completed reply entered the inbox: %v", err)
	}
	check("sender:old", "pending")
	pending, err := db.PendingMentions(ctx, room, protocol.Actor{Kind: "agent", ID: sender.ID}, 16)
	if err != nil || len(pending) != 0 {
		t.Fatalf("reply text triggered a new private mention: %v", err)
	}
}
