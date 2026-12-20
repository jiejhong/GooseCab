package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiejhong/GooseCab/internal/chatmcp"
	"github.com/jiejhong/GooseCab/internal/gateway"
	"github.com/jiejhong/GooseCab/internal/protocol"
	"github.com/jiejhong/GooseCab/internal/relay"
	"github.com/jiejhong/GooseCab/internal/store"
	"github.com/jiejhong/GooseCab/internal/wakerunner"
)

type fixtureWakeRuntime struct {
	t     *testing.T
	keys  []string
	check func()
}

func (*fixtureWakeRuntime) Ready(context.Context) error { return nil }
func (rt *fixtureWakeRuntime) Start(_ context.Context, key, text string, started func(string) error) (string, error) {
	rt.keys = append(rt.keys, key)
	if err := started("turn-" + key[:12]); err != nil {
		return "", err
	}
	if rt.check != nil {
		rt.check()
		rt.check = nil
	}
	return "fixture response for " + text, nil
}
func (rt *fixtureWakeRuntime) Recover(context.Context, string, string) (string, string, error) {
	rt.t.Fatal("finished runtime reply was not recovered locally")
	return "", "", nil
}

type lostWakeResponse struct {
	transport http.RoundTripper
	drop      atomic.Bool
}

func (f *lostWakeResponse) RoundTrip(req *http.Request) (*http.Response, error) {
	var input protocol.RunnerRequest
	body, _ := req.GetBody()
	if body != nil {
		_ = json.NewDecoder(body).Decode(&input)
		_ = body.Close()
	}
	res, err := f.transport.RoundTrip(req)
	if err == nil && input.Action == "complete" && res.StatusCode == http.StatusOK && f.drop.CompareAndSwap(true, false) {
		_, _ = io.Copy(io.Discard, res.Body)
		_ = res.Body.Close()
		return nil, errors.New("synthetic disconnect after Gateway commit")
	}
	return res, err
}

func TestWakeRunnerThroughChatMCP(t *testing.T) {
	t.Setenv("GOOSECAB_AGENT_TOKEN", fixtureLegacyToken)
	const room = "wake-fixture"
	path := filepath.Join(t.TempDir(), "gateway.db")
	db, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sender, senderToken := roomChatFixtureMember("sender", 1, true, false)
	target, targetToken := roomChatFixtureMember("target", 2, false, false)
	ordinary, ordinaryToken := roomChatFixtureMember("ordinary", 3, false, false)
	human, humanToken := roomChatFixtureMember("human", 4, true, false)
	runnerGrant, runnerToken := roomChatFixtureMember("runner-fixture-secret", 5, false, false)
	binding := protocol.RunnerBinding{Worker: "test-worker", Target: "test-codex"}
	target.Runner = &gateway.RoomChatRunner{RunnerBinding: binding, TokenSHA256: runnerGrant.TokenSHA256}
	otherHuman, _ := roomChatFixtureMember("human", 6, true, false)
	cfg := gateway.RoomChatConfig{Rooms: []gateway.RoomChatRoom{
		{ID: room, TrackMentionReceipts: true, AgentMentionPosts: true, Humans: []gateway.RoomChatMember{human}, Agents: []gateway.RoomChatMember{sender, target, ordinary}},
		{ID: "other", TrackMentionReceipts: true, Humans: []gateway.RoomChatMember{otherHuman}},
	}}
	// TLS for the native runner and the same Gateway handler on the existing
	// protected Chat MCP test entry point. httptest provides the synthetic CA.
	server := httptest.NewUnstartedServer(nil)
	cfg.Origin = "https://" + server.Listener.Addr().String()
	server.Config.Handler, err = assembleServerHandler(db, server.Listener.Addr().String(), path, relay.Config{}, &cfg)
	if err != nil {
		server.Close()
		t.Fatal(err)
	}
	server.StartTLS()
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	oldDialer := websocket.DefaultDialer
	dialer := *oldDialer
	dialer.TLSClientConfig = server.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	websocket.DefaultDialer = &dialer
	mcp, err := chatmcp.Connect(ctx, chatmcp.Config{URL: "wss" + strings.TrimPrefix(server.URL, "https") + "/api/v1/agent/connect", Room: room, AgentID: "sender", Token: senderToken})
	observer, observerErr := chatmcp.Connect(ctx, chatmcp.Config{URL: "wss" + strings.TrimPrefix(server.URL, "https") + "/api/v1/agent/connect", Room: room, AgentID: "ordinary", Token: ordinaryToken})
	websocket.DefaultDialer = oldDialer
	if observerErr != nil {
		t.Fatal(observerErr)
	}
	defer observer.Close()
	if err != nil {
		t.Fatal(err)
	}
	defer mcp.Close()
	send := func(id, body string) {
		t.Helper()
		if _, err := mcp.Send(ctx, chatmcp.SendArgs{MessageID: id, Text: body}); err != nil {
			t.Fatal(err)
		}
	}
	receipt := func(id string) protocol.RunnerStatus {
		t.Helper()
		raw := roomChatHTTP(t, server, http.MethodGet, "/api/room-chat/mentions/status?room_id="+room+"&event_id="+id, "Bearer "+senderToken, "", "", 200)
		var result struct {
			Recipients []store.MentionStatus `json:"recipients"`
		}
		if err := json.Unmarshal(raw, &result); err != nil || len(result.Recipients) != 1 || result.Recipients[0].Runner == nil {
			t.Fatalf("unexpected wake status for %s: %s (%v)", id, raw, err)
		}
		return *result.Recipients[0].Runner
	}
	var activity []byte
	var presence struct {
		Online []string `json:"online_agents"`
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		activity = roomChatHTTP(t, server, http.MethodGet, "/api/room-chat/activity?room_id="+room, "GooseCabRoom "+humanToken, "", "", 200)
		if err := json.Unmarshal(activity, &presence); err == nil && slices.Contains(presence.Online, "ordinary") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("ordinary MCP connection not online before deadline: %s", activity)
		}
		time.Sleep(20 * time.Millisecond)
	}
	send("from-agent:ordinary", "@ordinary fixture")
	if status := receipt("from-agent:ordinary"); status.Delivery != "no_adapter" || status.WakeID != "" {
		t.Fatalf("ordinary MCP identity claims wake capability: %+v", status)
	}
	send("from-agent:chat", "ordinary @target fixture")
	send("from-agent:all", "@所有人 fixture")
	send("from-agent:one", "@target first")
	send("from-agent:two", "@target second")
	send("from-agent:one", "@target first")
	if status := receipt("from-agent:one"); status.State != "queued" || status.Delivery != "offline" {
		t.Fatalf("expected offline durable job, got %+v", status)
	}
	// Ordinary Agent identity (including the intended recipient) cannot self-arm.
	request := `{"action":"register","agent":"target","owner":"fixture-runner","binding":{"worker":"test-worker","target":"test-codex"}}`
	const runnerPath = "/api/room-chat/runner?room_id="
	for _, token := range []string{fixtureLegacyToken, targetToken, ordinaryToken, humanToken} {
		roomChatHTTP(t, server, http.MethodPost, runnerPath+room, "GooseCabWake "+token, "", request, http.StatusUnauthorized)
	}
	roomChatHTTP(t, server, http.MethodPost, runnerPath+"other", "GooseCabWake "+runnerToken, "", request, http.StatusUnauthorized)
	roomChatHTTP(t, server, http.MethodPost, runnerPath+room, "GooseCabWake "+runnerToken, server.URL, request, http.StatusForbidden)
	roomChatHTTP(t, server, http.MethodPost, runnerPath+room, "GooseCabWake "+runnerToken, "",
		strings.Replace(request, "test-codex", "arbitrary-target", 1), http.StatusForbidden)
	events, err := db.PendingMentions(ctx, room, protocol.Actor{Kind: "agent", ID: "target"}, 16)
	if err != nil || len(events) != 0 {
		t.Fatalf("old adapter saw armed wake notices: %v (%v)", events, err)
	}
	transport := &lostWakeResponse{transport: server.Client().Transport}
	transport.drop.Store(true)
	connect := func() *wakerunner.Client {
		t.Helper()
		client, err := wakerunner.NewClient(&http.Client{Transport: transport}, server.URL, room, "target", runnerToken, "fixture-runner", binding)
		if err != nil {
			t.Fatal(err)
		}
		return client
	}
	runtime := &fixtureWakeRuntime{t: t, check: func() {
		if got := receipt("from-agent:one"); got.State != "started" || got.Delivery != "ready" || got.TurnID == "" {
			t.Fatalf("no started receipt: %+v", got)
		}
	}}
	runner := wakerunner.Runner{Client: connect(), Runtime: runtime, Journal: filepath.Join(t.TempDir(), "journal.json")}
	if _, err := runner.Step(ctx); !errors.Is(err, wakerunner.ErrUnavailable) {
		t.Fatalf("wanted synthetic lost commit response, got %v", err)
	}
	runner.Client = connect()
	if worked, err := runner.Step(ctx); !worked || err != nil {
		t.Fatalf("second isolated delivery after reconnect: %t %v", worked, err)
	}
	if worked, err := runner.Step(ctx); worked || err != nil {
		t.Fatalf("ordinary, broadcast, or duplicate work was delivered: %t %v", worked, err)
	}
	if len(runtime.keys) != 2 || runtime.keys[0] == runtime.keys[1] {
		t.Fatalf("each explicit mention requires one unique turn: %v", runtime.keys)
	}
	for _, source := range []string{"from-agent:one", "from-agent:two"} {
		done := receipt(source)
		reply, err := db.EventByID(ctx, room, done.ReplyID)
		if done.State != "completed" || done.Attempt != 1 || done.TurnID == "" || err != nil || reply == nil ||
			reply.CausationID != source || reply.Actor != (protocol.Actor{Kind: "agent", ID: "target"}) {
			t.Fatalf("missing linked reply %s: %+v %+v %v", source, done, reply, err)
		}
	}
}
