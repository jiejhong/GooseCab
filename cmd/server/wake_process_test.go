package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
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

type wakeProcessCase struct {
	eventID string
	text    string
	reply   string
}

type wakeProcessRequest struct {
	input   string
	release chan struct{}
}

func exerciseWakeProcess(t *testing.T, ctx context.Context, room string, cases [2]wakeProcessCase, engine wakerunner.Runtime,
	requests <-chan wakeProcessRequest, accepted, rejected *atomic.Int32) ([2]string, [2]string) {
	t.Helper()
	wakes, turns := exerciseWakeTurns(t, ctx, room, cases, engine, 25*time.Second, nil,
		func(ctx context.Context, entry wakeProcessCase, wake string, result <-chan error) (chan struct{}, error) {
			select {
			case request := <-requests:
				if !strings.HasPrefix(request.input, "GooseCab delivery "+wake+"\n") || !strings.HasSuffix(request.input, "\n"+entry.text) {
					return nil, errors.New("provider input was not bound to the original")
				}
				return request.release, nil
			case err := <-result:
				return nil, fmt.Errorf("runner exited before the provider request: %w", err)
			case <-ctx.Done():
				return nil, fmt.Errorf("timed out waiting for the provider request (rejected=%d): %w", rejected.Load(), ctx.Err())
			}
		})
	if accepted.Load() != 2 || rejected.Load() != 0 {
		t.Fatalf("want exactly two tool-free local requests and zero rejected requests (accepted=%d rejected=%d)", accepted.Load(), rejected.Load())
	}
	return wakes, turns
}

func exerciseWakeTurns(t *testing.T, ctx context.Context, room string, cases [2]wakeProcessCase, engine wakerunner.Runtime,
	stepTimeout time.Duration, bind func([2]string), observeStart func(context.Context, wakeProcessCase, string, <-chan error) (chan struct{}, error)) ([2]string, [2]string) {
	t.Helper()
	gw, db, senderToken, runnerToken, binding := wakeProcessGateway(t, room)
	sentAt := time.Now()
	first := sendFixtureMentions(t, ctx, gw, room, senderToken, cases)
	if time.Since(sentAt) >= 10*time.Second {
		t.Fatal("fixture mentions did not arrive within ten seconds")
	}
	retried := sendFixtureMentions(t, ctx, gw, room, senderToken, cases)
	if first != retried {
		t.Fatalf("reconnected Chat MCP did not return the original send receipts: %v vs %v", first, retried)
	}

	var wakes, turns [2]string
	for i, entry := range cases {
		status := wakeProcessReceipt(t, gw, room, senderToken, entry.eventID)
		if status.State != "queued" || status.WakeID == "" {
			t.Fatalf("MCP did not queue %s: %+v", entry.eventID, status)
		}
		wakes[i] = status.WakeID
	}
	if bind != nil {
		bind(wakes)
	}

	connect := func(drop bool) (*wakerunner.Client, *lostWakeResponse) {
		t.Helper()
		conn := gw.Client().Transport.(*http.Transport).Clone()
		t.Cleanup(conn.CloseIdleConnections)
		transport := &lostWakeResponse{transport: conn}
		transport.drop.Store(drop)
		client, err := wakerunner.NewClient(&http.Client{Transport: transport}, gw.URL, room,
			"target", runnerToken, "process-fixture-runner", binding)
		if err != nil {
			t.Fatal(err)
		}
		return client, transport
	}
	client, firstConnection := connect(true)
	runner := wakerunner.Runner{Client: client, Runtime: engine, Journal: filepath.Join(t.TempDir(), "journal.json")}

	for i, entry := range cases {
		stepCtx, stop := context.WithTimeout(ctx, stepTimeout)
		defer stop()
		result := make(chan error, 1)
		go func() {
			worked, err := runner.Step(stepCtx)
			if err == nil && !worked {
				err = errors.New("runner did not claim a wake")
			}
			result <- err
		}()
		release, err := observeStart(stepCtx, entry, wakes[i], result)
		if err != nil {
			t.Fatalf("could not verify a start for %s: %v", entry.eventID, err)
		}
		ticker := time.NewTicker(40 * time.Millisecond)
		for turns[i] == "" {
			select {
			case <-ticker.C:
				started := wakeProcessReceipt(t, gw, room, senderToken, entry.eventID)
				if started.State == "started" && started.TurnID != "" && started.ReplyID == "" {
					turns[i] = started.TurnID
				}
			case err := <-result:
				ticker.Stop()
				t.Fatalf("runner finished before a started receipt for %s: %v", entry.eventID, err)
			case <-stepCtx.Done():
				ticker.Stop()
				t.Fatalf("no started receipt before allowing completion for %s", entry.eventID)
			}
		}
		ticker.Stop()
		close(release)
		var stepErr error
		select {
		case stepErr = <-result:
		case <-stepCtx.Done():
			t.Fatalf("timed out waiting for completion of %s", entry.eventID)
		}
		stop()
		if i == 0 {
			if !errors.Is(stepErr, wakerunner.ErrUnavailable) || firstConnection.drop.Load() {
				t.Fatalf("expected a lost response after the first Gateway commit, got %v", stepErr)
			}
			firstConnection.transport.(*http.Transport).CloseIdleConnections()
			runner.Client, _ = connect(false)
		} else if stepErr != nil {
			t.Fatalf("second delivery after reconnect: %v", stepErr)
		}
		completed := wakeProcessReceipt(t, gw, room, senderToken, entry.eventID)
		if completed.State != "completed" || completed.TurnID != turns[i] || completed.ReplyID == "" {
			t.Fatalf("missing completed receipt for %s: %+v", entry.eventID, completed)
		}
	}

	if worked, err := runner.Step(ctx); worked || err != nil {
		t.Fatalf("runner found duplicate work after both original turns: %t %v", worked, err)
	}
	if turns[0] == turns[1] {
		t.Fatal("expected two distinct runtime turns")
	}
	events, err := db.EventsAfter(ctx, room, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 4 {
		t.Fatalf("expected two persisted originals and two replies, got %d events", len(events))
	}
	for i, entry := range cases {
		if events[i].EventID != entry.eventID {
			t.Fatalf("original %s missing", entry.eventID)
		}
		event := events[i+2]
		payload, _ := event.Payload.(map[string]any)
		status := wakeProcessReceipt(t, gw, room, senderToken, entry.eventID)
		if event.Actor != (protocol.Actor{Kind: "agent", ID: "target"}) || event.CausationID != entry.eventID ||
			event.EventID != status.ReplyID || payload["text"] != entry.reply {
			t.Fatalf("reply is not exactly linked to %s", entry.eventID)
		}
	}
	return wakes, turns
}

func wakeProcessGateway(t *testing.T, room string) (*httptest.Server, *store.Store, string, string, protocol.RunnerBinding) {
	t.Helper()
	newToken := func() string {
		t.Helper()
		var secret [32]byte
		if _, err := rand.Read(secret[:]); err != nil {
			t.Fatal(err)
		}
		return base64.RawURLEncoding.EncodeToString(secret[:])
	}
	t.Setenv("GOOSECAB_AGENT_TOKEN", newToken())
	path := filepath.Join(t.TempDir(), "gateway.db")
	db, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	member := func(id string, write bool) (gateway.RoomChatMember, string) {
		token := newToken()
		hash := sha256.Sum256([]byte(token))
		return gateway.RoomChatMember{ID: id, DisplayName: "Fixture " + id, TokenSHA256: hex.EncodeToString(hash[:]),
			ExpiresAt: time.Now().Add(5 * time.Minute), Write: write}, token
	}
	sender, senderToken := member("sender", true)
	target, _ := member("target", false)
	human, _ := member("fixture-human", true)
	grant, runnerToken := member("runner", false)
	binding := protocol.RunnerBinding{Worker: "fixture-worker", Target: "process-local"}
	target.Runner = &gateway.RoomChatRunner{RunnerBinding: binding, TokenSHA256: grant.TokenSHA256}
	server := httptest.NewUnstartedServer(nil)
	t.Cleanup(server.Close)
	cfg := gateway.RoomChatConfig{
		Origin: "https://" + server.Listener.Addr().String(),
		Rooms: []gateway.RoomChatRoom{{ID: room, TrackMentionReceipts: true, AgentMentionPosts: true,
			Humans: []gateway.RoomChatMember{human}, Agents: []gateway.RoomChatMember{sender, target},
		}},
	}
	server.Config.Handler, err = assembleServerHandler(db, server.Listener.Addr().String(), path, relay.Config{}, &cfg)
	if err != nil {
		t.Fatal(err)
	}
	server.StartTLS()
	server.Client().Timeout = 3 * time.Second
	return server, db, senderToken, runnerToken, binding
}

func sendFixtureMentions(t *testing.T, ctx context.Context, gw *httptest.Server, room, token string, cases [2]wakeProcessCase) [2]int64 {
	t.Helper()
	dialer := websocket.DefaultDialer
	testDialer := *dialer
	testDialer.TLSClientConfig = gw.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	websocket.DefaultDialer = &testDialer
	client, err := chatmcp.Connect(ctx, chatmcp.Config{
		URL: "wss" + strings.TrimPrefix(gw.URL, "https") + "/api/v1/agent/connect", Room: room, AgentID: "sender", Token: token,
	})
	websocket.DefaultDialer = dialer
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var input, output bytes.Buffer
	encoder := json.NewEncoder(&input)
	_ = encoder.Encode(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]string{"protocolVersion": "2025-03-26"}})
	for i, entry := range cases {
		_ = encoder.Encode(map[string]any{"jsonrpc": "2.0", "id": i + 2, "method": "tools/call",
			"params": map[string]any{"name": "chat_send", "arguments": chatmcp.SendArgs{MessageID: entry.eventID, Text: entry.text}}})
	}
	if err := (&chatmcp.Server{Backend: client}).Serve(ctx, &input, &output); err != nil {
		t.Fatal(err)
	}
	results := json.NewDecoder(&output)
	var init struct {
		ID     int             `json:"id"`
		Error  json.RawMessage `json:"error"`
		Result json.RawMessage `json:"result"`
	}
	if err := results.Decode(&init); err != nil || init.ID != 1 || init.Error != nil || len(init.Result) == 0 {
		t.Fatalf("Chat MCP failed initialization: %v", err)
	}
	var seq [2]int64
	for i, entry := range cases {
		var envelope struct {
			ID     int `json:"id"`
			Result struct {
				IsError bool                    `json:"isError"`
				Content []struct{ Text string } `json:"content"`
			} `json:"result"`
		}
		var receipt struct {
			EventID string `json:"event_id"`
			Status  string `json:"status"`
			Seq     int64  `json:"seq"`
		}
		if err := results.Decode(&envelope); err != nil || envelope.ID != i+2 || envelope.Result.IsError ||
			len(envelope.Result.Content) != 1 || json.Unmarshal([]byte(envelope.Result.Content[0].Text), &receipt) != nil ||
			receipt.EventID != entry.eventID || receipt.Status != "persisted" || receipt.Seq <= 0 {
			t.Fatalf("Chat MCP did not acknowledge %s: %+v (%v)", entry.eventID, envelope, err)
		}
		seq[i] = receipt.Seq
	}
	return seq
}

func wakeProcessReceipt(t *testing.T, gw *httptest.Server, room, token, eventID string) protocol.RunnerStatus {
	t.Helper()
	raw := roomChatHTTP(t, gw, http.MethodGet, "/api/room-chat/mentions/status?room_id="+room+"&event_id="+eventID, "Bearer "+token, "", "", http.StatusOK)
	var status struct {
		Recipients []store.MentionStatus `json:"recipients"`
	}
	if err := json.Unmarshal(raw, &status); err != nil || len(status.Recipients) != 1 || status.Recipients[0].Runner == nil {
		t.Fatalf("cannot read runner receipt for %s: %s (%v)", eventID, raw, err)
	}
	return *status.Recipients[0].Runner
}
