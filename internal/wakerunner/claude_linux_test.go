//go:build linux

package wakerunner

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiejhong/GooseCab/internal/eventbus"
	"github.com/jiejhong/GooseCab/internal/gateway"
	"github.com/jiejhong/GooseCab/internal/protocol"
	"github.com/jiejhong/GooseCab/internal/store"
)

type claudeTestTransport func(*http.Request) (*http.Response, error)

func (t claudeTestTransport) RoundTrip(r *http.Request) (*http.Response, error) { return t(r) }

func TestClaudeEgressRequiresBoundTextOnly(t *testing.T) {
	decode := func(s string) map[string]json.RawMessage {
		var value map[string]json.RawMessage
		if err := json.Unmarshal([]byte(s), &value); err != nil {
			t.Fatal(err)
		}
		return value
	}
	fixture := `{"model":"claude-test","stream":true,"messages":[{"role":"user","content":[{"type":"text","text":"expected"}]}]}`
	if !claudeReadOnlyRequest(decode(fixture), "claude-test", "expected") {
		t.Fatal("valid request rejected")
	}
	for _, s := range []string{
		strings.Replace(fixture, `"stream":true`, `"stream":false`, 1),
		strings.Replace(fixture, `"stream":true`, `"stream":true,"tools":[{"name":"Read"}]`, 1),
		strings.Replace(fixture, `"stream":true`, `"stream":true,"mcp_servers":[{}]`, 1),
		strings.Replace(fixture, `"stream":true`, `"stream":true,"container":"unexpected"`, 1),
		strings.Replace(fixture, `"stream":true`, `"stream":true,"tool_choice":{"type":"any"}`, 1),
		strings.Replace(fixture, `"type":"text"`, `"type":"tool_use"`, 1),
		strings.Replace(fixture, `"expected"`, `"wrong"`, 1),
	} {
		if claudeReadOnlyRequest(decode(s), "claude-test", "expected") {
			t.Fatalf("unsafe request admitted: %s", s)
		}
	}
}

func TestClaudeLinuxNativeAdapter(t *testing.T) {
	prefix, bridge := os.Getenv("GOOSECAB_TEST_CLAUDE_SDK_PREFIX"), os.Getenv("GOOSECAB_TEST_CLAUDE_BRIDGE_SCRIPT")
	if prefix == "" || bridge == "" {
		t.Skip("provide isolated SDK prefix and worker script on Linux")
	}
	workspace := t.TempDir()
	state := t.TempDir()
	for _, d := range []string{workspace, state} {
		if err := os.Chmod(d, 0700); err != nil {
			t.Fatal(err)
		}
	}
	settings := ClaudeSettings{Workspace: workspace, State: state, Model: "claude-opus-5-5", SDKPrefix: prefix, BridgeScript: bridge, APIKey: "fixture-only-not-an-api-key"}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	var calls atomic.Int32
	provider := claudeTestTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "api.anthropic.com" || r.Header.Get("X-API-Key") != settings.APIKey {
			return nil, errors.New("invalid provider binding")
		}
		n := calls.Add(1)
		id := fmt.Sprintf("msg_local_fixture_%d", n)
		frames := []string{
			fmt.Sprintf(`{"type":"message_start","message":{"id":%q,"type":"message","role":"assistant","model":"claude-opus-5-5","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":2,"output_tokens":0}}}`, id),
			`{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
			`{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"fixture answer"}}`,
			`{"type":"content_block_stop","index":0}`,
			`{"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":2}}`,
			`{"type":"message_stop"}`,
		}
		var wire strings.Builder
		for _, f := range frames {
			var envelope struct{ Type string }
			_ = json.Unmarshal([]byte(f), &envelope)
			fmt.Fprintf(&wire, "event: %s\ndata: %s\n\n", envelope.Type, f)
		}
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(wire.String()))}, nil
	})
	initial, err := startClaude(ctx, ctx, settings, "", provider)
	if err != nil {
		t.Fatal(err)
	}
	defer initial.Close()
	if calls.Load() != 0 {
		t.Fatal("attestation sent provider traffic")
	}
	db, client, scope, events := nativeLinuxGateway(t, ctx, "claude")
	runner := Runner{Client: client, Runtime: initial, Journal: filepath.Join(state, "delivery.json")}
	if err := runner.Register(ctx); err != nil {
		t.Fatal(err)
	}
	for _, id := range events {
		receipt, err := db.WakeReceipt(ctx, scope, id, time.Now())
		if err != nil || receipt.State != "queued" || receipt.Delivery != "ready" || receipt.Attempt != 0 {
			t.Fatalf("registration dispatched or claimed an input: %+v %v", receipt, err)
		}
	}
	realTurn := func(engine *Claude, index int) protocol.RunnerStatus {
		t.Helper()
		runner.Runtime = engine
		if worked, err := runner.Step(ctx); err != nil || !worked {
			t.Fatalf("Gateway turn %d failed: %v", index+1, err)
		}
		receipt, err := db.WakeReceipt(ctx, scope, events[index], time.Now())
		if err != nil || receipt.State != "completed" || receipt.TurnID != fmt.Sprintf("msg_local_fixture_%d", index+1) || receipt.ReplyID == "" {
			t.Fatalf("wrong receipt: %+v %v", receipt, err)
		}
		return receipt
	}
	if calls.Load() != 0 {
		t.Fatal("registration sent provider traffic")
	}
	first := realTurn(initial, 0)

	thread := initial.ThreadID()
	initial.Close()
	resumed, err := startClaude(ctx, ctx, settings, thread, provider)
	if err != nil {
		t.Fatal(err)
	}
	defer resumed.Close()
	if resumed.ThreadID() != thread || calls.Load() != 1 {
		t.Fatal("resume did not keep the original session idle")
	}
	turn, reply, err := resumed.Recover(ctx, first.WakeID, "msg_local_fixture_1")
	if err != nil || turn != "msg_local_fixture_1" || reply != "fixture answer" {
		t.Fatal("persisted result could not be recovered")
	}
	if _, err := resumed.Start(ctx, first.WakeID, "duplicate", func(string) error { return nil }); !errors.Is(err, ErrRuntimeLost) {
		t.Fatalf("duplicate turn was allowed: %v", err)
	}
	second := realTurn(resumed, 1)
	replay, err := db.EventsAfter(ctx, scope.Room, 0)
	if err != nil || len(replay) != 4 {
		t.Fatalf("expected two originals and two replies, got %d (%v)", len(replay), err)
	}
	for i, receipt := range []protocol.RunnerStatus{first, second} {
		if replay[i+2].CausationID != events[i] || replay[i+2].EventID != receipt.ReplyID {
			t.Fatal("reply points to the wrong original")
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("expected exact provider request count, got %d", calls.Load())
	}
}

func nativeLinuxGateway(t *testing.T, ctx context.Context, runtime string) (*store.Store, *Client, store.RunnerScope, [2]string) {
	t.Helper()
	token := func() string {
		raw := make([]byte, 32)
		if _, err := rand.Read(raw); err != nil {
			t.Fatal(err)
		}
		return base64.RawURLEncoding.EncodeToString(raw)
	}
	member := func(id string, write bool) (gateway.RoomChatMember, string) {
		secret := token()
		hash := sha256.Sum256([]byte(secret))
		return gateway.RoomChatMember{ID: id, DisplayName: id, TokenSHA256: hex.EncodeToString(hash[:]),
			ExpiresAt: time.Now().Add(time.Minute), Write: write}, secret
	}
	db, err := store.Open(filepath.Join(t.TempDir(), "gateway.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	target, _ := member("target", false)
	human, _ := member("writer", true)
	grant, runnerToken := member("runner", false)
	scope := store.RunnerScope{Room: runtime + "-linux-fixture", Agent: "target", RunnerBinding: protocol.RunnerBinding{Worker: "worker", Target: "native"}}
	target.Runner = &gateway.RoomChatRunner{RunnerBinding: scope.RunnerBinding, TokenSHA256: grant.TokenSHA256}
	server := httptest.NewUnstartedServer(nil)
	ws := &gateway.WS{Store: db, Bus: eventbus.New()}
	cfg := gateway.RoomChatConfig{Origin: "https://" + server.Listener.Addr().String(),
		Rooms: []gateway.RoomChatRoom{{ID: scope.Room, TrackMentionReceipts: true, AgentMentionPosts: true,
			Humans: []gateway.RoomChatMember{human}, Agents: []gateway.RoomChatMember{target}}}}
	room, err := gateway.NewRoomChat(ctx, ws, cfg, token())
	if err != nil {
		t.Fatal(err)
	}
	server.Config.Handler = room.Handler(http.NotFoundHandler())
	server.StartTLS()
	t.Cleanup(server.Close)
	client, err := NewClient(server.Client(), server.URL, scope.Room, scope.Agent, runnerToken, runtime+"-fixture-owner", scope.RunnerBinding)
	if err != nil {
		t.Fatal(err)
	}
	events := [2]string{runtime + "-linux-1", runtime + "-linux-2"}
	for i, id := range events {
		event := protocol.Event{EventID: id, RoomID: scope.Room, Type: "chat.message", Actor: protocol.Actor{Kind: "human", ID: "writer"},
			TS: time.Now(), Payload: map[string]any{"text": fmt.Sprintf("synthetic %s wake %d", runtime, i+1)}}
		if err := db.AppendTrackedRoomChat(ctx, &event, []protocol.Actor{{Kind: "agent", ID: scope.Agent}}, "",
			map[string]protocol.RunnerBinding{scope.Agent: scope.RunnerBinding}); err != nil {
			t.Fatal(err)
		}
	}
	return db, client, scope, events
}
