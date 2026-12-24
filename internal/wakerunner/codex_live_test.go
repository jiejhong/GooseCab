package wakerunner

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

const liveTestThread = "01929c3e-7a2f-7c30-9f6b-5d2b1a0c4e8f"

// A fixture connection answers requests by method, so fixtures never depend
// on hand-counted request IDs and every request must be served.
type liveResponder struct {
	t        *testing.T
	thread   string
	turnID   string
	resumes  int
	turns    []liveTurnSummary
	turnItem map[string][]codexItem
	turnResp map[string]string
	early    []codexRPC
	notified bool
	seen     map[string]int
}

func newLiveFixture(t *testing.T, thread string, turnID string, turnItem map[string][]codexItem, turns []liveTurnSummary, turnResp map[string]string, early ...codexRPC) (*CodexLiveEngine, *strings.Builder) {
	t.Helper()
	// The fixture is a real two-directional stream: the client encoder writes
	// requests into the pipe, the responder decodes them with a json.Decoder
	// and answers through the client's messages channel. A responder reading
	// from the client (as client.next does) would consume its own responses
	// and deadlock, so requests and responses never share a reader.
	reqReader, reqWriter := io.Pipe()
	var outputMu sync.Mutex
	var output strings.Builder
	writer := &liveWire{mu: &outputMu, out: &output, peer: reqWriter}
	t.Cleanup(func() { _ = reqWriter.Close() })
	engine := &CodexLiveEngine{options: CodexLiveOptions{Thread: thread}}
	engine.dial = func(ctx context.Context) (*liveClient, error) {
		responder := &liveResponder{t: t, thread: thread, turnID: turnID, turns: turns, turnItem: turnItem, turnResp: turnResp, early: early, seen: map[string]int{}}
		ch := make(chan codexRPC, 64)
		client := &liveClient{rpcConn: rpcConn{
			messages: ch, encoder: json.NewEncoder(writer),
			stdin:  closerFunc(func() error { return nil }),
			cancel: func() {}, done: closedChan(), ignoreServerRequests: true,
		}, thread: thread}
		go responder.serve(ctx, reqReader, ch)
		return client, nil
	}
	return engine, &output
}

// liveWire records every request byte for wire assertions while forwarding
// it into the pipe the fixture responder decodes.
type liveWire struct {
	mu   *sync.Mutex
	out  io.Writer
	peer io.WriteCloser
}

func (w *liveWire) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, err := w.peer.Write(p); err != nil {
		return 0, err
	}
	return w.out.Write(p)
}

func (w *liveWire) Close() error { return w.peer.Close() }

func closedChan() chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}

func (r *liveResponder) serve(ctx context.Context, reqReader io.Reader, ch chan<- codexRPC) {
	defer close(ch)
	dec := json.NewDecoder(reqReader)
	for {
		var msg codexRPC
		if err := dec.Decode(&msg); err != nil {
			return
		}
		if msg.Method == "" || len(msg.ID) == 0 {
			continue
		}
		r.seen[msg.Method]++
		switch msg.Method {
		case "initialize":
			r.reply(ch, msg.ID, json.RawMessage(`{"userAgent":"fake","codexHome":"/tmp","platformFamily":"unix","platformOs":"linux"}`))
		case "thread/resume":
			r.resumes++
			r.reply(ch, msg.ID, json.RawMessage(`{"thread":{"id":"`+r.thread+`","status":{"type":"idle"},"ephemeral":false,"historyMode":"paginated"},"approvalPolicy":"never","sandbox":{"type":"readOnly","networkAccess":false}}`))
		case "thread/read":
			r.reply(ch, msg.ID, json.RawMessage(`{"thread":{"id":"`+r.thread+`","status":{"type":"idle"}}}`))
		case "turn/start":
			if !r.notified {
				r.notified = true
				for _, event := range r.early {
					ch <- event
				}
			}
			turn := r.turnID
			if turn == "" {
				turn = "turn-live-1"
			}
			if status, ok := r.turnResp[turn]; ok && status != "" {
				r.reply(ch, msg.ID, json.RawMessage(`{"turn":{"id":"`+turn+`","status":"`+status+`"}}`))
			} else {
				r.reply(ch, msg.ID, json.RawMessage(`{"turn":{"id":"`+turn+`","status":"inProgress"}}`))
			}
		case "thread/turns/list":
			data := make([]json.RawMessage, 0, len(r.turns))
			for _, turn := range r.turns {
				raw, _ := json.Marshal(map[string]any{"id": turn.ID, "status": turn.Status})
				data = append(data, raw)
			}
			result, _ := json.Marshal(map[string]any{"data": data, "nextCursor": nil})
			r.reply(ch, msg.ID, result)
		case "thread/items/list":
			var params struct {
				TurnID string `json:"turnId"`
			}
			json.Unmarshal(msg.Params, &params)
			items := r.turnItem[params.TurnID]
			data := make([]json.RawMessage, 0, len(items))
			for _, item := range items {
				raw, _ := json.Marshal(item)
				// The daemon wraps every persisted entry as {"item": ...}.
				data = append(data, json.RawMessage(`{"item":`+string(raw)+`}`))
			}
			result, _ := json.Marshal(map[string]any{"data": data, "nextCursor": nil})
			r.reply(ch, msg.ID, result)
		case "turn/interrupt":
			r.reply(ch, msg.ID, json.RawMessage(`{}`))
		default:
			r.t.Errorf("unexpected live request %s", msg.Method)
			r.replyError(ch, msg.ID, "unexpected request")
		}
	}
}

func (r *liveResponder) reply(ch chan<- codexRPC, id json.RawMessage, result json.RawMessage) {
	raw, err := json.Marshal(map[string]json.RawMessage{"id": id, "result": result})
	if err != nil {
		r.t.Fatal(err)
	}
	var msg codexRPC
	if err := json.Unmarshal(raw, &msg); err != nil {
		r.t.Fatal(err)
	}
	ch <- msg
}

func (r *liveResponder) replyError(ch chan<- codexRPC, id json.RawMessage, message string) {
	raw, _ := json.Marshal(map[string]any{"id": id, "error": map[string]any{"code": -32000, "message": message}})
	var msg codexRPC
	json.Unmarshal(raw, &msg)
	ch <- msg
}

type closerFunc func() error

func (f closerFunc) Write(p []byte) (int, error) { return len(p), nil }
func (f closerFunc) Close() error                { return f() }

var _ io.WriteCloser = closerFunc(nil)

func wakeUserItem(key, text string) codexItem {
	raw, _ := json.Marshal(codexItem{Type: "userMessage", ClientID: key})
	var item codexItem
	json.Unmarshal(raw, &item)
	item.Type, item.ClientID = "userMessage", key
	item.Content = json.RawMessage(mustJSON([]map[string]any{{"type": "text", "text": text}}))
	return item
}

func agentItem(text string) codexItem {
	item := codexItem{Type: "agentMessage", Text: text, Phase: "final_answer"}
	item.Content = nil
	return item
}

func reasoningItem() codexItem {
	item := codexItem{Type: "reasoning"}
	item.Content = json.RawMessage(mustJSON([]string{"private plan notes"}))
	return item
}

func commandItem() codexItem {
	item := codexItem{Type: "commandExecution"}
	return item
}

func mustJSON(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(raw)
}

func notify(method, params string) codexRPC {
	var msg codexRPC
	if err := json.Unmarshal([]byte(`{"method":"`+method+`","params":`+params+`}`), &msg); err != nil {
		panic(err)
	}
	return msg
}

const liveThreadJSON = `"` + liveTestThread + `"`

func TestCodexLiveConfirmsRealTurnInOwnerThread(t *testing.T) {
	key := strings.Repeat("a", 64)
	engine, requests := newLiveFixture(t, liveTestThread, "turn-live-1",
		map[string][]codexItem{"turn-live-1": {wakeUserItem(key, wakeMarker(key)+"synthetic"), reasoningItem(), agentItem("live answer")}},
		nil, map[string]string{"turn-live-1": "completed"},
		notify("turn/started", `{"threadId":`+liveThreadJSON+`,"turn":{"id":"turn-live-1"}}`),
		notify("item/started", `{"threadId":`+liveThreadJSON+`,"turnId":"turn-live-1","item":{"type":"userMessage","id":"u1","clientId":"`+key+`","content":[{"type":"text","text":"wake"}]}}`),
		notify("item/completed", `{"threadId":`+liveThreadJSON+`,"turnId":"turn-live-1","item":{"type":"agentMessage","phase":"final_answer","text":"live answer"}}`),
		notify("turn/completed", `{"threadId":`+liveThreadJSON+`,"turn":{"id":"turn-live-1","status":"completed","items":[]}}`),
	)
	var turns []string
	reply, err := engine.Start(context.Background(), key, "synthetic", func(id string) error {
		turns = append(turns, id)
		return nil
	})
	if err != nil || reply != "live answer" || len(turns) != 1 || turns[0] != "turn-live-1" {
		t.Fatalf("live turn not confirmed: reply=%q turns=%v err=%v", reply, turns, err)
	}
	wire := requests.String()
	for _, want := range []string{`"clientUserMessageId":"` + key + `"`, `"method":"turn/start"`, `"method":"thread/items/list"`} {
		if !strings.Contains(wire, want) {
			t.Fatalf("missing %s in live wire requests: %s", want, wire)
		}
	}
	if strings.Contains(wire, "thread/start") {
		t.Fatalf("live adapter must never start a replacement thread: %s", wire)
	}
	if strings.Contains(wire, "approvalPolicy") || strings.Contains(wire, "sandboxPolicy") {
		t.Fatalf("wake turn must not override the owner's persisted policy: %s", wire)
	}
}

func TestCodexLiveFailsClosedOnToolItem(t *testing.T) {
	key := strings.Repeat("d", 64)
	engine, requests := newLiveFixture(t, liveTestThread, "turn-live-2",
		map[string][]codexItem{"turn-live-2": {wakeUserItem(key, wakeMarker(key)+"synthetic"), commandItem(), agentItem("tool answer")}},
		nil, map[string]string{"turn-live-2": "completed"},
		notify("turn/started", `{"threadId":`+liveThreadJSON+`,"turn":{"id":"turn-live-2"}}`),
		notify("item/started", `{"threadId":`+liveThreadJSON+`,"turnId":"turn-live-2","item":{"type":"userMessage","id":"u1","clientId":"`+key+`","content":[{"type":"text","text":"wake"}]}}`),
		notify("item/completed", `{"threadId":`+liveThreadJSON+`,"turnId":"turn-live-2","item":{"type":"commandExecution","id":"c1"}}`),
		notify("turn/completed", `{"threadId":`+liveThreadJSON+`,"turn":{"id":"turn-live-2","status":"completed","items":[]}}`),
	)
	reply, err := engine.Start(context.Background(), key, "synthetic", func(string) error { return nil })
	if !errors.Is(err, ErrTurnFailed) || reply != "" {
		t.Fatalf("tool item must fail closed: reply=%q err=%v", reply, err)
	}
	if !strings.Contains(requests.String(), "turn/interrupt") {
		t.Fatalf("owned unsafe wake turn was not interrupted: %s", requests.String())
	}
}

func TestCodexLiveNeverInterruptsRacedOwnerTurn(t *testing.T) {
	key := strings.Repeat("f", 64)
	// The raced case: the turn carries the owner's own message first, so it
	// provably is not this delivery's turn and must never be interrupted.
	engine, requests := newLiveFixture(t, liveTestThread, "turn-live-1",
		map[string][]codexItem{"turn-live-1": {
			{Type: "userMessage", Content: json.RawMessage(mustJSON([]map[string]any{{"type": "text", "text": "owner prompt"}}))},
			commandItem(),
			agentItem("owner answer"),
		}},
		nil, map[string]string{"turn-live-1": "completed"},
		notify("turn/started", `{"threadId":`+liveThreadJSON+`,"turn":{"id":"turn-live-1"}}`),
		notify("item/started", `{"threadId":`+liveThreadJSON+`,"turnId":"turn-live-1","item":{"type":"userMessage","id":"u1","clientId":"owner-client","content":[{"type":"text","text":"owner prompt"}]}}`),
		notify("item/completed", `{"threadId":`+liveThreadJSON+`,"turnId":"turn-live-1","item":{"type":"commandExecution","id":"c1"}}`),
		notify("turn/completed", `{"threadId":`+liveThreadJSON+`,"turn":{"id":"turn-live-1","status":"completed","items":[]}}`),
	)
	reply, err := engine.Start(context.Background(), key, "synthetic", func(string) error { return nil })
	if !errors.Is(err, ErrTurnFailed) || reply != "" {
		t.Fatalf("raced owner turn must fail closed: reply=%q err=%v", reply, err)
	}
	if strings.Contains(requests.String(), "turn/interrupt") {
		t.Fatalf("raced owner turn must never be interrupted: %s", requests.String())
	}
}

func TestCodexLiveRefusesOwnerMessageMergedIntoWakeTurn(t *testing.T) {
	key := strings.Repeat("e", 64)
	engine, _ := newLiveFixture(t, liveTestThread, "turn-live-3",
		map[string][]codexItem{"turn-live-3": {
			wakeUserItem(key, wakeMarker(key)+"synthetic"),
			{Type: "userMessage", Content: json.RawMessage(mustJSON([]map[string]any{{"type": "text", "text": "owner typed mid-turn"}}))},
			agentItem("answer to the owner"),
		}},
		nil, map[string]string{"turn-live-3": "completed"},
		notify("turn/started", `{"threadId":`+liveThreadJSON+`,"turn":{"id":"turn-live-3"}}`),
		notify("turn/completed", `{"threadId":`+liveThreadJSON+`,"turn":{"id":"turn-live-3","status":"completed","items":[]}}`),
	)
	reply, err := engine.Start(context.Background(), key, "synthetic", func(string) error { return nil })
	if !errors.Is(err, ErrTurnFailed) || reply != "" {
		t.Fatalf("owner message merged into the wake turn must never be published: reply=%q err=%v", reply, err)
	}
}

func TestCodexLiveBusyThreadNeverInterruptsOrStarts(t *testing.T) {
	engine, _ := newLiveFixture(t, liveTestThread, "", nil, nil, nil)
	// The fixture answers thread/read as idle; override via direct client use
	// is not possible here, so exercise the busy path with a dedicated dial
	// that records every request byte, so a stray turn/start or interrupt is
	// caught even though the engine never reaches the shared fixture.
	var wire strings.Builder
	engine.dial = func(ctx context.Context) (*liveClient, error) {
		ch := make(chan codexRPC, 8)
		ch <- mustRPC(`{"id":1,"result":{"thread":{"id":"` + liveTestThread + `","status":{"type":"idle"},"ephemeral":false,"historyMode":"paginated"},"approvalPolicy":"never","sandbox":{"type":"readOnly","networkAccess":false}}}`)
		ch <- mustRPC(`{"id":2,"result":{"thread":{"id":"` + liveTestThread + `","status":{"type":"active","activeFlags":[]}}}}`)
		close(ch)
		done := make(chan struct{})
		close(done)
		return &liveClient{rpcConn: rpcConn{messages: ch, encoder: json.NewEncoder(&wire),
			stdin: closerFunc(func() error { return nil }), cancel: func() {}, done: done, ignoreServerRequests: true}, thread: liveTestThread}, nil
	}
	started := false
	reply, err := engine.Start(context.Background(), strings.Repeat("b", 64), "synthetic", func(string) error {
		started = true
		return nil
	})
	if !errors.Is(err, ErrBusy) || reply != "" || started {
		t.Fatalf("busy live thread must queue without acting: reply=%q err=%v", reply, err)
	}
	for _, forbidden := range []string{"turn/start", "turn/interrupt", "turn/steer"} {
		if strings.Contains(wire.String(), forbidden) {
			t.Fatalf("busy live thread received %s: %s", forbidden, wire.String())
		}
	}
}

func mustRPC(frame string) codexRPC {
	var msg codexRPC
	if err := json.Unmarshal([]byte(frame), &msg); err != nil {
		panic(err)
	}
	return msg
}

func TestCodexLiveRejectsWrongOrMissingThread(t *testing.T) {
	engine, _ := newLiveFixture(t, liveTestThread, "", nil, nil, nil)
	engine.dial = func(context.Context) (*liveClient, error) {
		ch := make(chan codexRPC, 4)
		ch <- mustRPC(`{"id":1,"result":{"thread":{"id":"00000000-0000-0000-0000-000000000000","status":{"type":"idle"},"ephemeral":false,"historyMode":"paginated"},"approvalPolicy":"never","sandbox":{"type":"readOnly","networkAccess":false}}}`)
		close(ch)
		done := make(chan struct{})
		close(done)
		var output strings.Builder
		return &liveClient{rpcConn: rpcConn{messages: ch, encoder: json.NewEncoder(&output),
			stdin: closerFunc(func() error { return nil }), cancel: func() {}, done: done, ignoreServerRequests: true}, thread: liveTestThread}, nil
	}
	if err := engine.Ready(context.Background()); err == nil {
		t.Fatal("wrong bound thread accepted")
	}
	engine, _ = newLiveFixture(t, liveTestThread, "", nil, nil, nil)
	engine.dial = func(context.Context) (*liveClient, error) {
		ch := make(chan codexRPC, 4)
		ch <- mustRPC(`{"id":1,"error":{"code":-32000,"message":"thread not found"}}`)
		close(ch)
		done := make(chan struct{})
		close(done)
		var output strings.Builder
		return &liveClient{rpcConn: rpcConn{messages: ch, encoder: json.NewEncoder(&output),
			stdin: closerFunc(func() error { return nil }), cancel: func() {}, done: done, ignoreServerRequests: true}, thread: liveTestThread}, nil
	}
	err := engine.Ready(context.Background())
	if !errors.Is(err, errLiveThreadLost) {
		t.Fatalf("missing live thread must be reported lost: %v", err)
	}
}

func TestCodexLiveRefusesUnsafeOwnerThreadPolicy(t *testing.T) {
	for _, frame := range []string{
		`{"id":1,"result":{"thread":{"id":"` + liveTestThread + `","status":{"type":"idle"},"ephemeral":false,"historyMode":"paginated"},"approvalPolicy":"never","sandbox":{"type":"dangerFullAccess"}}}`,
		`{"id":1,"result":{"thread":{"id":"` + liveTestThread + `","status":{"type":"idle"},"ephemeral":false,"historyMode":"paginated"},"approvalPolicy":"on-request","sandbox":{"type":"readOnly","networkAccess":false}}}`,
		`{"id":1,"result":{"thread":{"id":"` + liveTestThread + `","status":{"type":"idle"},"ephemeral":false,"historyMode":"paginated"},"approvalPolicy":"never","sandbox":{"type":"readOnly","networkAccess":true}}}`,
		// Recovery can only verify persisted items on a paginated thread:
		// a legacy or a missing historyMode must be refused at bind time.
		`{"id":1,"result":{"thread":{"id":"` + liveTestThread + `","status":{"type":"idle"},"ephemeral":false,"historyMode":"legacy"},"approvalPolicy":"never","sandbox":{"type":"readOnly","networkAccess":false}}}`,
		`{"id":1,"result":{"thread":{"id":"` + liveTestThread + `","status":{"type":"idle"},"ephemeral":false},"approvalPolicy":"never","sandbox":{"type":"readOnly","networkAccess":false}}}`,
	} {
		engine, _ := newLiveFixture(t, liveTestThread, "", nil, nil, nil)
		dial := engine.dial
		_ = dial
		engine.dial = func(context.Context) (*liveClient, error) {
			ch := make(chan codexRPC, 4)
			ch <- mustRPC(frame)
			close(ch)
			done := make(chan struct{})
			close(done)
			var output strings.Builder
			return &liveClient{rpcConn: rpcConn{messages: ch, encoder: json.NewEncoder(&output),
				stdin: closerFunc(func() error { return nil }), cancel: func() {}, done: done, ignoreServerRequests: true}, thread: liveTestThread}, nil
		}
		if err := engine.Ready(context.Background()); err == nil {
			t.Fatalf("unsafe thread accepted: %s", frame)
		}
	}
}

func TestCodexLiveRecoversCommittedDeliveryWithoutRestart(t *testing.T) {
	key := strings.Repeat("c", 64)
	turns := []liveTurnSummary{{ID: "turn-live-1", Status: "completed"}}
	items := map[string][]codexItem{"turn-live-1": {wakeUserItem(key, wakeMarker(key)+"synthetic"), agentItem("committed answer")}}
	engine, requests := newLiveFixture(t, liveTestThread, "", items, turns, nil)
	turn, reply, err := engine.Recover(context.Background(), key, "turn-live-1")
	if err != nil || turn != "turn-live-1" || reply != "committed answer" {
		t.Fatalf("recovery failed: turn=%q reply=%q err=%v", turn, reply, err)
	}
	// A later private owner conversation must never be mistaken for the wake.
	engine, _ = newLiveFixture(t, liveTestThread, "",
		map[string][]codexItem{"t0": {
			{Type: "userMessage", Content: json.RawMessage(mustJSON([]map[string]any{{"type": "text", "text": "private owner question"}}))},
			agentItem("private owner answer"),
		}},
		[]liveTurnSummary{{ID: "t0", Status: "completed"}}, nil)
	if _, _, err = engine.Recover(context.Background(), key, ""); err == nil {
		t.Fatal("recovery read a private turn without the wake marker")
	}
	// Multiple wake matches must fail closed.
	engine, _ = newLiveFixture(t, liveTestThread, "",
		map[string][]codexItem{
			"t1": {wakeUserItem(key, wakeMarker(key)+"first"), agentItem("one")},
			"t2": {wakeUserItem(key, wakeMarker(key)+"second"), agentItem("two")},
		},
		[]liveTurnSummary{{ID: "t1", Status: "completed"}, {ID: "t2", Status: "completed"}}, nil)
	if _, _, err = engine.Recover(context.Background(), key, ""); err == nil {
		t.Fatal("multiple wake matches must fail closed")
	}
	// An in-progress wake turn stays pending.
	engine, _ = newLiveFixture(t, liveTestThread, "",
		map[string][]codexItem{"turn-live-1": {wakeUserItem(key, wakeMarker(key)+"synthetic")}},
		[]liveTurnSummary{{ID: "turn-live-1", Status: "inProgress"}}, nil)
	if _, _, err = engine.Recover(context.Background(), key, "turn-live-1"); !errors.Is(err, ErrRuntimePending) {
		t.Fatalf("in-progress wake turn must stay pending: %v", err)
	}
	// A recovered turn that ran tools must fail closed, never publish.
	engine, _ = newLiveFixture(t, liveTestThread, "",
		map[string][]codexItem{"turn-live-1": {wakeUserItem(key, wakeMarker(key)+"synthetic"), commandItem(), agentItem("tool answer")}},
		[]liveTurnSummary{{ID: "turn-live-1", Status: "completed"}}, nil)
	if _, _, err = engine.Recover(context.Background(), key, "turn-live-1"); !errors.Is(err, ErrTurnFailed) {
		t.Fatalf("recovered tool turn must fail closed: %v", err)
	}
	if strings.Contains(requests.String(), "turn/start") {
		t.Fatalf("recovery must never start another turn: %s", requests.String())
	}
}

// TestCodexLiveRecoveryRejectsPollutedMarker covers the privacy gap where an
// owner resubmits the wake text without the delivery key: the marker alone
// must never confirm a delivery, and a clean key match plus a polluted match
// must fail closed on uniqueness.
func TestCodexLiveRecoveryRejectsPollutedMarker(t *testing.T) {
	key := strings.Repeat("9", 64)
	// Owner resubmitted the wake text with no clientId: never confirmable.
	engine, _ := newLiveFixture(t, liveTestThread, "",
		map[string][]codexItem{"t0": {
			{Type: "userMessage", Content: json.RawMessage(mustJSON([]map[string]any{{"type": "text", "text": wakeMarker(key) + "copy"}}))},
			agentItem("owner's own answer"),
		}},
		[]liveTurnSummary{{ID: "t0", Status: "completed"}}, nil)
	if _, _, err := engine.Recover(context.Background(), key, ""); err == nil {
		t.Fatal("polluted marker without the delivery key must never be published")
	}
	// A clean key match plus a polluted marker match is not unique.
	engine, _ = newLiveFixture(t, liveTestThread, "",
		map[string][]codexItem{
			"t0": {wakeUserItem(key, wakeMarker(key)+"first"), agentItem("one")},
			"t1": {
				{Type: "userMessage", Content: json.RawMessage(mustJSON([]map[string]any{{"type": "text", "text": wakeMarker(key) + "copy"}}))},
				agentItem("two"),
			},
		},
		[]liveTurnSummary{{ID: "t0", Status: "completed"}, {ID: "t1", Status: "completed"}}, nil)
	if _, _, err := engine.Recover(context.Background(), key, ""); err == nil {
		t.Fatal("polluted match must count toward uniqueness and fail closed")
	}
}

func TestCodexLiveRejectsNonWakeKeyAndBadUUID(t *testing.T) {
	engine, _ := newLiveFixture(t, liveTestThread, "", nil, nil, nil)
	if _, err := engine.Start(context.Background(), "not-a-key", "x", func(string) error { return nil }); !errors.Is(err, ErrTurnFailed) {
		t.Fatalf("non-wake key accepted: %v", err)
	}
	if codexThreadUUID("not-a-uuid") {
		t.Fatal("non-UUID thread accepted")
	}
	if !codexThreadUUID(liveTestThread) {
		t.Fatal("valid UUID rejected")
	}
}

// TestCodexLiveNeverInterruptsOwnerMergeAfterOwnership covers the intended design:
// even once the wake item proves the turn is this delivery's own, a later
// owner message merged into the same turn fails the delivery closed WITHOUT
// any interrupt: the owner may be actively working in that turn, and
// interrupting it would cancel the owner's own message.
func TestCodexLiveNeverInterruptsOwnerMergeAfterOwnership(t *testing.T) {
	key := strings.Repeat("8", 64)
	engine, requests := newLiveFixture(t, liveTestThread, "turn-live-8",
		map[string][]codexItem{"turn-live-8": {
			wakeUserItem(key, wakeMarker(key)+"synthetic"),
			{Type: "userMessage", Content: json.RawMessage(mustJSON([]map[string]any{{"type": "text", "text": "owner typed mid-turn"}}))},
			agentItem("answer to the owner"),
		}},
		nil, map[string]string{"turn-live-8": "completed"},
		notify("turn/started", `{"threadId":`+liveThreadJSON+`,"turn":{"id":"turn-live-8"}}`),
		notify("item/started", `{"threadId":`+liveThreadJSON+`,"turnId":"turn-live-8","item":{"type":"userMessage","id":"u1","clientId":"`+key+`","content":[{"type":"text","text":"wake"}]}}`),
		notify("item/started", `{"threadId":`+liveThreadJSON+`,"turnId":"turn-live-8","item":{"type":"userMessage","id":"u2","clientId":"owner-client","content":[{"type":"text","text":"owner typed mid-turn"}]}}`),
		notify("turn/completed", `{"threadId":`+liveThreadJSON+`,"turn":{"id":"turn-live-8","status":"completed","items":[]}}`),
	)
	reply, err := engine.Start(context.Background(), key, "synthetic", func(string) error { return nil })
	if !errors.Is(err, ErrTurnFailed) || reply != "" {
		t.Fatalf("owner merge after ownership must fail closed: reply=%q err=%v", reply, err)
	}
	if strings.Contains(requests.String(), "turn/interrupt") {
		t.Fatalf("an owner-merged turn must never be interrupted: %s", requests.String())
	}
}

// TestCodexLiveRecoveryTransportStaysPending covers the recovery durability
// requirement: a broken history read says nothing about a committed reply, so
// it must stay pending and never mark the delivery failed or re-run the turn.
func TestCodexLiveRecoveryTransportStaysPending(t *testing.T) {
	key := strings.Repeat("6", 64)
	engine, _ := newLiveFixture(t, liveTestThread, "", nil, nil, nil)
	engine.dial = func(context.Context) (*liveClient, error) {
		ch := make(chan codexRPC, 4)
		// The daemon accepts the resume but the connection then closes mid
		// history read: a transport failure, not a daemon answer.
		ch <- mustRPC(`{"id":1,"result":{"thread":{"id":"` + liveTestThread + `","status":{"type":"idle"},"ephemeral":false,"historyMode":"paginated"},"approvalPolicy":"never","sandbox":{"type":"readOnly","networkAccess":false}}}`)
		close(ch)
		done := make(chan struct{})
		close(done)
		var output strings.Builder
		return &liveClient{rpcConn: rpcConn{messages: ch, encoder: json.NewEncoder(&output),
			stdin: closerFunc(func() error { return nil }), cancel: func() {}, done: done, ignoreServerRequests: true}, thread: liveTestThread}, nil
	}
	if _, _, err := engine.Recover(context.Background(), key, "turn-live-1"); !errors.Is(err, ErrRuntimePending) {
		t.Fatalf("broken recovery read must stay pending: %v", err)
	}
}

// TestCodexLiveDeadlineInterruptsOwnedTurn covers the timeout path: when the
// delivery budget expires while the owner's turn is still running, the runner
// stops only its own, ownership-proven wake turn instead of leaving it holding
// the thread. A raced owner turn (no wake item) is never interrupted.
func TestCodexLiveDeadlineInterruptsOwnedTurn(t *testing.T) {
	key := strings.Repeat("7", 64)
	// Owned case: the wake user message is proven, then the turn never
	// completes within the budget, so the deadline must interrupt it.
	engine, requests := newLiveFixture(t, liveTestThread, "turn-live-9",
		map[string][]codexItem{"turn-live-9": {wakeUserItem(key, wakeMarker(key)+"synthetic")}},
		nil, nil,
		notify("turn/started", `{"threadId":`+liveThreadJSON+`,"turn":{"id":"turn-live-9"}}`),
		notify("item/started", `{"threadId":`+liveThreadJSON+`,"turnId":"turn-live-9","item":{"type":"userMessage","id":"u1","clientId":"`+key+`","content":[{"type":"text","text":"wake"}]}}`),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	reply, err := engine.Start(ctx, key, "synthetic", func(string) error { return nil })
	if err == nil || reply != "" {
		t.Fatalf("expired wake turn must fail: reply=%q err=%v", reply, err)
	}
	if !strings.Contains(requests.String(), "turn/interrupt") {
		t.Fatalf("owned timed-out wake turn was not interrupted: %s", requests.String())
	}
	// Raced case: no wake item is ever proven, so the deadline must not touch
	// the owner's turn even when it expires.
	engine, requests = newLiveFixture(t, liveTestThread, "turn-live-9",
		map[string][]codexItem{"turn-live-9": {
			{Type: "userMessage", Content: json.RawMessage(mustJSON([]map[string]any{{"type": "text", "text": "owner prompt"}}))},
		}},
		nil, nil,
		notify("turn/started", `{"threadId":`+liveThreadJSON+`,"turn":{"id":"turn-live-9"}}`),
	)
	ctx, cancel = context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if reply, err = engine.Start(ctx, key, "synthetic", func(string) error { return nil }); err == nil || reply != "" {
		t.Fatalf("raced expired turn must fail: reply=%q err=%v", reply, err)
	}
	if strings.Contains(requests.String(), "turn/interrupt") {
		t.Fatalf("raced owner turn must never be interrupted on deadline: %s", requests.String())
	}
}

// TestCodexLiveTransientInternalErrorStaysRecoverable covers the round-8
// finding that a daemon-side JSON-RPC internal error (-32603) is never a
// thread-policy or identity answer: a transient rejection during recovery
// must keep the delivery pending instead of failing it permanently, even if
// a committed reply already exists in the thread.
func TestCodexLiveTransientInternalErrorStaysRecoverable(t *testing.T) {
	key := strings.Repeat("f", 64)
	engine, _ := newLiveFixture(t, liveTestThread, "", nil, nil, nil)
	engine.dial = func(context.Context) (*liveClient, error) {
		ch := make(chan codexRPC, 4)
		// The resume answer is a transient internal error, not a policy
		// answer: the connection stays usable afterwards.
		ch <- mustRPC(`{"id":1,"error":{"code":-32603,"message":"internal error"}}`)
		close(ch)
		done := make(chan struct{})
		close(done)
		var output strings.Builder
		return &liveClient{rpcConn: rpcConn{messages: ch, encoder: json.NewEncoder(&output),
			stdin: closerFunc(func() error { return nil }), cancel: func() {}, done: done, ignoreServerRequests: true}, thread: liveTestThread}, nil
	}
	if _, _, err := engine.Recover(context.Background(), key, "turn-live-1"); !errors.Is(err, ErrRuntimePending) {
		t.Fatalf("transient daemon internal error must stay recoverable: %v", err)
	}
}

// TestCodexLiveInProgressJournaledTurnStaysPending covers the round-8
// finding that a journaled wake turn still running (its user item not
// persisted yet) must stay pending instead of failing the uniqueness check.
func TestCodexLiveInProgressJournaledTurnStaysPending(t *testing.T) {
	key := strings.Repeat("5", 64)
	engine, _ := newLiveFixture(t, liveTestThread, "", nil,
		[]liveTurnSummary{{ID: "turn-live-1", Status: "inProgress"}}, nil)
	if _, _, err := engine.Recover(context.Background(), key, "turn-live-1"); !errors.Is(err, ErrRuntimePending) {
		t.Fatalf("running journaled turn must stay pending: %v", err)
	}
}

// TestCodexLiveReadyTransientFailureStaysQueued covers the round-8 finding
// that a transport failure during Ready must not exit the runner: it is
// reported as a queued state so the next registration retries.
func TestCodexLiveReadyTransientFailureStaysQueued(t *testing.T) {
	engine, _ := newLiveFixture(t, liveTestThread, "", nil, nil, nil)
	engine.dial = func(context.Context) (*liveClient, error) {
		ch := make(chan codexRPC, 4)
		// A transport failure: the channel closes without any answer.
		close(ch)
		done := make(chan struct{})
		close(done)
		var output strings.Builder
		return &liveClient{rpcConn: rpcConn{messages: ch, encoder: json.NewEncoder(&output),
			stdin: closerFunc(func() error { return nil }), cancel: func() {}, done: done, ignoreServerRequests: true}, thread: liveTestThread}, nil
	}
	if err := engine.Ready(context.Background()); !errors.Is(err, ErrRuntimeQueued) {
		t.Fatalf("transient Ready failure must stay queued, got %v", err)
	}
}

// TestCodexLiveTransientThreadReadStaysQueued covers the round-9 finding that
// a transient -32603 on thread/read (inside Start, after the policy check)
// must not be reported as a lost thread: the delivery stays recoverable
// (queued) instead of being stranded in "starting" for a permanent recovery
// failure on a turn that never started.
func TestCodexLiveTransientThreadReadStaysQueued(t *testing.T) {
	engine, _ := newLiveFixture(t, liveTestThread, "", nil, nil, nil)
	engine.dial = func(context.Context) (*liveClient, error) {
		ch := make(chan codexRPC, 4)
		// The resume answer is safe; the thread/read answer is a transient
		// internal error, not an answer about this thread.
		ch <- mustRPC(`{"id":1,"result":{"thread":{"id":"` + liveTestThread + `","status":{"type":"idle"},"ephemeral":false,"historyMode":"paginated"},"approvalPolicy":"never","sandbox":{"type":"readOnly","networkAccess":false}}}`)
		ch <- mustRPC(`{"id":2,"error":{"code":-32603,"message":"internal error"}}`)
		close(ch)
		done := make(chan struct{})
		close(done)
		var output strings.Builder
		return &liveClient{rpcConn: rpcConn{messages: ch, encoder: json.NewEncoder(&output),
			stdin: closerFunc(func() error { return nil }), cancel: func() {}, done: done, ignoreServerRequests: true}, thread: liveTestThread}, nil
	}
	if _, err := engine.Start(context.Background(), strings.Repeat("a", 64), "synthetic", func(string) error { return nil }); !errors.Is(err, ErrRuntimeQueued) {
		t.Fatalf("transient thread/read error must keep the delivery queued, got %v", err)
	}
}

// TestCodexLiveAmbiguousTurnStartNeverResubmits covers the round-9 finding
// that a transient -32603 (or an unparsable error payload carrying code 0)
// from turn/start is NOT proof that no turn started: the outcome is
// ambiguous, so the error must stay plain (the runner keeps the journal in
// "starting" and recovers from persisted history) instead of rolling back
// for resubmission, which could run the wake turn twice.
func TestCodexLiveAmbiguousTurnStartNeverResubmits(t *testing.T) {
	for name, frame := range map[string]string{
		"transient_internal_error": `{"id":2,"error":{"code":-32603,"message":"internal error"}}`,
		"unparsable_error_payload": `{"id":2,"error":{"data":"not-an-object"}}`,
	} {
		t.Run(name, func(t *testing.T) {
			engine, _ := newLiveFixture(t, liveTestThread, "", nil, nil, nil)
			var wire strings.Builder
			engine.dial = func(context.Context) (*liveClient, error) {
				ch := make(chan codexRPC, 4)
				ch <- mustRPC(`{"id":1,"result":{"thread":{"id":"` + liveTestThread + `","status":{"type":"idle"},"ephemeral":false,"historyMode":"paginated"},"approvalPolicy":"never","sandbox":{"type":"readOnly","networkAccess":false}}}`)
				ch <- mustRPC(`{"id":2,"result":{"thread":{"id":"` + liveTestThread + `","status":{"type":"idle"}}}}`)
				ch <- mustRPC(strings.Replace(frame, `"id":2`, `"id":3`, 1))
				close(ch)
				done := make(chan struct{})
				close(done)
				return &liveClient{rpcConn: rpcConn{messages: ch, encoder: json.NewEncoder(&wire),
					stdin: closerFunc(func() error { return nil }), cancel: func() {}, done: done, ignoreServerRequests: true}, thread: liveTestThread}, nil
			}
			_, err := engine.Start(context.Background(), strings.Repeat("b", 64), "synthetic", func(string) error { return nil })
			if err == nil || errors.Is(err, ErrRuntimeQueued) {
				t.Fatalf("ambiguous turn/start outcome must stay a plain error so it is never resubmitted: %v", err)
			}
			if count := strings.Count(wire.String(), `"method":"turn/start"`); count != 1 {
				t.Fatalf("an ambiguous turn/start must never be resubmitted: got %d submissions", count)
			}
			if strings.Contains(wire.String(), "turn/interrupt") {
				t.Fatalf("an ambiguous turn/start must never interrupt: %s", wire.String())
			}
		})
	}
}

// TestCodexLiveDefiniteTurnStartRejectionStaysQueued is the control for the
// ambiguous case: a definite daemon rejection (a policy-shaped error, not a
// transient internal error) still proves no turn started, so the delivery
// keeps the bounded queued retry.
func TestCodexLiveDefiniteTurnStartRejectionStaysQueued(t *testing.T) {
	engine, _ := newLiveFixture(t, liveTestThread, "", nil, nil, nil)
	engine.dial = func(context.Context) (*liveClient, error) {
		ch := make(chan codexRPC, 4)
		ch <- mustRPC(`{"id":1,"result":{"thread":{"id":"` + liveTestThread + `","status":{"type":"idle"},"ephemeral":false,"historyMode":"paginated"},"approvalPolicy":"never","sandbox":{"type":"readOnly","networkAccess":false}}}`)
		ch <- mustRPC(`{"id":2,"result":{"thread":{"id":"` + liveTestThread + `","status":{"type":"idle"}}}}`)
		ch <- mustRPC(`{"id":3,"error":{"code":-32600,"message":"invalid request"}}`)
		close(ch)
		done := make(chan struct{})
		close(done)
		var output strings.Builder
		return &liveClient{rpcConn: rpcConn{messages: ch, encoder: json.NewEncoder(&output),
			stdin: closerFunc(func() error { return nil }), cancel: func() {}, done: done, ignoreServerRequests: true}, thread: liveTestThread}, nil
	}
	if _, err := engine.Start(context.Background(), strings.Repeat("c", 64), "synthetic", func(string) error { return nil }); !errors.Is(err, ErrRuntimeQueued) {
		t.Fatalf("definite turn/start rejection must stay queued: %v", err)
	}
}

// TestCodexLiveAmbiguousStartRunningTurnStaysPending covers the round-9
// follow-on: after an ambiguous turn/start outcome, recovery has no journaled
// turn ID, and the possibly-started wake turn may still be running with its
// user item not persisted yet. An inProgress turn in the scanned window must
// keep recovery pending instead of failing the uniqueness check permanently.
func TestCodexLiveAmbiguousStartRunningTurnStaysPending(t *testing.T) {
	key := strings.Repeat("2", 64)
	engine, _ := newLiveFixture(t, liveTestThread, "",
		map[string][]codexItem{},
		[]liveTurnSummary{{ID: "turn-live-1", Status: "inProgress"}}, nil)
	if _, _, err := engine.Recover(context.Background(), key, ""); !errors.Is(err, ErrRuntimePending) {
		t.Fatalf("an inProgress turn during an ambiguous-start scan must stay pending: %v", err)
	}
}

// TestSpawnLiveClientAttachesOverUnixWebSocket guards the real transport: a
// fake daemon serving the WebSocket JSON-RPC protocol on a Unix socket is
// attached with one initialize handshake, and Close returns cleanly.
func TestSpawnLiveClientAttachesOverUnixWebSocket(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the live transport targets the Linux or macOS daemon")
	}
	dir := t.TempDir()
	sock := filepath.Join(dir, "fake.sock")
	listener, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	served := make(chan struct{})
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		br := bufio.NewReader(conn)
		req, err := http.ReadRequest(br)
		if err != nil {
			return
		}
		rw := &fakeResponseWriter{conn: conn, reader: br}
		ws, err := upgrader.Upgrade(rw, req, nil)
		if err != nil {
			return
		}
		defer ws.Close()
		_, data, err := ws.ReadMessage()
		if err != nil {
			return
		}
		var msg codexRPC
		if json.Unmarshal(data, &msg) != nil || msg.Method != "initialize" {
			return
		}
		close(served)
		_ = ws.WriteMessage(websocket.TextMessage, []byte(`{"id":1,"result":{"userAgent":"fake","codexHome":"/tmp","platformFamily":"unix","platformOs":"linux"}}`))
		// Keep reading until the client closes so Close is exercised.
		for {
			if _, _, err := ws.ReadMessage(); err != nil {
				return
			}
		}
	}()
	bin := filepath.Join(dir, "fake-codex")
	script := "#!/bin/sh\necho '{\"status\":\"running\",\"socketPath\":\"" + sock + "\",\"appServerVersion\":\"fake-0.0.0\"}'\n"
	if err := os.WriteFile(bin, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	client, err := spawnLiveClient(ctx, CodexLiveOptions{Thread: liveTestThread, CodexBin: bin})
	if err != nil {
		t.Fatalf("attach against the fake daemon failed: %v", err)
	}
	client.Close()
	select {
	case <-served:
	case <-time.After(5 * time.Second):
		t.Fatal("the fake daemon never received the initialize request")
	}
}

// fakeResponseWriter adapts a raw connection to the http.ResponseWriter that
// gorilla's Upgrader requires. Only the header and the underlying net.Conn
// matter for the WebSocket upgrade over a Unix socket.
type fakeResponseWriter struct {
	conn        net.Conn
	reader      *bufio.Reader
	header      http.Header
	status      int
	wroteHeader bool
}

func (w *fakeResponseWriter) Header() http.Header {
	if w.header == nil {
		w.header = http.Header{}
	}
	return w.header
}
func (w *fakeResponseWriter) Write(p []byte) (int, error) {
	w.wroteHeader = true
	return w.conn.Write(p)
}
func (w *fakeResponseWriter) WriteHeader(code int) { w.status = code; w.wroteHeader = true }

// Hijack returns the raw connection so gorilla's Upgrader can perform the
// RFC6455 handshake directly over the Unix socket.
func (w *fakeResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return w.conn, bufio.NewReadWriter(w.reader, bufio.NewWriter(w.conn)), nil
}

var upgrader = websocket.Upgrader{}
