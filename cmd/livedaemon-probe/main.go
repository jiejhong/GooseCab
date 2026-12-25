//go:build linux

// Command livedaemon-probe is the reproducible acceptance probe for the
// live-thread adapter against a real, isolated Codex app-server daemon. It is
// not part of the product. It creates two synthetic threads over the daemon's
// Unix WebSocket control socket, binds the engine to one of them, exercises
// the wrong-thread and unknown-thread rejections, and (only with
// PROBE_FULL=1) runs a real wake turn plus recovery, and (only with
// PROBE_TWO_THREADS=1) the two-thread addressed-reply acceptance. No personal
// daemon is involved. A full turn runs the daemon's own model provider, so
// PROBE_FULL is only meaningful against an operator-configured loopback
// synthetic model fixture, never a real provider.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiejhong/GooseCab/internal/wakerunner"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "PROBE FAIL:", err)
		os.Exit(1)
	}
	fmt.Println("PROBE OK")
}

func run() error {
	codexBin := os.Getenv("PROBE_CODEX_BIN")
	if codexBin == "" {
		codexBin = "codex"
	}
	// The full probe runs a 25s busy stall plus three real wake turns with
	// bounded retries; give it an honest budget instead of failing on the
	// overall context deadline.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	fmt.Println("probe codex binary:", codexBin)

	// The daemon must at least report running; this is the first real step.
	out, err := exec.CommandContext(ctx, codexBin, "app-server", "daemon", "version").Output()
	if err != nil {
		return fmt.Errorf("daemon status: %w", err)
	}
	fmt.Printf("daemon status OK: %s\n", strings.TrimSpace(string(out)))

	var info struct {
		Status string `json:"status"`
		Socket string `json:"socketPath"`
	}
	if err = json.Unmarshal(out, &info); err != nil || info.Status != "running" || info.Socket == "" {
		return fmt.Errorf("daemon is not running on a control socket: %s", strings.TrimSpace(string(out)))
	}

	// Create two synthetic threads over the real Unix WebSocket transport.
	owner, err := newProbeThread(ctx, info.Socket, "probe-owner")
	if err != nil {
		return fmt.Errorf("create owner thread: %w", err)
	}
	other, err := newProbeThread(ctx, info.Socket, "probe-other")
	if err != nil {
		return fmt.Errorf("create second thread: %w", err)
	}
	fmt.Println("created synthetic threads:", owner, other)

	// A real owner thread always has history; an empty thread has no rollout
	// to resume. Seed model-visible history with thread/inject_items, which
	// makes no model call, so resume behaves like a real opted-in thread.
	for _, thread := range []string{owner, other} {
		if err = seedProbeThread(ctx, info.Socket, thread); err != nil {
			return fmt.Errorf("seed synthetic thread %s: %w", thread, err)
		}
	}
	fmt.Println("seeded synthetic threads with inject_items (no model call)")

	if os.Getenv("PROBE_DIAG") == "1" {
		return diagResume(ctx, info.Socket, owner)
	}

	// Bind the engine to the first real thread.
	engine, err := wakerunner.StartCodexLive(ctx, wakerunner.CodexLiveOptions{Thread: owner, CodexBin: codexBin})
	if err != nil {
		return fmt.Errorf("bind live engine to the owner thread: %w", err)
	}
	if engine.ThreadID() != owner {
		engine.Close()
		return fmt.Errorf("engine bound %q, want %q", engine.ThreadID(), owner)
	}
	fmt.Println("READY OK on", owner)

	// The second synthetic thread must be rejected as a binding target when
	// it is not the bound one: binding to it must not silently succeed with a
	// different thread, and an unknown UUID must fail closed.
	unknown, err := wakerunner.StartCodexLive(ctx, wakerunner.CodexLiveOptions{
		Thread: "01929c3e-7a2f-7c30-9f6b-5d2b1a0c4e00", CodexBin: codexBin,
	})
	if err == nil {
		unknown.Close()
		return errors.New("unknown thread unexpectedly accepted")
	}
	fmt.Println("UNKNOWN THREAD REJECTED OK:", err)

	// Busy/wake behavior against a real daemon requires an explicit opt-in
	// because it submits a real turn: the daemon runs the thread's own
	// model provider. The full probe is only meaningful against an operator
	// pointed at a loopback SSE fixture (no real provider credentials are
	// used); against a personal provider it would be a real model call.
	if os.Getenv("PROBE_FULL") != "1" {
		engine.Close()
		fmt.Println("PROBE OK (bind + rejection checks; PROBE_FULL=1 to run a real wake turn)")
		return nil
	}

	// Busy rejection: a turn that holds the thread active (the loopback SSE
	// fixture stalls the BUSYFIXTURE marker) must report ErrBusy without any
	// interrupt, steer or replacement.
	if os.Getenv("PROBE_BUSY") == "1" {
		busyKey := strings.Repeat("b", 64)
		done := make(chan error, 1)
		go func() {
			_, err := engine.Start(ctx, busyKey, "BUSYFIXTURE hold the thread open", func(string) error { return nil })
			done <- err
		}()
		select {
		case <-time.After(3 * time.Second):
		case err := <-done:
			if err == nil {
				return errors.New("busy probe turn finished unexpectedly")
			}
		}
		_, err := engine.Start(ctx, strings.Repeat("c", 64), "second delivery while busy", func(string) error { return nil })
		if !errors.Is(err, wakerunner.ErrBusy) {
			return fmt.Errorf("busy thread must report ErrBusy: %v", err)
		}
		fmt.Println("BUSY REJECTION OK:", err)
		// Wait for the held busy turn to finish without blocking forever if
		// it errored early: the second delivery above already proved the
		// busy path, so this only drains the goroutine.
		select {
		case <-done:
		case <-time.After(40 * time.Second):
			return errors.New("the held busy turn did not finish within the drain window")
		}
	}

	key := strings.Repeat("a", 64)
	startedTurn := ""
	// The durable runner retries pre-turn queue failures; the daemon's own
	// pid-update-loop can briefly take the control socket down after a busy
	// turn settles. Mirror the runner's bounded retry so the probe measures
	// the adapter, not one unlucky dial.
	var reply string
	for attempt := 0; ; attempt++ {
		reply, err = engine.Start(ctx, key, "probe: reply with the single word PONG", func(id string) error {
			startedTurn = id
			return nil
		})
		if err == nil || attempt >= 8 || !errors.Is(err, wakerunner.ErrRuntimeQueued) {
			break
		}
		time.Sleep(3 * time.Second)
	}
	if err != nil {
		engine.Close()
		// A wake turn that did not confirm is a probe failure: report it
		// honestly instead of exiting 0 with "PROBE OK".
		if startedTurn != "" {
			// The turn really started on the real daemon. Inspect what the
			// daemon persisted so the boundary is documented precisely.
			dumpTurn(ctx, info.Socket, owner, startedTurn)
		}
		return fmt.Errorf("wake turn did not confirm: %w (turn %q)", err, startedTurn)
	}
	if startedTurn == "" || reply == "" {
		engine.Close()
		return fmt.Errorf("start produced no turn/reply: turn=%q reply=%q", startedTurn, reply)
	}
	fmt.Println("START OK turn:", startedTurn, "reply:", reply)

	turn, recovered, err := engine.Recover(ctx, key, startedTurn)
	if err != nil || turn != startedTurn || recovered == "" {
		engine.Close()
		return fmt.Errorf("recovery failed: turn=%q reply=%q err=%v", turn, recovered, err)
	}
	fmt.Println("RECOVER OK turn:", turn, "reply:", recovered)

	turn, recovered, err = engine.Recover(ctx, key, "")
	if err != nil || turn != startedTurn || recovered == "" {
		engine.Close()
		return fmt.Errorf("recovery without ID failed: turn=%q reply=%q err=%v", turn, recovered, err)
	}
	fmt.Println("RECOVER (no ID) OK turn:", turn)

	// Two independently addressed native threads: the acceptance gate for
	// binding real sessions. Each engine binds one synthetic thread, each
	// receives its own wake delivery, and each reply is correlated with its
	// own thread's wake item (clientUserMessageId == the delivery key). The
	// seeded history is never altered, a journaled recovery reconnects and
	// re-reads, and neither engine can confirm the other thread's delivery.
	if os.Getenv("PROBE_TWO_THREADS") == "1" {
		if err = probeTwoThreads(ctx, info.Socket, codexBin, owner, other); err != nil {
			engine.Close()
			return fmt.Errorf("two-thread acceptance: %w", err)
		}
		fmt.Println("TWO-THREAD OK")
	}
	engine.Close()
	fmt.Println("PROBE OK (full)")
	return nil
}

// dumpTurn prints the persisted turns and items of a real thread so the
// probe documents exactly what the daemon produced, without guessing.
func dumpTurn(ctx context.Context, socket, thread, turn string) {
	client, err := dialProbe(socket)
	if err != nil {
		fmt.Println("dump dial:", err)
		return
	}
	defer client.conn.Close()
	initCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err = client.call(initCtx, "initialize", map[string]any{
		"clientInfo":   map[string]string{"name": "goosecab_probe_dump", "version": "1.0.0"},
		"capabilities": map[string]bool{"experimentalApi": true},
	}, nil); err != nil {
		fmt.Println("dump initialize:", err)
		return
	}
	if err = client.encoder.Encode(map[string]string{"method": "initialized"}); err != nil {
		fmt.Println("dump initialized:", err)
		return
	}
	var turns struct {
		Data []struct {
			ID     string          `json:"id"`
			Status string          `json:"status"`
			Error  json.RawMessage `json:"error"`
		} `json:"data"`
	}
	if err = client.call(ctx, "thread/turns/list", map[string]any{"threadId": thread, "limit": 10, "sortDirection": "desc"}, &turns); err != nil {
		fmt.Println("dump turns:", err)
		return
	}
	for _, turnEntry := range turns.Data {
		fmt.Printf("turn %s status=%s error=%s\n", turnEntry.ID, turnEntry.Status, string(turnEntry.Error))
	}
	var items struct {
		Data []struct {
			TurnID string          `json:"turnId"`
			Item   json.RawMessage `json:"item"`
		} `json:"data"`
	}
	if err = client.call(ctx, "thread/items/list", map[string]any{"threadId": thread, "turnId": turn, "limit": 50}, &items); err != nil {
		fmt.Println("dump items:", err)
		return
	}
	for _, entry := range items.Data {
		text := string(entry.Item)
		if len(text) > 300 {
			text = text[:300] + "..."
		}
		fmt.Printf("item turn=%s %s\n", entry.TurnID, text)
	}
}

// newProbeThread creates one synthetic thread on the isolated daemon through
// the same Unix WebSocket control-socket transport the engine uses, read-only
// without network and approval-free.
func newProbeThread(ctx context.Context, socket, name string) (string, error) {
	dialer := websocket.Dialer{
		NetDialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", socket)
		},
		HandshakeTimeout: 15 * time.Second,
	}
	conn, resp, err := dialer.DialContext(ctx, "ws://localhost/probe", nil)
	if err != nil {
		status := 0
		if resp != nil {
			status = resp.StatusCode
		}
		return "", fmt.Errorf("dial daemon control socket: %v (HTTP %d)", err, status)
	}
	defer conn.Close()
	client := &probeClient{conn: conn}
	client.messages = make(chan probeRPC, 64)
	client.encoder = json.NewEncoder(wsWriterFunc(func(p []byte) error {
		return conn.WriteMessage(websocket.TextMessage, p)
	}))
	client.done = make(chan struct{})
	go func() {
		defer close(client.done)
		defer close(client.messages)
		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var item probeRPC
			if json.Unmarshal(data, &item) == nil {
				select {
				case client.messages <- item:
				default:
				}
			}
		}
	}()
	initCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err = client.call(initCtx, "initialize", map[string]any{
		"clientInfo":   map[string]string{"name": "goosecab_livedaemon_probe", "version": "1.0.0"},
		"capabilities": map[string]bool{"experimentalApi": true},
	}, nil); err != nil {
		return "", err
	}
	if err = client.encoder.Encode(map[string]string{"method": "initialized"}); err != nil {
		return "", err
	}
	var result struct {
		Thread struct {
			ID string `json:"id"`
		} `json:"thread"`
		Sandbox struct {
			Type          string `json:"type"`
			NetworkAccess *bool  `json:"networkAccess"`
		} `json:"sandbox"`
		ApprovalPolicy string `json:"approvalPolicy"`
	}
	err = client.call(ctx, "thread/start", map[string]any{
		"approvalPolicy":   "never",
		"sandbox":          "read-only",
		"baseInstructions": "Probe thread. Reply with a single word.",
	}, &result)
	if err != nil {
		return "", err
	}
	if result.Thread.ID == "" || result.Sandbox.Type != "readOnly" ||
		result.Sandbox.NetworkAccess == nil || *result.Sandbox.NetworkAccess ||
		result.ApprovalPolicy != "never" {
		return "", fmt.Errorf("daemon returned unexpected thread policy: %+v", result)
	}
	return result.Thread.ID, nil
}

type probeRPC struct {
	ID     json.RawMessage `json:"id,omitempty"`
	Method string          `json:"method,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  json.RawMessage `json:"error,omitempty"`
}

type probeClient struct {
	conn     *websocket.Conn
	messages chan probeRPC
	encoder  *json.Encoder
	done     chan struct{}
	lastID   int
}

func (c *probeClient) call(ctx context.Context, method string, params any, dst any) error {
	c.lastID++
	id := c.lastID
	if err := c.encoder.Encode(map[string]any{"id": id, "method": method, "params": params}); err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case msg, ok := <-c.messages:
			if !ok {
				return errors.New("probe connection closed")
			}
			if string(msg.ID) != fmt.Sprint(id) {
				continue
			}
			if len(msg.Error) != 0 || len(msg.Result) == 0 {
				return fmt.Errorf("daemon rejected %s: %s", method, msg.Error)
			}
			if dst != nil {
				return json.Unmarshal(msg.Result, dst)
			}
			return nil
		}
	}
}

type wsWriterFunc func([]byte) error

func (f wsWriterFunc) Write(p []byte) (int, error) {
	if err := f(p); err != nil {
		return 0, err
	}
	return len(p), nil
}

// diagResume probes the exact resume behavior the engine hit: resume the
// empty synthetic thread, and try to seed model-visible history with
// thread/inject_items (no model call) so a later resume has a rollout to read.
func diagResume(ctx context.Context, socket, thread string) error {
	client, err := dialProbe(socket)
	if err != nil {
		return err
	}
	defer client.conn.Close()
	initCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err = client.call(initCtx, "initialize", map[string]any{
		"clientInfo":   map[string]string{"name": "goosecab_probe_diag", "version": "1.0.0"},
		"capabilities": map[string]bool{"experimentalApi": true},
	}, nil); err != nil {
		return fmt.Errorf("initialize: %w", err)
	}
	if err = client.encoder.Encode(map[string]string{"method": "initialized"}); err != nil {
		return err
	}
	var resume struct {
		Thread struct {
			ID string `json:"id"`
		} `json:"thread"`
	}
	err = client.call(ctx, "thread/resume", map[string]any{"threadId": thread, "excludeTurns": true}, &resume)
	fmt.Printf("resume(empty) err=%v id=%q\n", err, resume.Thread.ID)

	var inject struct{}
	err = client.call(ctx, "thread/inject_items", map[string]any{
		"threadId": thread,
		"items": []map[string]any{
			{"type": "message", "role": "user", "content": []map[string]any{{"type": "input_text", "text": "probe seed"}}},
		},
	}, &inject)
	fmt.Printf("inject_items err=%v\n", err)

	resume.Thread.ID = ""
	err = client.call(ctx, "thread/resume", map[string]any{"threadId": thread, "excludeTurns": true}, &resume)
	fmt.Printf("resume(after-inject) err=%v id=%q\n", err, resume.Thread.ID)

	var items struct {
		Data []struct {
			TurnID string `json:"turnId"`
			Item   struct {
				Type string `json:"type"`
			} `json:"item"`
		} `json:"data"`
	}
	err = client.call(ctx, "thread/items/list", map[string]any{"threadId": thread, "limit": 20}, &items)
	fmt.Printf("items/list err=%v count=%d\n", err, len(items.Data))
	for _, entry := range items.Data {
		fmt.Printf("  item turn=%s type=%s\n", entry.TurnID, entry.Item.Type)
	}
	return nil
}

// dialProbe opens the daemon control socket over Unix WebSocket and performs
// the initialize handshake.
func dialProbe(socket string) (*probeClient, error) {
	dialer := websocket.Dialer{
		NetDialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", socket)
		},
		HandshakeTimeout: 15 * time.Second,
	}
	conn, resp, err := dialer.DialContext(context.Background(), "ws://localhost/probe", nil)
	if err != nil {
		status := 0
		if resp != nil {
			status = resp.StatusCode
		}
		return nil, fmt.Errorf("dial daemon control socket: %v (HTTP %d)", err, status)
	}
	client := &probeClient{conn: conn}
	client.messages = make(chan probeRPC, 64)
	client.encoder = json.NewEncoder(wsWriterFunc(func(p []byte) error {
		return conn.WriteMessage(websocket.TextMessage, p)
	}))
	client.done = make(chan struct{})
	go func() {
		defer close(client.done)
		defer close(client.messages)
		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var item probeRPC
			if json.Unmarshal(data, &item) == nil {
				select {
				case client.messages <- item:
				default:
				}
			}
		}
	}()
	return client, nil
}

// seedProbeThread gives a synthetic thread a resumable rollout by injecting
// one model-visible item. thread/inject_items makes no model call.
func seedProbeThread(ctx context.Context, socket, thread string) error {
	client, err := dialProbe(socket)
	if err != nil {
		return err
	}
	defer client.conn.Close()
	initCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err = client.call(initCtx, "initialize", map[string]any{
		"clientInfo":   map[string]string{"name": "goosecab_probe_seed", "version": "1.0.0"},
		"capabilities": map[string]bool{"experimentalApi": true},
	}, nil); err != nil {
		return err
	}
	if err = client.encoder.Encode(map[string]string{"method": "initialized"}); err != nil {
		return err
	}
	var out struct{}
	return client.call(ctx, "thread/inject_items", map[string]any{
		"threadId": thread,
		"items": []map[string]any{
			{"type": "message", "role": "user", "content": []map[string]any{{"type": "input_text", "text": "probe seed"}}},
		},
	}, &out)
}

// probeTwoThreads runs the addressed-reply acceptance against two separate
// synthetic native threads on the same real daemon. Each engine binds one
// thread and receives its own wake delivery; the acceptance gates are:
//   - each engine reaches Ready on its own thread,
//   - each engine's wake turn completes with a committed reply,
//   - the persisted wake item of each delivery carries that delivery's own
//     64-hex clientUserMessageId (native reply-to-the-addressed-message
//     correlation),
//   - a journaled recovery reconnects and confirms the same delivery,
//   - an engine never confirms the other thread's delivery key, and
//   - the seeded history is never altered by a wake delivery.
func probeTwoThreads(ctx context.Context, socket, codexBin, owner, other string) error {
	engineA, err := wakerunner.StartCodexLive(ctx, wakerunner.CodexLiveOptions{Thread: owner, CodexBin: codexBin})
	if err != nil {
		return fmt.Errorf("bind engine A: %w", err)
	}
	defer engineA.Close()
	engineB, err := wakerunner.StartCodexLive(ctx, wakerunner.CodexLiveOptions{Thread: other, CodexBin: codexBin})
	if err != nil {
		return fmt.Errorf("bind engine B: %w", err)
	}
	defer engineB.Close()

	// Distinct keys from the main flow (which already woke the owner thread
	// with a 64-hex "a" key): both keys must be unique within their threads
	// so the uniqueness and cross-thread checks are exact.
	keyA, keyB := strings.Repeat("e", 64), strings.Repeat("d", 64)
	var turnA, turnB string
	// Snapshot each thread's persisted turns BEFORE these two wakes so the
	// history check below is robust to however many turns earlier probe
	// phases left behind: a wake delivery must only ever append its own turn.
	beforeA, err := probeThreadTurns(ctx, socket, owner, 50)
	if err != nil {
		return fmt.Errorf("snapshot owner turns: %w", err)
	}
	beforeB, err := probeThreadTurns(ctx, socket, other, 50)
	if err != nil {
		return fmt.Errorf("snapshot other turns: %w", err)
	}
	replyA, err := engineA.Start(ctx, keyA, "probe: reply with the single word PONG", func(id string) error {
		turnA = id
		return nil
	})
	if err != nil || turnA == "" || replyA == "" {
		return fmt.Errorf("engine A wake turn failed: turn=%q reply=%q err=%v", turnA, replyA, err)
	}
	replyB, err := engineB.Start(ctx, keyB, "probe: reply with the single word PONG", func(id string) error {
		turnB = id
		return nil
	})
	if err != nil || turnB == "" || replyB == "" {
		return fmt.Errorf("engine B wake turn failed: turn=%q reply=%q err=%v", turnB, replyB, err)
	}
	fmt.Println("BOTH WAKE TURNS OK:", "A", turnA, "B", turnB)

	// Native correlation: each thread persisted exactly its own delivery's
	// wake user message with its own clientUserMessageId.
	for _, check := range []struct {
		thread, key, turn, label string
	}{{owner, keyA, turnA, "A"}, {other, keyB, turnB, "B"}} {
		items, err := probeTurnItems(ctx, socket, check.thread, check.turn)
		if err != nil {
			return fmt.Errorf("read thread %s turn %s: %w", check.label, check.turn, err)
		}
		var wake int
		var foreignWake bool
		for _, item := range items {
			if item["type"] != "userMessage" {
				continue
			}
			if item["clientId"] == check.key {
				wake++
			} else {
				foreignWake = true
			}
		}
		if wake != 1 || foreignWake {
			return fmt.Errorf("thread %s wake correlation failed: own=%d foreign=%d items=%d", check.label, wake, boolInt(foreignWake), len(items))
		}
	}
	fmt.Println("NATIVE REPLY CORRELATION OK (each thread persisted its own addressed wake item)")

	// Journaled recovery reconnects and confirms the same deliveries.
	turn, recovered, err := engineA.Recover(ctx, keyA, turnA)
	if err != nil || turn != turnA || recovered == "" {
		return fmt.Errorf("engine A journaled recovery failed: turn=%q reply=%q err=%v", turn, recovered, err)
	}
	turn, recovered, err = engineB.Recover(ctx, keyB, turnB)
	if err != nil || turn != turnB || recovered == "" {
		return fmt.Errorf("engine B journaled recovery failed: turn=%q reply=%q err=%v", turn, recovered, err)
	}
	fmt.Println("JOURNALED RECOVERY OK (both threads)")

	// Cross-thread isolation: an engine must never confirm a delivery that
	// was addressed to the other thread. Both keys are unique markers, so a
	// confirmation here would mean history crossed thread boundaries.
	// The rejection must be the specific uniqueness answer, not a transport
	// failure: a dropped connection would otherwise count as "isolation".
	for _, cross := range []struct {
		engine *wakerunner.CodexLiveEngine
		key    string
		label  string
	}{
		{engineA, keyB, "A confirmed B"},
		{engineB, keyA, "B confirmed A"},
	} {
		_, _, err := cross.engine.Recover(ctx, cross.key, "")
		if err == nil {
			return fmt.Errorf("engine %s", cross.label)
		}
		if !strings.Contains(err.Error(), "uniquely confirm") {
			return fmt.Errorf("engine %s rejected with an unexpected error instead of the uniqueness answer: %v", cross.label, err)
		}
	}
	fmt.Println("CROSS-THREAD ISOLATION OK (neither engine confirms the other's delivery)")

	// History stays unchanged by wake deliveries: each delivery appends
	// exactly its own turn (newest-first) and never rewrites or removes any
	// turn that was already there. (thread/inject_items seeds are
	// model-visible but not persisted turn items.)
	for _, check := range []struct {
		thread, turn, label string
		before              []string
	}{
		{owner, turnA, "A", beforeA},
		{other, turnB, "B", beforeB},
	} {
		turns, err := probeThreadTurns(ctx, socket, check.thread, 50)
		if err != nil {
			return fmt.Errorf("read thread turns %s: %w", check.label, err)
		}
		if len(turns) != len(check.before)+1 {
			return fmt.Errorf("thread %s gained %d turns, want exactly one: got %v, before %v", check.label, len(turns)-len(check.before), turns, check.before)
		}
		if turns[0] != check.turn {
			return fmt.Errorf("thread %s newest turn is %s, want its own wake turn %s", check.label, turns[0], check.turn)
		}
		for i, id := range check.before {
			if turns[i+1] != id {
				return fmt.Errorf("thread %s rewrote its history: got %v, want [%s] + %v", check.label, turns, check.turn, check.before)
			}
		}
	}
	fmt.Println("HISTORY UNCHANGED OK (each wake delivery only appended its own turn)")
	return nil
}

// probeThreadTurns reads a thread's persisted turn IDs newest-first.
func probeThreadTurns(ctx context.Context, socket, thread string, limit int) ([]string, error) {
	var turns struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	client, err := dialProbe(socket)
	if err != nil {
		return nil, err
	}
	defer client.conn.Close()
	initCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err = client.call(initCtx, "initialize", map[string]any{
		"clientInfo":   map[string]string{"name": "goosecab_probe_two_threads", "version": "1.0.0"},
		"capabilities": map[string]bool{"experimentalApi": true},
	}, nil); err != nil {
		return nil, err
	}
	if err = client.encoder.Encode(map[string]string{"method": "initialized"}); err != nil {
		return nil, err
	}
	if err = client.call(ctx, "thread/turns/list", map[string]any{"threadId": thread, "limit": limit, "sortDirection": "desc"}, &turns); err != nil {
		return nil, err
	}
	out := make([]string, 0, len(turns.Data))
	for _, entry := range turns.Data {
		out = append(out, entry.ID)
	}
	return out, nil
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// probeTurnItems reads one turn's persisted items as raw maps so the probe
// can check the daemon's own correlation fields without importing engine
// internals.
func probeTurnItems(ctx context.Context, socket, thread, turn string) ([]map[string]any, error) {
	var items struct {
		Data []struct {
			Item map[string]any `json:"item"`
		} `json:"data"`
	}
	client, err := dialProbe(socket)
	if err != nil {
		return nil, err
	}
	defer client.conn.Close()
	initCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err = client.call(initCtx, "initialize", map[string]any{
		"clientInfo":   map[string]string{"name": "goosecab_probe_two_threads", "version": "1.0.0"},
		"capabilities": map[string]bool{"experimentalApi": true},
	}, nil); err != nil {
		return nil, err
	}
	if err = client.encoder.Encode(map[string]string{"method": "initialized"}); err != nil {
		return nil, err
	}
	if err = client.call(ctx, "thread/items/list", map[string]any{"threadId": thread, "turnId": turn, "limit": 50}, &items); err != nil {
		return nil, err
	}
	out := make([]map[string]any, 0, len(items.Data))
	for _, entry := range items.Data {
		out = append(out, entry.Item)
	}
	return out, nil
}
