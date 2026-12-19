//go:build darwin

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jiejhong/GooseCab/internal/wakerunner"
)

const claudeFixtureSession = "ac96cefb-7178-40cd-8f83-84f16775e621"

type claudeFixtureFrame struct {
	Kind    string `json:"kind"`
	Session string `json:"session"`
	Input   string `json:"input"`
	Turn    string `json:"turn"`
	Reply   string `json:"reply"`
}

type claudeFixtureReceipt struct {
	Key string
	claudeFixtureFrame
}

// Test-only runtime: intentionally absent from the production CLI.
type claudeNativeFixture struct {
	worker *exec.Cmd
	send   io.WriteCloser
	read   <-chan []byte
	state  string
	done   chan struct{}
}

func newClaudeNativeFixture(t *testing.T, ctx context.Context, prefix, origin, state string) *claudeNativeFixture {
	t.Helper()
	provider, err := url.Parse(origin)
	if err != nil || provider.Scheme != "http" || provider.Hostname() != "127.0.0.1" ||
		provider.Port() == "" || provider.User != nil || provider.RawQuery != "" || provider.Path != "" {
		t.Fatal("invalid private fixture provider")
	}
	home := t.TempDir()
	work := t.TempDir()
	script, err := filepath.Abs("../../tests/fixtures/wake-claude-runner.mjs")
	if err != nil {
		t.Fatal(err)
	}
	node, err := exec.LookPath("node")
	if err != nil || !filepath.IsAbs(node) {
		t.Fatal("absolute node runtime required")
	}
	profile := fmt.Sprintf(`(version 1)(allow default)(deny network*)(allow network-outbound (remote ip "localhost:%s"))`, provider.Port())
	canary, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = canary.Close() })
	child := exec.CommandContext(ctx, "/usr/bin/sandbox-exec", "-p", profile, node, script, prefix, claudeFixtureSession,
		fmt.Sprint(canary.Addr().(*net.TCPAddr).Port))
	child.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	child.Cancel = func() error { return syscall.Kill(-child.Process.Pid, syscall.SIGKILL) }
	child.Dir = work
	child.Env = []string{"HOME=" + home, "TMPDIR=" + home, "PATH=/usr/bin:/bin",
		"XDG_CONFIG_HOME=" + filepath.Join(home, "config"), "DISABLE_TELEMETRY=1", "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1",
		"ANTHROPIC_API_KEY=goosecab-fixture-not-a-credential", "ANTHROPIC_BASE_URL=" + origin}
	stdin, err := child.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	child.Stderr = io.Discard
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	rows := make(chan []byte)
	runtime := &claudeNativeFixture{worker: child, send: stdin, read: rows, state: state, done: make(chan struct{})}
	go func() {
		defer close(rows)
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 8<<10), 128<<10)
		for scanner.Scan() {
			select {
			case rows <- append([]byte(nil), scanner.Bytes()...):
			case <-runtime.done:
				return
			case <-ctx.Done():
				return
			}
		}
	}()
	return runtime
}

func (r *claudeNativeFixture) close() {
	if r.worker == nil {
		return
	}
	close(r.done)
	_ = r.send.Close()
	_ = syscall.Kill(-r.worker.Process.Pid, syscall.SIGKILL)
	_ = r.worker.Wait()
	r.worker = nil
}

func (r *claudeNativeFixture) transmit(op, input, body string) error {
	if r.worker == nil {
		return wakerunner.ErrRuntimeLost
	}
	return json.NewEncoder(r.send).Encode(map[string]string{
		"op": op, "session": claudeFixtureSession, "input": input, "body": body,
	})
}

func (r *claudeNativeFixture) expect(ctx context.Context, kind, input string) (claudeFixtureFrame, error) {
	select {
	case row, ok := <-r.read:
		var frame claudeFixtureFrame
		if !ok || json.Unmarshal(row, &frame) != nil || frame.Kind != kind || frame.Session != claudeFixtureSession || frame.Input != input {
			return frame, wakerunner.ErrRuntimeLost
		}
		return frame, nil
	case <-ctx.Done():
		return claudeFixtureFrame{}, ctx.Err()
	}
}

func (r *claudeNativeFixture) Ready(ctx context.Context) error {
	if err := r.transmit("ready", "", ""); err != nil {
		return err
	}
	_, err := r.expect(ctx, "ready", "")
	return err
}

func (r *claudeNativeFixture) receipt(key string) (filename, input string) {
	input = uuid.NewSHA1(uuid.MustParse(claudeFixtureSession), []byte(key)).String()
	return filepath.Join(r.state, input+".json"), input
}
func (r *claudeNativeFixture) Start(ctx context.Context, key, body string, started func(string) error) (string, error) {
	file, input := r.receipt(key)
	if _, err := os.Lstat(file); !errors.Is(err, os.ErrNotExist) {
		return "", wakerunner.ErrRuntimeLost
	}
	if err := wakerunner.WritePrivate(file, claudeFixtureReceipt{Key: key, claudeFixtureFrame: claudeFixtureFrame{Kind: "pending", Session: claudeFixtureSession, Input: input}}); err != nil {
		return "", err
	}
	if err := r.transmit("start", input, body); err != nil {
		return "", err
	}
	start, err := r.expect(ctx, "started", input)
	if err != nil || start.Turn == "" || start.Reply != "" {
		return "", wakerunner.ErrRuntimeLost
	}
	if err := wakerunner.WritePrivate(file, claudeFixtureReceipt{Key: key, claudeFixtureFrame: start}); err != nil {
		return "", err
	}
	if err := started(start.Turn); err != nil {
		return "", err
	}
	done, err := r.expect(ctx, "complete", input)
	if err != nil || done.Turn != start.Turn || strings.TrimSpace(done.Reply) == "" {
		return "", wakerunner.ErrRuntimeLost
	}
	if err := wakerunner.WritePrivate(file, claudeFixtureReceipt{Key: key, claudeFixtureFrame: done}); err != nil {
		return "", err
	}
	return done.Reply, nil
}
func (r *claudeNativeFixture) Recover(_ context.Context, key, turn string) (string, string, error) {
	file, input := r.receipt(key)
	raw, err := os.ReadFile(file)
	var saved claudeFixtureReceipt
	if err != nil || json.Unmarshal(raw, &saved) != nil || saved.Key != key || saved.Kind != "complete" ||
		saved.Session != claudeFixtureSession || saved.Input != input || saved.Turn == "" || saved.Reply == "" ||
		(turn != "" && turn != saved.Turn) {
		return "", "", wakerunner.ErrRuntimeLost
	}
	return saved.Turn, saved.Reply, nil
}

const claudeFixtureModel = "claude-opus-5-5"

func TestClaudeNativeWakeProcess(t *testing.T) {
	prefix := os.Getenv("GOOSECAB_TEST_CLAUDE_SDK_PREFIX")
	if prefix == "" {
		t.Skip("set GOOSECAB_TEST_CLAUDE_SDK_PREFIX to test a pinned, isolated official SDK on macOS")
	}
	if !filepath.IsAbs(prefix) {
		t.Fatal("fixture SDK prefix must be absolute")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	cases := [2]wakeProcessCase{
		{eventID: "claude-native-1", text: "@target synthetic Claude first", reply: "fixture answer 1"},
		{eventID: "claude-native-2", text: "@target synthetic Claude second", reply: "fixture answer 2"},
	}
	requests := make(chan wakeProcessRequest)
	var accepted, rejected atomic.Int32
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload struct {
			Model    string            `json:"model"`
			Stream   bool              `json:"stream"`
			Tools    []json.RawMessage `json:"tools"`
			MCP      []json.RawMessage `json:"mcp_servers"`
			Messages []struct {
				Role    string `json:"role"`
				Content []struct {
					Type string
					Text string
				}
			} `json:"messages"`
		}
		refuse := func() { rejected.Add(1); http.Error(w, "fixture rejected request", http.StatusBadRequest) }
		if r.Method != http.MethodPost || r.URL.Path != "/v1/messages" || r.Header.Get("x-api-key") != "goosecab-fixture-not-a-credential" ||
			json.NewDecoder(http.MaxBytesReader(w, r.Body, 128<<10)).Decode(&payload) != nil ||
			payload.Model != claudeFixtureModel || !payload.Stream || len(payload.Tools) != 0 || len(payload.MCP) != 0 {
			refuse()
			return
		}
		var body string
		for _, m := range payload.Messages {
			if m.Role == "user" {
				body = ""
				for _, b := range m.Content {
					if b.Type == "text" {
						body += b.Text
					}
				}
			}
		}
		if body != "GooseCab message:\n"+cases[0].text && body != "GooseCab message:\n"+cases[1].text {
			refuse()
			return
		}
		n := accepted.Add(1)
		if n > 2 || body != "GooseCab message:\n"+cases[n-1].text {
			refuse()
			return
		}
		release := make(chan struct{})
		select {
		case requests <- wakeProcessRequest{input: body, release: release}:
		case <-ctx.Done():
			return
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		messageID := fmt.Sprintf("msg_claude_fixture_%d", n)
		emit := func(kind string, frame map[string]any) {
			frame["type"] = kind
			b, _ := json.Marshal(frame)
			fmt.Fprintf(w, "event: %s\ndata: %s\n\n", kind, b)
		}
		emit("message_start", map[string]any{"message": map[string]any{"id": messageID, "type": "message", "role": "assistant", "model": claudeFixtureModel,
			"content": []any{}, "stop_reason": nil, "stop_sequence": nil, "usage": map[string]any{"input_tokens": 2, "output_tokens": 0}}})
		w.(http.Flusher).Flush()
		select {
		case <-release:
		case <-ctx.Done():
			return
		case <-r.Context().Done():
			return
		}
		emit("content_block_start", map[string]any{"index": 0, "content_block": map[string]any{"type": "text", "text": ""}})
		emit("content_block_delta", map[string]any{"index": 0, "delta": map[string]any{"type": "text_delta", "text": cases[n-1].reply}})
		emit("content_block_stop", map[string]any{"index": 0})
		emit("message_delta", map[string]any{"delta": map[string]any{"stop_reason": "end_turn", "stop_sequence": nil}, "usage": map[string]any{"output_tokens": 4}})
		emit("message_stop", map[string]any{})
	}))
	defer provider.Close()
	state := t.TempDir()
	engine := newClaudeNativeFixture(t, ctx, prefix, provider.URL, state)
	defer engine.close()

	// Observe real Gateway registration before any claim or API request.
	const room = "claude-registration-fixture"
	gw, _, sender, token, binding := wakeProcessGateway(t, room)
	sendFixtureMentions(t, ctx, gw, room, sender, cases)
	client, err := wakerunner.NewClient(gw.Client(), gw.URL, room, "target", token, "claude-fixture-registration", binding)
	if err != nil {
		t.Fatal(err)
	}
	needle := wakerunner.Runner{Client: client, Runtime: engine, Journal: filepath.Join(t.TempDir(), "register-no-journal.json")}
	if err := needle.Register(ctx); err != nil {
		t.Fatalf("register certified Claude adapter: %v", err)
	}
	for _, c := range cases {
		receipt := wakeProcessReceipt(t, gw, room, sender, c.eventID)
		if receipt.State != "queued" || receipt.Delivery != "ready" || receipt.Attempt != 0 || receipt.TurnID != "" {
			t.Fatalf("Claude registration claimed or dispatched work: %+v", receipt)
		}
	}
	if accepted.Load() != 0 || rejected.Load() != 0 {
		t.Fatal("registration sent a provider request")
	}

	wakes, turns := exerciseWakeTurns(t, ctx, "claude-delivery-fixture", cases, engine, 12*time.Second, nil,
		func(ctx context.Context, c wakeProcessCase, _ string, result <-chan error) (chan struct{}, error) {
			select {
			case req := <-requests:
				if req.input != "GooseCab message:\n"+c.text {
					return nil, errors.New("wrong provider prompt")
				}
				return req.release, nil
			case err := <-result:
				return nil, fmt.Errorf("runtime left before model start: %w", err)
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		})
	engine.close()

	// Read the prior durable terminal receipts after the native child exited.
	// This checks local recovery, not transcript continuation in a new process.
	recovered := newClaudeNativeFixture(t, ctx, prefix, provider.URL, state)
	defer recovered.close()
	if err := recovered.Ready(ctx); err != nil {
		t.Fatalf("restart Claude fixture: %v", err)
	}
	for i, key := range wakes {
		turn, reply, err := recovered.Recover(ctx, key, turns[i])
		if err != nil || turn != turns[i] || reply != cases[i].reply {
			t.Fatalf("restart recovery failed: %s %s %v", turn, reply, err)
		}
		if _, _, err := recovered.Recover(ctx, key, "wrong"); !errors.Is(err, wakerunner.ErrRuntimeLost) {
			t.Fatal("wrong turn became a recovery")
		}
		if _, err := recovered.Start(ctx, key, cases[i].text, func(string) error { return nil }); !errors.Is(err, wakerunner.ErrRuntimeLost) {
			t.Fatal("duplicate start was accepted")
		}
	}
	file, input := recovered.receipt("interrupted-original")
	if err := wakerunner.WritePrivate(file, claudeFixtureReceipt{Key: "interrupted-original",
		claudeFixtureFrame: claudeFixtureFrame{Kind: "started", Session: claudeFixtureSession, Input: input, Turn: "msg_interrupted"}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := recovered.Recover(ctx, "interrupted-original", "msg_interrupted"); !errors.Is(err, wakerunner.ErrRuntimeLost) {
		t.Fatal("ambiguous model call was recovered")
	}
	if _, err := recovered.Start(ctx, "interrupted-original", "must not be submitted", func(string) error { return nil }); !errors.Is(err, wakerunner.ErrRuntimeLost) {
		t.Fatal("ambiguous model call was resubmitted")
	}
	if accepted.Load() != 2 || rejected.Load() != 0 {
		t.Fatalf("expected exactly two isolated model requests, accepted=%d rejected=%d", accepted.Load(), rejected.Load())
	}
	t.Log("verified same Go Runner registration, two bound native turns and replies, lost Gateway completion response, and read-only durable terminal recovery after worker exit")
}
