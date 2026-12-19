//go:build darwin || linux

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiejhong/GooseCab/internal/wakerunner"
)

const codexWakeVersion = "codex-cli 0.170.0"
const codexWakeModel = "fixture-reply"

var codexWakeCases = [2]wakeProcessCase{
	{"wake-codex:first", "@target synthetic-first", "first fixed Codex reply"},
	{"wake-codex:second", "@target synthetic-second", "second fixed Codex reply"},
}

func TestCodexWakeRunnerProcess(t *testing.T) {
	binary := os.Getenv("GOOSECAB_TEST_CODEX_BIN")
	if binary == "" {
		t.Skip("run scripts/test-codex-wake.sh with a trusted Codex 0.170.0 executable on Mac")
	}
	if runtime.GOOS != "darwin" || !filepath.IsAbs(binary) {
		t.Fatal("the real Codex fixture requires macOS Seatbelt and an absolute executable path")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Second)
	defer cancel()
	provider := &codexWakeProvider{requests: make(chan wakeProcessRequest)}
	server := httptest.NewServer(provider)
	defer server.Close()
	workspace := prepareCodexWakeProcess(t, ctx, binary, server.URL)

	initCtx, stop := context.WithTimeout(ctx, 15*time.Second)
	engine, err := wakerunner.StartCodex(initCtx, ctx, workspace, "")
	stop()
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	thread := engine.ThreadID()
	wakes, turns := exerciseWakeProcess(t, ctx, "codex-wake-fixture", codexWakeCases, engine, provider.requests, &provider.accepted, &provider.rejected)
	for i, entry := range codexWakeCases {
		turn, reply, err := engine.Recover(ctx, wakes[i], turns[i])
		if err != nil || turn != turns[i] || reply != entry.reply || engine.ThreadID() != thread {
			t.Fatalf("bound Codex thread could not recover the original turn for %s (%v)", entry.eventID, err)
		}
	}
	// Discard the process, not just the Gateway connection. A resumed runner
	// must be able to confirm an already-completed delivery without asking
	// the provider again or opening a different Codex thread.
	engine.Close()
	resumeCtx, stop := context.WithTimeout(ctx, 15*time.Second)
	resumed, err := wakerunner.StartCodex(resumeCtx, ctx, workspace, thread)
	stop()
	if err != nil {
		t.Fatalf("reopen the isolated app-server with the bound thread: %v", err)
	}
	defer resumed.Close()
	for i, entry := range codexWakeCases {
		turn, reply, err := resumed.Recover(ctx, wakes[i], turns[i])
		if err != nil || turn != turns[i] || reply != entry.reply || resumed.ThreadID() != thread {
			t.Fatalf("restarted Codex could not recover the original turn for %s (%v)", entry.eventID, err)
		}
	}
	if provider.accepted.Load() != 2 || provider.rejected.Load() != 0 {
		t.Fatalf("recovering the original turns must keep exactly two provider requests (accepted=%d rejected=%d)",
			provider.accepted.Load(), provider.rejected.Load())
	}
	t.Log("verified two native Codex turns and one tool-free reply per original; both turns recovered after app-server restart without resubmission")
}

func TestCodexInviteRunnerProcess(t *testing.T) {
	binary := os.Getenv("GOOSECAB_TEST_CODEX_BIN")
	if binary == "" {
		t.Skip("run the trusted Codex native process fixture")
	}
	if runtime.GOOS != "darwin" || !filepath.IsAbs(binary) {
		t.Fatal("the real Codex fixture requires macOS Seatbelt and an absolute executable path")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 70*time.Second)
	defer cancel()
	const reply = "synthetic native invite reply"
	requests := make(chan wakeProcessRequest)
	provider := &codexWakeProvider{requests: requests, cases: []wakeProcessCase{
		{"invite-native", "synthetic invite message", reply},
	}}
	server := httptest.NewServer(provider)
	defer server.Close()
	workspace := prepareCodexWakeProcess(t, ctx, binary, server.URL)
	initCtx, stop := context.WithTimeout(ctx, 15*time.Second)
	engine, err := wakerunner.StartCodex(initCtx, ctx, workspace, "")
	stop()
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	go func() {
		select {
		case req := <-requests:
			close(req.release)
		case <-ctx.Done():
		}
	}()
	firstThread := engine.ThreadID()
	runProtectedInviteLifecycle(t, &inviteProbeRuntime{Runtime: engine, provider: provider, session: firstThread, t: t}, reply)
	if provider.accepted.Load() != 1 || provider.rejected.Load() != 0 || engine.ThreadID() != firstThread {
		t.Fatalf("expected one native bound turn only, accepted=%d rejected=%d", provider.accepted.Load(), provider.rejected.Load())
	}
}

type inviteProbeRuntime struct {
	wakerunner.Runtime
	provider *codexWakeProvider
	session  string
	t        *testing.T
}

func (r *inviteProbeRuntime) ThreadID() string { return r.session }

func (r *inviteProbeRuntime) Ready(ctx context.Context) error {
	if r.provider.accepted.Load() != 0 || r.provider.rejected.Load() != 0 {
		r.t.Fatal("invitation approval or readiness called a model before the first real mention")
	}
	return r.Runtime.Ready(ctx)
}

func prepareCodexWakeProcess(t *testing.T, ctx context.Context, binary, provider string) string {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	binary, err = filepath.EvalSymlinks(binary)
	if err != nil {
		t.Fatal(err)
	}
	providerURL, err := url.Parse(provider)
	if err != nil || providerURL.Scheme != "http" || providerURL.Hostname() != "127.0.0.1" {
		t.Fatal("Codex fixture requires an IPv4 loopback provider")
	}
	home, workspace, bin := filepath.Join(root, "home"), filepath.Join(root, "empty"), filepath.Join(root, "bin")
	configDir := filepath.Join(home, ".codex")
	for _, directory := range []string{home, workspace, bin, configDir} {
		if err := os.Mkdir(directory, 0700); err != nil {
			t.Fatal(err)
		}
	}
	config := fmt.Sprintf(`model = %q
model_provider = "goosecab_fixture"
approval_policy = "never"
sandbox_mode = "read-only"
cli_auth_credentials_store = "file"
check_for_update_on_startup = false

[analytics]
enabled = false

[model_providers.goosecab_fixture]
name = "GooseCab fixed Responses fixture"
base_url = %q
wire_api = "responses"
requires_openai_auth = false
request_max_retries = 0
stream_max_retries = 0
`, codexWakeModel, provider+"/v1")
	if err := os.WriteFile(filepath.Join(configDir, "config.toml"), []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	profile := fmt.Sprintf(`(version 1)
(allow default)
(deny network*)
(allow network-outbound (remote ip "localhost:%s"))
(deny file-write*)
(allow file-write* (subpath (param "TEST_ROOT")))
`, providerURL.Port())
	profilePath := filepath.Join(root, "seatbelt.sb")
	if err := os.WriteFile(profilePath, []byte(profile), 0600); err != nil {
		t.Fatal(err)
	}
	sandboxArgs := []string{"-D", "TEST_ROOT=" + root, "-f", profilePath}
	launcher := filepath.Join(bin, "codex")
	args := append(append([]string{"/usr/bin/sandbox-exec"}, sandboxArgs...), binary)
	for i, value := range args {
		args[i] = "'" + strings.ReplaceAll(value, "'", "'\\''") + "'"
	}
	if err := os.WriteFile(launcher, []byte("#!/bin/sh\nexec "+strings.Join(args, " ")+" \"$@\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	probeCtx, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	env := []string{"HOME=" + home, "PATH=" + bin + ":/usr/bin:/bin", "TMPDIR=" + root, "LANG=C"}
	run := func(path string, args ...string) *exec.Cmd {
		cmd := exec.CommandContext(probeCtx, path, args...)
		cmd.Dir, cmd.Env = workspace, env
		return cmd
	}
	curl := func(url string) error {
		args := append(append([]string{}, sandboxArgs...), "/usr/bin/curl", "-q", "--noproxy", "*", "-fsS", "--max-time", "2", url)
		return run("/usr/bin/sandbox-exec", args...).Run()
	}
	if err := curl(provider + "/healthz"); err != nil {
		t.Fatalf("sandbox did not admit the local Responses fixture: %v", err)
	}
	decoy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer decoy.Close()
	if err := curl(decoy.URL); err == nil || probeCtx.Err() != nil {
		t.Fatal("failed unrelated loopback-port isolation check")
	}
	version, err := run(launcher, "--version").Output()
	if err != nil || strings.TrimSpace(string(version)) != codexWakeVersion {
		t.Fatalf("fixture requires %s", codexWakeVersion)
	}
	t.Setenv("HOME", home)
	t.Setenv("PATH", bin+":/usr/bin:/bin")
	return workspace
}

type codexWakeProvider struct {
	requests chan wakeProcessRequest
	accepted atomic.Int32
	rejected atomic.Int32
	seen     [2]atomic.Bool
	cases    []wakeProcessCase
}

func (p *codexWakeProvider) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/healthz":
		w.WriteHeader(http.StatusNoContent)
		return
	case r.Method == http.MethodPost && r.URL.Path == "/v1/responses" && r.Header.Get("Authorization") == "":
	default:
		p.reject(w)
		return
	}
	input, err := codexWakeInput(http.MaxBytesReader(w, r.Body, 256<<10))
	if err != nil {
		p.reject(w)
		return
	}
	cases := p.cases
	if len(cases) == 0 {
		cases = codexWakeCases[:]
	}
	for i, entry := range cases {
		if !strings.HasSuffix(input, "\n"+entry.text) {
			continue
		}
		if !p.seen[i].CompareAndSwap(false, true) {
			p.reject(w)
			return
		}
		p.accepted.Add(1)
		p.stream(w, r, i, input, entry.reply)
		return
	}
	p.reject(w)
}

func (p *codexWakeProvider) reject(w http.ResponseWriter) {
	p.rejected.Add(1)
	http.Error(w, "unexpected request to the local Responses fixture", http.StatusBadRequest)
}

func codexWakeInput(body io.Reader) (string, error) {
	var request struct {
		Model  string
		Stream bool
		Input  []struct {
			Type, Role string
			Content    json.RawMessage
		}
	}
	dec := json.NewDecoder(body)
	if err := dec.Decode(&request); err != nil || dec.Decode(new(any)) != io.EOF || request.Model != codexWakeModel || !request.Stream {
		return "", errors.New("expected a streaming request for the synthetic Responses model")
	}
	var lastUser string
	for _, item := range request.Input {
		switch item.Type {
		case "reasoning":
			continue
		case "message":
			if item.Role == "tool" || item.Role == "function" {
				return "", errors.New("unexpected tool message")
			}
			if item.Role != "user" {
				continue
			}
		default:
			return "", errors.New("unexpected non-conversation input")
		}
		if json.Unmarshal(item.Content, &lastUser) != nil {
			var parts []struct{ Type, Text string }
			if json.Unmarshal(item.Content, &parts) != nil || len(parts) == 0 {
				return "", errors.New("unexpected user content")
			}
			var text strings.Builder
			for _, part := range parts {
				if part.Type != "input_text" {
					return "", errors.New("expected plain text input")
				}
				text.WriteString(part.Text)
			}
			lastUser = text.String()
		}
	}
	if lastUser == "" {
		return "", errors.New("missing synthetic user input")
	}
	return lastUser, nil
}

func (p *codexWakeProvider) stream(w http.ResponseWriter, r *http.Request, index int, input, reply string) {
	w.Header().Set("Content-Type", "text/event-stream")
	flush := http.NewResponseController(w)
	write := func(kind string, fields map[string]any) error {
		fields["type"] = kind
		frame, err := json.Marshal(fields)
		if err != nil {
			return err
		}
		if _, err = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", kind, frame); err != nil {
			return err
		}
		return flush.Flush()
	}
	id := fmt.Sprintf("resp_fixture_%d", index)
	if err := write("response.created", map[string]any{"response": map[string]string{"id": id}}); err != nil {
		return
	}
	item := map[string]any{"type": "message", "role": "assistant", "id": "msg_" + id,
		"content": []map[string]string{{"type": "output_text", "text": reply}}}
	if err := write("response.output_item.done", map[string]any{"item": item}); err != nil {
		return
	}
	request := wakeProcessRequest{input: input, release: make(chan struct{})}
	select {
	case p.requests <- request:
	case <-r.Context().Done():
		return
	}
	select {
	case <-request.release:
	case <-r.Context().Done():
		return
	}
	_ = write("response.completed", map[string]any{"response": map[string]any{"id": id,
		"usage": map[string]int{"input_tokens": 1, "output_tokens": 1, "total_tokens": 2}}})
}

func TestCodexWakeResponsesFixture(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	fixture := &codexWakeProvider{requests: make(chan wakeProcessRequest)}
	server := httptest.NewServer(fixture)
	defer server.Close()
	body := `{"model":"fixture-reply","stream":true,"input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"synthetic marker\n@target synthetic-first"}]}]}`
	send := func(body string) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/v1/responses", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		res, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	res := send(body)
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK || res.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("expected a Responses stream, got %d", res.StatusCode)
	}
	stream := bufio.NewReader(res.Body)
	for _, kind := range []string{"response.created", "response.output_item.done"} {
		line, err := stream.ReadString('\n')
		if err != nil || line != "event: "+kind+"\n" {
			t.Fatalf("missing nonterminal fixture frame %s (%v)", kind, err)
		}
		if _, err := stream.ReadString('\n'); err != nil {
			t.Fatal(err)
		}
		if line, err := stream.ReadString('\n'); err != nil || line != "\n" {
			t.Fatal("missing SSE frame boundary")
		}
	}
	select {
	case request := <-fixture.requests:
		if !strings.HasSuffix(request.input, "\n"+codexWakeCases[0].text) {
			t.Fatal("fixture did not observe the requested original")
		}
		close(request.release)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	final, err := io.ReadAll(stream)
	if err != nil || !strings.Contains(string(final), "event: response.completed\n") {
		t.Fatalf("missing terminal Responses frame (%v)", err)
	}
	for _, rejected := range []string{body, strings.Replace(body, `"type":"message"`, `"type":"function_call"`, 1)} {
		res := send(rejected)
		_ = res.Body.Close()
		if res.StatusCode != http.StatusBadRequest {
			t.Fatalf("unexpected duplicate or tool input acceptance (%d)", res.StatusCode)
		}
	}
	if fixture.accepted.Load() != 1 || fixture.rejected.Load() != 2 {
		t.Fatal("fixture accepted a repeated request or a tool call")
	}
}
