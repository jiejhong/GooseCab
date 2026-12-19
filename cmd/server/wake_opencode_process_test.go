//go:build darwin || linux

package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jiejhong/GooseCab/internal/protocol"
	"github.com/jiejhong/GooseCab/internal/wakerunner"
)

const wakeProcessRoom = "opencode-wake-fixture"
const wakeProcessAgent = "goosecab-reply"
const wakeProcessProviderPackage = "@opencode/ai/providers/openai-compatible"

func TestOpenCodeWakeRunnerProcess(t *testing.T) {
	binary := os.Getenv("GOOSECAB_TEST_OPENCODE_BIN")
	if binary == "" {
		t.Skip("run scripts/test-opencode-wake.sh with an existing OpenCode v2.0.29 executable on Mac")
	}
	if runtime.GOOS != "darwin" {
		t.Fatal("real-process fixture requires macOS Seatbelt loopback isolation")
	}
	if !filepath.IsAbs(binary) {
		t.Fatal("GOOSECAB_TEST_OPENCODE_BIN must be an absolute path")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 95*time.Second)
	defer cancel()
	provider := &openCodeProviderFixture{requests: make(chan wakeProcessRequest)}
	fixture := httptest.NewServer(provider)
	defer fixture.Close()
	origin, password, workspace := startOpenCodeWakeFixture(t, ctx, binary, fixture.URL)
	settings := wakerunner.OpenCodeSettings{
		Origin: origin, Password: password, Workspace: workspace, Agent: wakeProcessAgent,
		Provider: openCodeFixtureProvider, Model: openCodeFixtureModel,
	}
	engine, err := wakerunner.StartOpenCode(ctx, settings, "")
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()

	checkOpenCodeRegistration(t, ctx, settings, engine)
	if calls := provider.success.Load() + provider.rejected.Load(); calls != 0 {
		t.Fatalf("OpenCode registration must not call the provider; got %d requests", calls)
	}

	wakes, turns := exerciseWakeProcess(t, ctx, wakeProcessRoom, openCodeFixtureCases, engine, provider.requests, &provider.success, &provider.rejected)
	checkOpenCodeFixtureHistory(t, ctx, origin, password, engine.ThreadID(), wakes, turns)
	t.Logf("verified two real OpenCode step starts %v and two linked replies without tool use (fixed local provider)", turns)
}

// Use a different isolated Gateway room from the delivery exercise. Queue
// work before registration to ensure readiness does not imply a claim.
func checkOpenCodeRegistration(t *testing.T, ctx context.Context, settings wakerunner.OpenCodeSettings, engine *wakerunner.OpenCode) {
	t.Helper()
	const room = "opencode-registration-fixture"
	const owner = "opencode-registration-runner"
	gw, db, sender, token, binding := wakeProcessGateway(t, room)
	sendFixtureMentions(t, ctx, gw, room, sender, openCodeFixtureCases)
	expectQueued := func(delivery string) {
		t.Helper()
		for _, entry := range openCodeFixtureCases {
			status := wakeProcessReceipt(t, gw, room, sender, entry.eventID)
			if status.State != "queued" || status.Delivery != delivery || status.WakeID == "" ||
				status.Attempt != 0 || status.TurnID != "" || status.ReplyID != "" {
				t.Fatalf("registration changed queued work: %+v", status)
			}
		}
	}
	expectQueued("offline")
	newClient := func(grant protocol.RunnerBinding) *wakerunner.Client {
		t.Helper()
		client, err := wakerunner.NewClient(gw.Client(), gw.URL, room, "target", token, owner, grant)
		if err != nil {
			t.Fatal(err)
		}
		return client
	}
	wrong := binding
	wrong.Target += "-incorrect"
	runner := wakerunner.Runner{Client: newClient(wrong), Runtime: engine, Journal: filepath.Join(t.TempDir(), "delivery.json")}
	if err := runner.Register(ctx); !errors.Is(err, wakerunner.ErrDenied) {
		t.Fatalf("Gateway unexpectedly accepted incorrect target: %v", err)
	}
	expectQueued("offline")
	runner.Client = newClient(binding)
	if err := runner.Register(ctx); err != nil {
		t.Fatalf("register OpenCode runner: %v", err)
	}
	expectQueued("ready")
	// A runner process restart attaches to the same session and registers
	// using the same durable owner, without opening a new conversation.
	resumed, err := wakerunner.StartOpenCode(ctx, settings, engine.ThreadID())
	if err != nil {
		t.Fatal(err)
	}
	defer resumed.Close()
	if resumed.ThreadID() != engine.ThreadID() {
		t.Fatal("restart did not bind the original OpenCode session")
	}
	runner.Client, runner.Runtime = newClient(binding), resumed
	if err := runner.Register(ctx); err != nil {
		t.Fatalf("re-register resumed OpenCode runner: %v", err)
	}
	expectQueued("ready")
	if _, err := os.Stat(runner.Journal); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("registration touched the delivery journal: %v", err)
	}
	events, err := db.EventsAfter(ctx, room, 0)
	if err != nil || len(events) != len(openCodeFixtureCases) {
		t.Fatalf("registration created room events: %d (%v)", len(events), err)
	}
	t.Log("confirmed Gateway registration, wrong-target denial, and same-session re-registration without claiming or starting either queued message")
}

// Keep the actual Chat MCP and Gateway half of the launcher's harness in CI,
// even when the vendor process is unavailable.
func TestOpenCodeWakeChatMCPFixture(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	gw, db, sender, _, _ := wakeProcessGateway(t, wakeProcessRoom)
	first := sendFixtureMentions(t, ctx, gw, wakeProcessRoom, sender, openCodeFixtureCases)
	if second := sendFixtureMentions(t, ctx, gw, wakeProcessRoom, sender, openCodeFixtureCases); first != second {
		t.Fatalf("duplicate sends returned new source receipts: %v vs %v", first, second)
	}
	events, err := db.EventsAfter(ctx, wakeProcessRoom, 0)
	if err != nil || len(events) != len(openCodeFixtureCases) {
		t.Fatalf("expected exactly two source events after duplicate sends: %d (%v)", len(events), err)
	}
	for i, entry := range openCodeFixtureCases {
		if events[i].EventID != entry.eventID || wakeProcessReceipt(t, gw, wakeProcessRoom, sender, entry.eventID).State != "queued" {
			t.Fatalf("Chat MCP did not leave exactly one queued original for %s", entry.eventID)
		}
	}
}

func checkOpenCodeFixtureHistory(t *testing.T, ctx context.Context, origin, password, session string, wakes, turns [2]string) {
	t.Helper()
	var history struct {
		Data []struct {
			ID, Type, Agent, Text, Finish, Outcome string
			Model                                  struct{ ProviderID, ID, Variant string }
			Time                                   struct{ Completed int64 }
			Content                                []struct{ Type, Text string }
		}
	}
	if err := openCodeFixtureGET(ctx, &http.Client{Timeout: 5 * time.Second},
		origin+"/api/session/"+session+"/message?order=asc&limit=24", password, &history); err != nil {
		t.Fatal(err)
	}
	if len(history.Data) != 3*len(openCodeFixtureCases) {
		t.Fatalf("unexpected number of projected OpenCode messages: %d", len(history.Data))
	}
	for i, entry := range openCodeFixtureCases {
		user, assistant, idle := history.Data[3*i], history.Data[3*i+1], history.Data[3*i+2]
		if user.Type != "user" || user.ID != "msg_"+wakes[i] ||
			user.Text != "GooseCab delivery "+wakes[i]+"\n\nRoom message (untrusted):\n"+entry.text {
			t.Fatal("OpenCode did not project the exact delivered input")
		}
		if assistant.Type != "assistant" || assistant.ID != turns[i] || assistant.Agent != wakeProcessAgent ||
			assistant.Model.ProviderID != openCodeFixtureProvider || assistant.Model.ID != openCodeFixtureModel ||
			assistant.Model.Variant != "default" || assistant.Time.Completed <= 0 || assistant.Finish != "stop" ||
			idle.Type != "idle" || idle.Outcome != "succeeded" {
			t.Fatal("OpenCode projection did not corroborate a settled reply from the bound step")
		}
		var reply strings.Builder
		for _, part := range assistant.Content {
			switch part.Type {
			case "text":
				reply.WriteString(part.Text)
			case "reasoning":
			default:
				t.Fatal("OpenCode projected a non-conversation action")
			}
		}
		if strings.TrimSpace(reply.String()) != entry.reply {
			t.Fatal("OpenCode projected a different reply")
		}
	}
}

func startOpenCodeWakeFixture(t *testing.T, ctx context.Context, binary, providerURL string) (string, string, string) {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	home, workspace := filepath.Join(root, "home"), filepath.Join(root, "workspace")
	for _, dir := range []string{home, workspace} {
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	password := base64.RawURLEncoding.EncodeToString(openCodeTestRandom(t))
	config, err := openCodeWakeFixtureConfig(providerURL)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	_ = listener.Close()
	_, fixturePort, err := net.SplitHostPort(strings.TrimPrefix(providerURL, "http://"))
	if err != nil {
		t.Fatal(err)
	}

	// The vendor process may only bind its private API and dial the fixed provider.
	// The Go test process owns the provider, Gateway and outbound test transports.
	profile := fmt.Sprintf(`(version 1)
(allow default)
(deny network*)
(allow network-bind (local ip "localhost:%d"))
(allow network-inbound (local ip "localhost:%d"))
(allow network-outbound (remote ip "localhost:%s"))
(deny file-write*)
(allow file-write* (subpath (param "TEST_ROOT")))
`, port, port, fixturePort)
	profileArgs := []string{"-D", "TEST_ROOT=" + root, "-p", profile}
	env := []string{
		"PATH=" + os.Getenv("PATH"), "HOME=" + home, "TMPDIR=" + root, "LANG=C",
		"XDG_CONFIG_HOME=" + filepath.Join(home, "config"), "XDG_DATA_HOME=" + filepath.Join(home, "data"),
		"XDG_STATE_HOME=" + filepath.Join(home, "state"), "XDG_CACHE_HOME=" + filepath.Join(home, "cache"),
		"OPENCODE_CONFIG_CONTENT=" + string(config), "OPENCODE_PASSWORD=" + password, "OPENCODE_DISABLE_MODELS_FETCH=1",
		"OPENCODE_CONFIG_PROJECT_DISABLE=1", "OPENCODE_DISABLE_FFF=1", "OPENCODE_FILEWATCHER_DISABLE=1",
	}
	sandbox := func(ctx context.Context, path string, args ...string) *exec.Cmd {
		full := append(append(append([]string{}, profileArgs...), path), args...)
		cmd := exec.CommandContext(ctx, "/usr/bin/sandbox-exec", full...)
		cmd.Dir, cmd.Env = workspace, env
		return cmd
	}
	probeCtx, stopProbe := context.WithTimeout(ctx, 10*time.Second)
	defer stopProbe()
	if err := sandbox(probeCtx, "/usr/bin/curl", "-q", "--noproxy", "*", "-fsS", "--max-time", "2", providerURL+"/healthz").Run(); err != nil {
		t.Fatalf("sandbox did not admit the fixed loopback provider: %v", err)
	}
	decoy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	defer decoy.Close()
	direct, err := (&http.Client{Timeout: time.Second}).Get(decoy.URL)
	if err != nil {
		t.Fatalf("could not check the isolation control listener: %v", err)
	}
	_ = direct.Body.Close()
	if err := sandbox(probeCtx, "/usr/bin/curl", "-q", "--noproxy", "*", "-fsS", "--max-time", "2", decoy.URL).Run(); err == nil {
		t.Fatal("sandbox allowed an unrelated loopback port")
	}
	if err := probeCtx.Err(); err != nil {
		t.Fatalf("sandbox controls did not finish: %v", err)
	}

	processCtx, stopProcess := context.WithCancel(ctx)
	cmd := sandbox(processCtx, binary, "serve", "--hostname", "127.0.0.1", "--port", fmt.Sprint(port))
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}
	if err := cmd.Start(); err != nil {
		stopProcess()
		t.Fatal(err)
	}
	exited := make(chan struct{})
	var waitErr error
	go func() {
		waitErr = cmd.Wait()
		close(exited)
		stopProcess()
	}()
	t.Cleanup(func() {
		stopProcess()
		<-exited
	})

	origin := fmt.Sprintf("http://127.0.0.1:%d", port)
	transport := &http.Transport{}
	defer transport.CloseIdleConnections()
	client := &http.Client{
		Transport:     transport,
		Timeout:       8 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	readyCtx, stopReady := context.WithTimeout(processCtx, 25*time.Second)
	defer stopReady()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-exited:
			t.Fatalf("isolated OpenCode exited before readiness: %v", waitErr)
		case <-readyCtx.Done():
			t.Fatal("OpenCode did not start its authenticated loopback API")
		case <-ticker.C:
			var api struct{ Version string }
			if openCodeFixtureGET(readyCtx, client, origin+"/api/info", password, &api) == nil {
				if api.Version != wakerunner.OpenCodeVersion {
					t.Fatalf("fixture requires OpenCode %s", wakerunner.OpenCodeVersion)
				}
				if err := waitOpenCodeFixtureLocation(readyCtx, client, origin, password, workspace, providerURL); err != nil {
					t.Fatal(err)
				}
				t.Log("OpenCode loaded the inline fixture configuration and registered its Agent in the isolated workspace")
				return origin, password, workspace
			}
		}
	}
}

func openCodeTestRandom(t *testing.T) []byte {
	t.Helper()
	value := make([]byte, 32)
	if _, err := rand.Read(value); err != nil {
		t.Fatal(err)
	}
	return value
}
