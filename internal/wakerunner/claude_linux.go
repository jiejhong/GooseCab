//go:build linux

package wakerunner

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
)

type ClaudeSettings struct {
	Workspace, State, Model, SDKPrefix, BridgeScript, APIKey string
}

type claudeFrame struct {
	Kind    string `json:"kind"`
	Session string `json:"session"`
	Input   string `json:"input"`
	Turn    string `json:"turn"`
	Reply   string `json:"reply"`
}

type claudeReceipt struct {
	Key   string
	Model string
	claudeFrame
}

type Claude struct {
	session   string
	model     string
	state     string
	process   *exec.Cmd
	stdin     io.WriteCloser
	frames    <-chan []byte
	dead      chan struct{}
	done      chan struct{}
	closeOnce sync.Once
	proxy     *http.Server
	socketDir string
	egress    *claudeEgress
	// Calls are serial under the exclusive runner state directory lock.
	armed bool
}

var claudeModelPattern = regexp.MustCompile(`^claude-[a-z0-9.-]{1,100}$`)
var claudeTurnPattern = regexp.MustCompile(`^msg_[a-zA-Z0-9_-]{1,128}$`)

// StartClaude requires an isolated, prepared state directory. Never falls back
// to a shared CLI, a workspace configuration, or an unsandboxed subprocess.
func StartClaude(ctx, lifetime context.Context, settings ClaudeSettings, session string) (*Claude, error) {
	if os.Geteuid() == 0 {
		return nil, errors.New("Claude requires a dedicated non-root runner")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	return startClaude(ctx, lifetime, settings, session, transport)
}

func startClaude(ctx, lifetime context.Context, s ClaudeSettings, thread string, provider http.RoundTripper) (_ *Claude, err error) {
	if !claudeModelPattern.MatchString(s.Model) || strings.TrimSpace(s.APIKey) == "" ||
		strings.ContainsAny(s.APIKey, "\r\n") || len(s.APIKey) > 512 {
		return nil, errors.New("Claude requires a pinned model and private Anthropic API credential")
	}
	for _, p := range []string{s.Workspace, s.State, s.SDKPrefix, s.BridgeScript} {
		if !filepath.IsAbs(p) {
			return nil, errors.New("Claude paths must be absolute")
		}
	}
	if filepath.Base(s.BridgeScript) != "wake-claude-worker.mjs" {
		return nil, errors.New("incorrect Claude worker entry point")
	}
	for _, p := range []string{s.Workspace, s.State} {
		if err := claudePrivateDirectory(p); err != nil {
			return nil, err
		}
	}
	workEntries, err := os.ReadDir(s.Workspace)
	if err != nil || len(workEntries) != 0 {
		return nil, errors.New("Claude requires an empty dedicated workspace")
	}
	bridgeDir := filepath.Dir(s.BridgeScript)
	sdkModules := filepath.Join(s.SDKPrefix, "node_modules")
	for _, p := range []string{"/usr/bin/bwrap", "/usr/bin/node", s.BridgeScript,
		filepath.Join(bridgeDir, "wake-claude-reply.mjs"), filepath.Join(bridgeDir, "wake-runtime-preflight.mjs"),
		filepath.Join(sdkModules, "@anthropic-ai/claude-agent-sdk/package.json")} {
		if st, e := os.Stat(p); e != nil || !st.Mode().IsRegular() {
			return nil, fmt.Errorf("Claude required dependency missing: %s", filepath.Base(p))
		}
	}
	state := filepath.Join(s.State, "claude")
	home := filepath.Join(state, "home")
	receipts := filepath.Join(state, "receipts")
	for _, p := range []string{state, home, receipts} {
		if e := os.Mkdir(p, 0700); e != nil && !errors.Is(e, os.ErrExist) {
			return nil, e
		}
		if e := claudePrivateDirectory(p); e != nil {
			return nil, e
		}
	}
	bindPath := filepath.Join(state, "binding.json")
	var bind struct{ Session, Model string }
	raw, e := os.ReadFile(bindPath)
	switch {
	case e == nil:
		if json.Unmarshal(raw, &bind) != nil || bind.Model != s.Model || (thread != "" && bind.Session != thread) {
			return nil, errors.New("Claude durable session is bound to another runtime or model")
		}
		if parsed, e := uuid.Parse(bind.Session); e != nil || parsed.String() != bind.Session {
			return nil, errors.New("invalid saved Claude session")
		}
	case errors.Is(e, os.ErrNotExist):
		if thread != "" {
			return nil, errors.New("Claude durable session is missing")
		}
		bind.Session, bind.Model = uuid.NewString(), s.Model
		if e := WritePrivate(bindPath, bind); e != nil {
			return nil, e
		}
	default:
		return nil, e
	}
	mode := "new"
	if data, e := os.ReadFile(filepath.Join(state, "submitted.json")); e == nil {
		var marker map[string]string
		if json.Unmarshal(data, &marker) != nil || marker["session"] != bind.Session {
			return nil, errors.New("invalid Claude submission marker")
		}
		mode = "resume"
	} else if !errors.Is(e, os.ErrNotExist) {
		return nil, e
	}
	socketDir, e := os.MkdirTemp("/tmp", "gc-claude-")
	if e != nil {
		return nil, e
	}
	r := &Claude{session: bind.Session, model: s.Model, state: state, socketDir: socketDir, dead: make(chan struct{}), done: make(chan struct{})}
	defer func() {
		if err != nil {
			r.Close()
		}
	}()
	relaySocket := filepath.Join(socketDir, "provider.sock")
	listener, e := net.Listen("unix", relaySocket)
	if e != nil {
		return nil, e
	}
	if e = os.Chmod(relaySocket, 0600); e != nil {
		_ = listener.Close()
		return nil, e
	}
	r.egress = &claudeEgress{key: s.APIKey, model: s.Model, outbound: &http.Client{
		Transport: provider, Timeout: 170 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
	r.proxy = &http.Server{Handler: r.egress, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = r.proxy.Serve(listener) }()
	args := []string{"--unshare-all", "--die-with-parent", "--new-session", "--cap-drop", "ALL",
		"--clearenv", "--proc", "/proc", "--dev", "/dev", "--tmpfs", "/tmp",
		"--ro-bind", "/usr/bin", "/usr/bin", "--ro-bind", "/usr/lib", "/usr/lib",
		"--ro-bind-try", "/usr/share/nodejs", "/usr/share/nodejs",
		"--ro-bind-try", "/lib", "/lib", "--ro-bind-try", "/lib64", "/lib64", "--ro-bind-try", "/bin", "/bin",
		"--ro-bind", s.BridgeScript, "/wake/wake-claude-worker.mjs",
		"--ro-bind", filepath.Join(bridgeDir, "wake-claude-reply.mjs"), "/wake/wake-claude-reply.mjs",
		"--ro-bind", filepath.Join(bridgeDir, "wake-runtime-preflight.mjs"), "/wake/wake-runtime-preflight.mjs",
		"--ro-bind", sdkModules, "/sdk/node_modules",
		"--ro-bind", s.Workspace, "/workspace", "--bind", home, "/home/wake", "--ro-bind", socketDir, "/relay",
		"--setenv", "HOME", "/home/wake", "--setenv", "CLAUDE_CONFIG_DIR", "/home/wake/.claude",
		"--setenv", "PATH", "/usr/bin:/bin", "--setenv", "TMPDIR", "/tmp",
		"--setenv", "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "1",
		"--setenv", "DISABLE_TELEMETRY", "1", "--chdir", "/workspace",
		"/usr/bin/node", "/wake/wake-claude-worker.mjs", r.session, r.model, mode,
	}
	child := exec.CommandContext(lifetime, "/usr/bin/bwrap", args...)
	child.Env = []string{"PATH=/usr/bin:/bin"}
	child.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	child.Cancel = func() error { return syscall.Kill(-child.Process.Pid, syscall.SIGKILL) }
	stdin, e := child.StdinPipe()
	if e != nil {
		return nil, e
	}
	stdout, e := child.StdoutPipe()
	if e != nil {
		_ = stdin.Close()
		return nil, e
	}
	child.Stderr = io.Discard
	if e = child.Start(); e != nil {
		_ = stdin.Close()
		return nil, e
	}
	r.process, r.stdin = child, stdin
	frames := make(chan []byte)
	r.frames = frames
	go func() {
		defer close(frames)
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 8<<10), 128<<10)
		for scanner.Scan() {
			select {
			case frames <- append([]byte(nil), scanner.Bytes()...):
			case <-r.done:
				return
			case <-lifetime.Done():
				return
			}
		}
	}()
	go func() { _ = child.Wait(); close(r.dead) }()
	if e = r.Ready(ctx); e != nil {
		return nil, errors.New("Claude could not attest the pinned reply-only runtime in the Linux sandbox")
	}
	return r, nil
}

func claudePrivateDirectory(p string) error {
	st, err := os.Lstat(p)
	if err != nil || !st.IsDir() || st.Mode().Perm() != 0700 {
		return errors.New("Claude workspace and state require pre-existing private directories")
	}
	owner, ok := st.Sys().(*syscall.Stat_t)
	if !ok || int(owner.Uid) != os.Geteuid() {
		return errors.New("Claude directories must belong to the runner")
	}
	return nil
}

func (r *Claude) ThreadID() string { return r.session }

func (r *Claude) Close() {
	r.closeOnce.Do(func() {
		close(r.done)
		if r.process != nil {
			_ = r.stdin.Close()
			select {
			case <-r.dead:
			case <-time.After(time.Second):
				_ = syscall.Kill(-r.process.Process.Pid, syscall.SIGKILL)
				<-r.dead
			}
		}
		if r.proxy != nil {
			_ = r.proxy.Close()
		}
		if r.socketDir != "" {
			_ = os.RemoveAll(r.socketDir)
		}
	})
}

func (r *Claude) transmit(ctx context.Context, op, input, body string) error {
	if pipe, ok := r.stdin.(*os.File); ok {
		deadline := time.Now().Add(10 * time.Second)
		if limit, ok := ctx.Deadline(); ok && limit.Before(deadline) {
			deadline = limit
		}
		if err := pipe.SetWriteDeadline(deadline); err != nil {
			return err
		}
	}
	return json.NewEncoder(r.stdin).Encode(map[string]string{"op": op, "session": r.session, "input": input, "body": body})
}

func (r *Claude) receive(ctx context.Context, kind, input string) (claudeFrame, error) {
	select {
	case data, ok := <-r.frames:
		var f claudeFrame
		if !ok || json.Unmarshal(data, &f) != nil || f.Kind != kind || f.Session != r.session || f.Input != input {
			return f, ErrRuntimeLost
		}
		return f, nil
	case <-ctx.Done():
		return claudeFrame{}, ctx.Err()
	}
}

func (r *Claude) Ready(ctx context.Context) error {
	r.armed = false
	if err := r.transmit(ctx, "ready", "", ""); err != nil {
		return ErrRuntimeLost
	}
	if _, err := r.receive(ctx, "ready", ""); err != nil {
		return err
	}
	r.armed = true
	return nil
}

func (r *Claude) receipt(key string) (string, string) {
	id := uuid.NewSHA1(uuid.MustParse(r.session), []byte(key)).String()
	return filepath.Join(r.state, "receipts", id+".json"), id
}

func (r *Claude) Start(ctx context.Context, key, body string, started func(string) error) (string, error) {
	if !r.armed || key == "" || strings.TrimSpace(body) == "" || len(body) > 64<<10 {
		return "", ErrTurnFailed
	}
	r.armed = false
	file, input := r.receipt(key)
	if _, err := os.Lstat(file); !errors.Is(err, os.ErrNotExist) {
		return "", ErrRuntimeLost
	}
	pending := claudeReceipt{Key: key, Model: r.model, claudeFrame: claudeFrame{Kind: "pending", Session: r.session, Input: input}}
	if err := WritePrivate(file, pending); err != nil {
		return "", err
	}
	if err := WritePrivate(filepath.Join(r.state, "submitted.json"), map[string]string{"session": r.session}); err != nil {
		return "", err
	}
	clear := r.egress.arm(ctx, "GooseCab message:\nWake input "+input+"\n"+body)
	defer clear()
	if err := r.transmit(ctx, "start", input, body); err != nil {
		return "", err
	}
	f, err := r.receive(ctx, "started", input)
	if err != nil || !claudeTurnPattern.MatchString(f.Turn) || f.Reply != "" {
		return "", ErrRuntimeLost
	}
	if err = WritePrivate(file, claudeReceipt{Key: key, Model: r.model, claudeFrame: f}); err != nil {
		return "", err
	}
	if err = started(f.Turn); err != nil {
		return "", err
	}
	done, err := r.receive(ctx, "complete", input)
	if err != nil || done.Turn != f.Turn || strings.TrimSpace(done.Reply) == "" || len(done.Reply) > 64<<10 {
		return "", ErrRuntimeLost
	}
	if err = WritePrivate(file, claudeReceipt{Key: key, Model: r.model, claudeFrame: done}); err != nil {
		return "", err
	}
	return done.Reply, nil
}

// Recovery only consults the durable exact terminal receipt. An interrupted
// or unknown model call is never submitted again.
func (r *Claude) Recover(_ context.Context, key, turn string) (string, string, error) {
	file, input := r.receipt(key)
	data, err := os.ReadFile(file)
	var f claudeReceipt
	if err != nil || json.Unmarshal(data, &f) != nil || f.Key != key || f.Model != r.model ||
		f.Kind != "complete" || f.Session != r.session || f.Input != input ||
		!claudeTurnPattern.MatchString(f.Turn) || (turn != "" && turn != f.Turn) ||
		strings.TrimSpace(f.Reply) == "" || len(f.Reply) > 64<<10 {
		return "", "", ErrRuntimeLost
	}
	return f.Turn, f.Reply, nil
}
