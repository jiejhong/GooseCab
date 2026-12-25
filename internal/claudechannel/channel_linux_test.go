//go:build linux

package claudechannel

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const testA = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
const testB = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"

var keyA = strings.Repeat("a", 64)
var keyB = strings.Repeat("b", 64)

type channelFixture struct {
	t              *testing.T
	state, session string
	in             *io.PipeWriter
	events         chan map[string]any
	done           chan error
}

func fixture(t *testing.T, state, session string) *channelFixture {
	t.Helper()
	in, writer := io.Pipe()
	rd, out := io.Pipe()
	f := &channelFixture{t: t, state: state, session: session, in: writer, events: make(chan map[string]any, 20), done: make(chan error, 1)}
	go func() { f.done <- serve(state, session, in, out, func() error { return nil }); out.Close() }()
	go func() {
		scan := bufio.NewScanner(rd)
		for scan.Scan() {
			var obj map[string]any
			if err := json.Unmarshal(scan.Bytes(), &obj); err == nil {
				f.events <- obj
			}
		}
		close(f.events)
	}()
	f.rpc(1, "initialize", map[string]any{"protocolVersion": "2025-03-26"})
	init := f.next()
	caps := init["result"].(map[string]any)["capabilities"].(map[string]any)["experimental"].(map[string]any)
	if _, ok := caps["claude/channel"]; !ok {
		t.Fatal("missing channel capability")
	}
	f.rpc(0, "notifications/initialized", nil)
	until := time.Now().Add(3 * time.Second)
	for {
		_, e := f.call("pair", "", "", "")
		if errors.Is(e, ErrPending) {
			select {
			case ev := <-f.events:
				meta := ev["params"].(map[string]any)["meta"].(map[string]any)
				if meta["session_id"] != session {
					t.Fatal("pair session mismatch")
				}
				f.rpc(2, "tools/call", map[string]any{"name": "pair", "arguments": map[string]any{"pair_key": meta["pair_key"]}})
				f.next()
				if _, err := f.call("ready", "", "", ""); err != nil {
					t.Fatal(err)
				}
				return f
			case <-time.After(30 * time.Millisecond):
			}
		} else if e != nil {
			t.Fatal(e)
		}
		if time.Now().After(until) {
			t.Fatal("pair never arrived")
		}
	}
}
func (f *channelFixture) rpc(id int, method string, params any) {
	f.t.Helper()
	v := map[string]any{"jsonrpc": "2.0", "method": method, "params": params}
	if id != 0 {
		v["id"] = id
	}
	if err := json.NewEncoder(f.in).Encode(v); err != nil {
		f.t.Fatal(err)
	}
}
func (f *channelFixture) next() map[string]any {
	f.t.Helper()
	select {
	case v := <-f.events:
		if v == nil {
			f.t.Fatal("channel closed")
		}
		return v
	case <-time.After(3 * time.Second):
		f.t.Fatal("missing MCP frame")
		return nil
	}
}
func (f *channelFixture) call(op, key, body, digest string) (*Record, error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	return Call(ctx, f.state, f.session, op, key, body, digest)
}
func (f *channelFixture) close() {
	f.in.Close()
	select {
	case err := <-f.done:
		if err != nil {
			f.t.Fatal(err)
		}
	case <-time.After(time.Second):
		f.t.Fatal("server did not close")
	}
}
func (f *channelFixture) noEvent() {
	f.t.Helper()
	select {
	case v := <-f.events:
		f.t.Fatalf("unexpected MCP frame: %v", v)
	case <-time.After(60 * time.Millisecond):
	}
}
func (f *channelFixture) toolReply(key, text string) bool {
	f.rpc(10, "tools/call", map[string]any{"name": "reply", "arguments": map[string]any{"wake_key": key, "text": text}})
	return f.next()["result"].(map[string]any)["isError"].(bool)
}
func newDir(t *testing.T) string {
	t.Helper()
	d, err := os.MkdirTemp("", "gcc-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(d) })
	return d
}
func TestTwoChannelSessionsReviewReleaseRecovery(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("production channel refuses root")
	}
	a, b := fixture(t, newDir(t), testA), fixture(t, newDir(t), testB)
	defer b.close()
	ra, err := a.call("stage", keyA, "message A", "")
	if err != nil || ra.Status != "staged" {
		t.Fatal(ra, err)
	}
	rb, err := b.call("stage", keyB, "message B", "")
	if err != nil || rb.Status != "staged" {
		t.Fatal(rb, err)
	}
	a.noEvent()
	b.noEvent()
	if _, err = a.call("stage", keyB, "other", ""); !errors.Is(err, ErrBusy) {
		t.Fatal("expected one outstanding delivery", err)
	}
	if _, err = a.call("approve", keyA, "", rb.Digest()); err == nil {
		t.Fatal("wrong digest accepted")
	}
	a.noEvent()
	if _, err = a.call("approve", keyA, "", ra.Digest()); err != nil {
		t.Fatal(err)
	}
	event := a.next()
	p := event["params"].(map[string]any)
	if p["content"] != "message A" || p["meta"].(map[string]any)["wake_key"] != keyA {
		t.Fatal(event)
	}
	b.noEvent()
	if _, err = a.call("approve", keyA, "", ra.Digest()); err == nil {
		t.Fatal("double dispatch accepted")
	}
	a.noEvent()
	if !a.toolReply(keyB, "wrong session") || !b.toolReply(keyA, "wrong session") {
		t.Fatal("cross-session reply accepted")
	}
	if a.toolReply(keyA, "candidate A") {
		t.Fatal("right reply rejected")
	}
	r, err := a.call("result", keyA, "", "")
	if err != nil || r.Reply != "" || r.Status != "replied" {
		t.Fatal("candidate leaked to runner before release", r, err)
	}
	review, err := a.call("review", "", "", "")
	if err != nil || review.Reply != "candidate A" {
		t.Fatal(review, err)
	}
	if _, err = a.call("release", keyA, "", ra.Digest()); err == nil {
		t.Fatal("stale approval digest accepted")
	}
	if _, err = a.call("release", keyA, "", review.Digest()); err != nil {
		t.Fatal(err)
	}
	r, err = a.call("result", keyA, "", "")
	if err != nil || r.Status != "released" || r.Reply != "candidate A" {
		t.Fatal(r, err)
	}
	a.close()
	a = fixture(t, a.state, testA)
	defer a.close()
	r, err = a.call("result", keyA, "", "")
	if err != nil || r.Reply != "candidate A" {
		t.Fatal("released receipt lost on restart", r, err)
	}
	a.noEvent()
	if _, err = b.call("approve", keyB, "", rb.Digest()); err != nil {
		t.Fatal(err)
	}
	event = b.next()
	if event["params"].(map[string]any)["content"] != "message B" {
		t.Fatal(event)
	}
	if b.toolReply(keyB, "candidate B") {
		t.Fatal("reply B rejected")
	}
	review, err = b.call("review", keyB, "", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = b.call("release", keyB, "", review.Digest()); err != nil {
		t.Fatal(err)
	}
	r, err = b.call("result", keyB, "", "")
	if err != nil || r.Reply != "candidate B" {
		t.Fatal(r, err)
	}
	if _, err = a.call("result", keyB, "", ""); !errors.Is(err, ErrRejected) {
		t.Fatal("cross-session result accepted", err)
	}
}
func TestDispatchedNeverResentAcrossRestart(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("production channel refuses root")
	}
	f := fixture(t, newDir(t), testA)
	r, err := f.call("stage", keyA, "once", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.call("approve", keyA, "", r.Digest()); err != nil {
		t.Fatal(err)
	}
	f.next()
	f.close()
	f = fixture(t, f.state, testA)
	defer f.close()
	r, err = f.call("stage", keyA, "once", "")
	if err != nil || r.Status != "dispatched" {
		t.Fatal(r, err)
	}
	if _, err = f.call("approve", keyA, "", r.Digest()); err == nil {
		t.Fatal("possible prior delivery resent")
	}
	f.noEvent()
	if _, err = f.call("stage", keyA, "changed body", ""); err == nil {
		t.Fatal("wake key repurposed")
	}
	if _, err = f.call("stage", keyB, "blocked", ""); !errors.Is(err, ErrBusy) {
		t.Fatal(err)
	}
}
func TestOutsideNativeAncestorFailsClosed(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("production channel refuses root")
	}
	d := newDir(t)
	t.Setenv(launchVar, keyA)
	t.Setenv("GOOSECAB_CLAUDE_EXECUTABLE", "/usr/bin/true")
	if err := RecordHook(d, strings.NewReader(`{"session_id":"`+testA+`","hook_event_name":"SessionStart"}`)); err == nil {
		t.Fatal("self-reported hook accepted outside Claude")
	}
	if err := Serve(d, testA, strings.NewReader(""), io.Discard); err == nil {
		t.Fatal("channel starts outside actual Claude ancestor")
	}
}

func TestLaunchPolicyRejectsToolsAndConfigChanges(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("production channel refuses root")
	}
	d := newDir(t)
	if err := Prepare(d, testA); err != nil {
		t.Fatal(err)
	}
	prefix := newDir(t) + "/"
	args := []string{"claude", "--resume", testA, "--tools", "", "--setting-sources", "", "--strict-mcp-config", "--disable-slash-commands", "--mcp-config", d + "/mcp.json", "--settings", d + "/settings.json", "--dangerously-load-development-channels", "server:goosecab", "--permission-mode", "dontAsk", "--allowedTools", "mcp__goosecab__pair,mcp__goosecab__reply"}
	set := func(a []string) {
		if err := os.WriteFile(prefix+"cmdline", []byte(strings.Join(a, "\x00")+"\x00"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	set(args)
	if err := verifyLaunch(d, prefix); err != nil {
		t.Fatal(err)
	}
	set(append(append([]string{}, args...), "--dangerously-skip-permissions"))
	if err := verifyLaunch(d, prefix); err == nil {
		t.Fatal("unsafe flag allowed")
	}
	wrong := append([]string{}, args...)
	wrong[2] = testB
	set(wrong)
	if err := verifyLaunch(d, prefix); err == nil {
		t.Fatal("wrong session config accepted")
	}
	wrong = append([]string{}, args...)
	wrong[4] = "default"
	set(wrong)
	if err := verifyLaunch(d, prefix); err == nil {
		t.Fatal("built-in tools accepted")
	}
	set(args)
	if err := os.WriteFile(d+"/mcp.json", []byte(`{"mcpServers":{"other":{}}}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := verifyLaunch(d, prefix); err == nil {
		t.Fatal("tampered MCP config accepted")
	}
}
func TestExpiredAndChangedSessionFailClosed(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("production channel refuses root")
	}
	d := newDir(t)
	valid := true
	writes := 0
	b := &bridge{state: d, session: testA, ready: true, paired: true, check: func() error {
		if !valid {
			return errors.New("native identity changed")
		}
		return nil
	}, write: func(any) error { writes++; return nil }}
	r, err := b.operation("stage", request{Session: testA, Key: keyA, Body: "draft"})
	if err != nil {
		t.Fatal(err)
	}
	valid = false
	if _, err = b.operation("approve", request{Session: testA, Key: keyA, Digest: r.Digest()}); err == nil || writes != 0 {
		t.Fatal("changed native identity sent a notification")
	}
	valid = true
	r.CreatedAt = time.Now().Add(-deliveryTTL - time.Second)
	if err = b.writeRecord(*r); err != nil {
		t.Fatal(err)
	}
	if _, err = b.operation("approve", request{Session: testA, Key: keyA, Digest: r.Digest()}); err == nil || writes != 0 {
		t.Fatal("expired message dispatched")
	}
	if r, err = b.operation("result", request{Session: testA, Key: keyA}); err != nil || r.Status != "rejected" {
		t.Fatal(r, err)
	}
	if _, err = b.operation("stage", request{Session: testA, Key: keyB, Body: "next"}); err != nil {
		t.Fatal("expired delivery blocked new work", err)
	}
}

func TestExplicitNativeProfileGuard(t *testing.T) {
	root := t.TempDir()
	state, profile, public := filepath.Join(root, "channel"), filepath.Join(root, "profile"), filepath.Join(root, "public")
	for _, path := range []string{state, profile, public} {
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chmod(public, 0755); err != nil {
		t.Fatal(err)
	}
	child := filepath.Join(state, "nested-profile")
	if err := os.Mkdir(child, 0700); err != nil {
		t.Fatal(err)
	}
	parent := filepath.Join(root, "ancestor")
	if err := os.Mkdir(parent, 0700); err != nil {
		t.Fatal(err)
	}
	parentState := filepath.Join(parent, "state")
	if err := os.Mkdir(parentState, 0700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "link")
	if err := os.Symlink(profile, link); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, state, env string
		valid            bool
	}{
		{"explicit private separate profile", state, "HOME=/fixture\x00CLAUDE_CONFIG_DIR=" + profile + "\x00", true},
		{"implicit home only", state, "HOME=/fixture\x00", false},
		{"relative profile", state, "CLAUDE_CONFIG_DIR=private\x00", false},
		{"channel directory", state, "CLAUDE_CONFIG_DIR=" + state + "\x00", false},
		{"nested profile", state, "CLAUDE_CONFIG_DIR=" + child + "\x00", false},
		{"nested state", parentState, "CLAUDE_CONFIG_DIR=" + parent + "\x00", false},
		{"public profile", state, "CLAUDE_CONFIG_DIR=" + public + "\x00", false},
		{"symlink profile", state, "CLAUDE_CONFIG_DIR=" + link + "\x00", false},
		{"duplicate empty then valid", state, "CLAUDE_CONFIG_DIR=\x00CLAUDE_CONFIG_DIR=" + profile + "\x00", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := verifyExplicitProfile(tc.state, []byte(tc.env))
			if (err == nil) != tc.valid {
				t.Fatalf("profile guard returned %v (valid=%v)", err, tc.valid)
			}
		})
	}
}
