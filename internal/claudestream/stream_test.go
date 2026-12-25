//go:build windows || linux

package claudestream

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jiejhong/GooseCab/internal/wakerunner"
)

// Test-only native stream contract fixture; no real model or host connection.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "-p" {
		fakeCLI()
		os.Exit(0)
	}
	os.Exit(m.Run())
}
func fakeCLI() {
	var session, model string
	for i := 1; i+1 < len(os.Args); i++ {
		switch os.Args[i] {
		case "--session-id", "--resume":
			session = os.Args[i+1]
		case "--model":
			model = os.Args[i+1]
		}
	}
	if !ValidSession(session) {
		os.Exit(3)
	}
	sc := bufio.NewScanner(os.Stdin)
	enc := json.NewEncoder(os.Stdout)
	re := regexp.MustCompile(`GC_(?:STREAM_READY_)[0-9a-f]+|GC-CLAUDE-PONG-[0-9a-f]+`)
	for sc.Scan() {
		var in struct {
			Session string `json:"session_id"`
			UUID    string `json:"uuid"`
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		}
		if json.Unmarshal(sc.Bytes(), &in) != nil || in.Session != session {
			os.Exit(4)
		}
		if f, e := os.OpenFile(filepath.Join(os.Getenv("HOME"), "fixture-turns"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600); e == nil {
			fmt.Fprintln(f, in.UUID)
			f.Close()
		}
		answer := re.FindString(in.Message.Content)
		bootstrap := strings.HasPrefix(answer, "GC_STREAM_READY_")
		if !bootstrap && model == "fixture-crash" {
			os.Exit(9)
		}
		ev := map[string]any{"type": "user", "session_id": session, "uuid": in.UUID, "message": map[string]string{"role": "user", "content": in.Message.Content}}
		enc.Encode(ev)
		if !bootstrap && model == "fixture-wrong" {
			enc.Encode(map[string]any{"type": "result", "session_id": uuid.NewString(), "uuid": uuid.NewString(), "subtype": "success", "result": answer})
			continue
		}
		if !bootstrap && model == "fixture-tool" {
			enc.Encode(map[string]any{"type": "assistant", "session_id": session, "message": map[string]any{"content": []any{map[string]string{"type": "tool_use"}}}})
		}
		enc.Encode(map[string]any{"type": "result", "session_id": session, "uuid": uuid.NewString(), "subtype": "success", "result": answer})
	}
}
func opts(t *testing.T, model string) Options {
	t.Helper()
	binary, e := os.Executable()
	if e != nil {
		t.Fatal(e)
	}
	t.Setenv("ANTHROPIC_BASE_URL", "http://127.0.0.1:9")
	t.Setenv("ANTHROPIC_API_KEY", "non-secret-fixture")
	return Options{NativeRoot: filepath.Join(t.TempDir(), "native"), Session: uuid.NewString(), Binary: binary, Model: model, Agent: "claude", Scope: strings.Repeat("a", 64), SyntheticOnly: true}
}
func turns(t *testing.T, o Options) int {
	t.Helper()
	b, e := os.ReadFile(filepath.Join(o.NativeRoot, "home", "fixture-turns"))
	if e != nil {
		t.Fatal(e)
	}
	return len(strings.Fields(string(b)))
}
func submit(t *testing.T, r *Runtime, key, nonce string) (string, string) {
	t.Helper()
	var id string
	reply, e := r.Start(context.Background(), key, nonce, func(v string) error { id = v; return nil })
	if e != nil || !ValidSession(id) || !strings.HasPrefix(reply, "GC-CLAUDE-PONG-") {
		t.Fatal(id, reply, e)
	}
	return id, reply
}
func TestManagedNativeExactSessionRestartAndIsolation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	a, b := opts(t, "fixture"), opts(t, "fixture")
	r, e := Start(ctx, a)
	if e != nil {
		t.Fatal(e)
	}
	other, e := Start(ctx, b)
	if e != nil {
		r.Close()
		t.Fatal(e)
	}
	defer other.Close()
	k1, k2 := strings.Repeat("1", 64), strings.Repeat("2", 64)
	nonce1, nonce2 := "GC-CLAUDE-TEST-1234567890abcdef", "GC-CLAUDE-TEST-0123456789abcdef"
	id, reply := submit(t, r, k1, nonce1)
	submit(t, r, k2, nonce2)
	if turns(t, a) != 3 || turns(t, b) != 1 {
		t.Fatal("unexpected cross-session request")
	}
	if _, e = r.Start(ctx, k1, nonce1, func(string) error { return errors.New("duplicate started") }); !errors.Is(e, wakerunner.ErrRuntimePending) {
		t.Fatal(e)
	}
	if _, e = r.Start(ctx, k1, nonce2, nil); !errors.Is(e, wakerunner.ErrTurnFailed) {
		t.Fatal("wake key rebound", e)
	}
	if _, _, e = other.Recover(ctx, k1, id); !errors.Is(e, wakerunner.ErrTurnFailed) {
		t.Fatal("cross-session receipt accepted", e)
	}
	if _, e = Start(ctx, a); e == nil {
		t.Fatal("second active consumer accepted")
	}
	r.Close()
	a.Resume = true
	r, e = Start(ctx, a)
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close()
	if n, e := r.ProbeRecoverReleased(ctx); e != nil || n != 2 {
		t.Fatal(n, e)
	}
	if rid, out, e := r.Recover(ctx, k1, id); e != nil || rid != id || out != reply {
		t.Fatal(rid, out, e)
	}
	if turns(t, a) != 4 {
		t.Fatal("recovery resubmitted older turns")
	}
	if _, e = r.Start(ctx, k1, nonce1, nil); !errors.Is(e, wakerunner.ErrRuntimePending) {
		t.Fatal(e)
	}
	if turns(t, a) != 4 {
		t.Fatal("duplicate submitted after restart")
	}
	r.Close()
	wrong := a
	wrong.Scope = strings.Repeat("b", 64)
	if _, e = Start(ctx, wrong); e == nil {
		t.Fatal("different room scope accepted")
	}
	wrong = a
	wrong.Session = uuid.NewString()
	if _, e = Start(ctx, wrong); e == nil {
		t.Fatal("different native UUID accepted")
	}
}
func TestAmbiguousNativeDispatchNeverResubmits(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	o := opts(t, "fixture-crash")
	r, e := Start(ctx, o)
	if e != nil {
		t.Fatal(e)
	}
	key := strings.Repeat("f", 64)
	nonce := "GC-CLAUDE-TEST-1234567890abcdef"
	if _, e = r.Start(ctx, key, nonce, func(string) error { return errors.New("unexpected started") }); !errors.Is(e, wakerunner.ErrRuntimeLost) {
		t.Fatal(e)
	}
	r.Close()
	o.Resume = true
	r, e = Start(ctx, o)
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close()
	if _, _, e = r.Recover(ctx, key, ""); !errors.Is(e, wakerunner.ErrTurnFailed) {
		t.Fatal("ambiguous result falsely recovered", e)
	}
	if turns(t, o) != 3 {
		t.Fatal("ambiguous dispatch replayed")
	}
}
func TestWrongSessionAndToolOutputFailClosed(t *testing.T) {
	for _, model := range []string{"fixture-wrong", "fixture-tool"} {
		t.Run(model, func(t *testing.T) {
			o := opts(t, model)
			r, e := Start(context.Background(), o)
			if e != nil {
				t.Fatal(e)
			}
			defer r.Close()
			key := strings.Repeat("d", 64)
			if _, e = r.Start(context.Background(), key, "GC-CLAUDE-TEST-1234567890abcdef", func(string) error { return errors.New("unexpected started") }); !errors.Is(e, wakerunner.ErrRuntimeLost) {
				t.Fatal(e)
			}
			if _, _, e = r.Recover(context.Background(), key, ""); !errors.Is(e, wakerunner.ErrTurnFailed) {
				t.Fatal(e)
			}
		})
	}
}
func TestSyntheticRejectsRoomTextAndManualRejectsWithoutModel(t *testing.T) {
	o := opts(t, "fixture")
	r, e := Start(context.Background(), o)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = r.Start(context.Background(), strings.Repeat("a", 64), "untrusted arbitrary request", nil); !errors.Is(e, wakerunner.ErrTurnFailed) {
		t.Fatal(e)
	}
	if turns(t, o) != 1 {
		t.Fatal("room text reached fixture")
	}
	r.Close()
	o = opts(t, "fixture")
	o.SyntheticOnly = false
	o.Review = func(_ context.Context, _ string, _ Record) bool { return false }
	r, e = Start(context.Background(), o)
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close()
	if _, e = r.Start(context.Background(), strings.Repeat("b", 64), "manual room text", nil); !errors.Is(e, wakerunner.ErrTurnFailed) {
		t.Fatal(e)
	}
	if turns(t, o) != 1 {
		t.Fatal("unapproved input reached fixture")
	}
}
