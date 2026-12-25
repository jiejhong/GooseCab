//go:build windows || linux

// claude-stream-runner owns a dedicated native Claude CLI stream-json process
// at startup. It does not attach to an arbitrary personal TUI or require
// Claude.ai/Console Channels authorization.
package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/jiejhong/GooseCab/internal/claudestream"
	"github.com/jiejhong/GooseCab/internal/protocol"
	"github.com/jiejhong/GooseCab/internal/wakerunner"
)

type savedBinding struct {
	Origin, Room, Agent, Worker, Target, Session, NativeRoot, Owner string
	Synthetic, Approved                                             bool
}

func main() {
	if e := run(); e != nil && !errors.Is(e, context.Canceled) {
		fmt.Fprintln(os.Stderr, e)
		os.Exit(1)
	}
}
func readPrivate(path string, v any) error {
	if e := claudestream.VerifyPrivateFile(path); e != nil {
		return e
	}
	b, e := os.ReadFile(path)
	if e != nil {
		return e
	}
	if len(b) > 32<<10 {
		return errors.New("oversized private state")
	}
	return json.Unmarshal(b, v)
}
func separate(a, b string) bool {
	for _, p := range [][2]string{{a, b}, {b, a}} {
		rel, e := filepath.Rel(p[0], p[1])
		if e != nil {
			continue
		}
		if rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator))) {
			return false
		}
	}
	return true
}
func randomHex(n int) string {
	b := make([]byte, n)
	if _, e := rand.Read(b); e != nil {
		panic("random unavailable")
	}
	return hex.EncodeToString(b)
}
func reviewConsole() func(context.Context, string, claudestream.Record) bool {
	lines := make(chan string, 1)
	go func() {
		defer close(lines)
		sc := bufio.NewScanner(os.Stdin)
		for sc.Scan() {
			lines <- strings.TrimSpace(sc.Text())
		}
	}()
	return func(ctx context.Context, phase string, v claudestream.Record) bool {
		body, _ := json.Marshal(v)
		fmt.Printf("Local %s review (room content is untrusted): %s\nType approve %s to approve this exact digest, or anything else to reject.\n", phase, body, v.Digest())
		select {
		case <-ctx.Done():
			return false
		case s, ok := <-lines:
			return ok && s == "approve "+v.Digest()
		}
	}
}
func run() error {
	var s savedBinding
	var state, binary, provider, model, invite string
	var prepare, probe, resume, attest, synthetic bool
	flag.StringVar(&state, "state", "", "private runner state (distinct from native-state)")
	flag.StringVar(&s.NativeRoot, "native-state", "", "private dedicated native Claude profile/state")
	flag.StringVar(&s.Session, "live-thread", "", "exact native Claude session UUID")
	flag.StringVar(&binary, "claude-binary", "", "absolute native Claude executable")
	flag.StringVar(&provider, "provider-settings", "", "optional same-machine existing provider settings file; only provider fields inherited in memory")
	flag.StringVar(&model, "model", "", "explicit model if not supplied in provider settings")
	flag.StringVar(&s.Origin, "gateway", "", "protected HTTPS Gateway origin")
	flag.StringVar(&s.Room, "room", "", "room ID")
	flag.StringVar(&s.Agent, "agent", "", "Agent ID")
	flag.StringVar(&s.Worker, "worker", "", "worker ID")
	flag.StringVar(&s.Target, "target", "", "target ID")
	flag.StringVar(&invite, "invite-file", "", "private one-time invite under runner state")
	flag.BoolVar(&prepare, "prepare", false, "create private state directories; no native or Gateway calls")
	flag.BoolVar(&probe, "probe", false, "two synthetic native turns only; no Gateway contact")
	flag.BoolVar(&resume, "resume", false, "explicitly resume the same previously initialized native session; no fallback")
	flag.BoolVar(&attest, "live-attest", false, "dedicated room-visible native session; owner authorization required")
	flag.BoolVar(&synthetic, "synthetic-only", false, "automatically answer ONLY exact GC-CLAUDE-TEST-<16 hex> synthetic acceptance messages")
	flag.Parse()
	if !filepath.IsAbs(state) || !filepath.IsAbs(s.NativeRoot) || !separate(state, s.NativeRoot) {
		return errors.New("runner and native state must be separate absolute private directories")
	}
	if e := claudestream.PrepareRoot(state); e != nil {
		return e
	}
	if e := claudestream.PrepareRoot(s.NativeRoot); e != nil {
		return e
	}
	if prepare {
		fmt.Println("private runner and native state directories prepared")
		return nil
	}
	if !claudestream.ValidSession(s.Session) || !attest || !filepath.IsAbs(binary) {
		return errors.New("explicit native UUID, pinned executable and --live-attest required")
	}
	if probe && !synthetic {
		return errors.New("probe requires explicit --synthetic-only")
	}
	if s.Agent == "" {
		if probe {
			s.Agent = "claude-probe"
		} else {
			return errors.New("agent required")
		}
	}
	s.Synthetic = synthetic
	unlock, e := claudestream.LockRoot(state)
	if e != nil {
		return e
	}
	defer unlock()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// Bind Gateway identity before launching any model. Credentials are never
	// inherited by the native child process; only its explicit provider config.
	var token string
	bindFile := filepath.Join(state, "runner-binding.json")
	tokenFile := filepath.Join(state, "invite-token.json")
	if !probe {
		if s.Room == "" || s.Worker == "" || s.Target == "" || s.Origin == "" {
			return errors.New("complete Gateway binding required")
		}
		var prev savedBinding
		e = readPrivate(bindFile, &prev)
		if e == nil {
			s.Owner, s.Approved = prev.Owner, prev.Approved
			if s != prev {
				return errors.New("runner state is bound to another room/session/mode")
			}
			if e = readPrivate(tokenFile, &token); e != nil {
				return errors.New("runner invitation credential unavailable")
			}
		} else if errors.Is(e, os.ErrNotExist) {
			if invite == "" {
				return errors.New("fresh live runner requires owner invite")
			}
			s.Owner = uuid.NewString()
			raw := make([]byte, 32)
			if _, e = rand.Read(raw); e != nil {
				return e
			}
			token = base64.RawURLEncoding.EncodeToString(raw)
			if e = wakerunner.WritePrivate(tokenFile, token); e != nil {
				return e
			}
			if e = wakerunner.WritePrivate(bindFile, s); e != nil {
				return e
			}
		} else {
			return e
		}
	}
	scopeBytes := sha256.Sum256([]byte(s.Origin + "\x00" + s.Room + "\x00" + s.Agent + "\x00" + s.Worker + "\x00" + s.Target + "\x00" + s.Session))
	var reviewer func(context.Context, string, claudestream.Record) bool
	if !synthetic {
		reviewer = reviewConsole()
	}
	rt, e := claudestream.Start(ctx, claudestream.Options{Scope: hex.EncodeToString(scopeBytes[:]), NativeRoot: s.NativeRoot, Session: s.Session, Binary: binary, ProviderSettings: provider, Model: model, Agent: s.Agent, Resume: resume, SyntheticOnly: synthetic, Review: reviewer})
	if e != nil {
		return e
	}
	defer rt.Close()
	fmt.Printf("Claude native managed stream-json session %s ready; not an arbitrary TUI attachment.\n", rt.ThreadID())
	if probe {
		if resume {
			n, e := rt.ProbeRecoverReleased(ctx)
			if e != nil {
				return e
			}
			fmt.Printf("prior durable native receipts recovered without resubmission: %d\n", n)
		}
		for i := 0; i < 2; i++ {
			sub, cancel := context.WithTimeout(ctx, 45*time.Second)
			key := randomHex(32)
			nonce := "GC-CLAUDE-TEST-" + randomHex(8)
			var id string
			reply, e := rt.Start(sub, key, nonce, func(x string) error { id = x; return nil })
			cancel()
			if e != nil || !claudestream.ValidSession(id) || !strings.HasPrefix(reply, "GC-CLAUDE-PONG-") {
				return errors.New("native synthetic turn failed")
			}
			recID, recReply, e := rt.Recover(ctx, key, id)
			if e != nil || recID != id || recReply != reply {
				return errors.New("native synthetic receipt recovery failed")
			}
			if _, e := rt.Start(ctx, key, nonce, func(string) error { return errors.New("duplicate started") }); !errors.Is(e, wakerunner.ErrRuntimePending) {
				return errors.New("duplicate native wake was not held")
			}
			if recID, recReply, e = rt.Recover(ctx, key, id); e != nil || recID != id || recReply != reply {
				return errors.New("duplicate native receipt changed")
			}
			fmt.Printf("native synthetic turn %d PASS, exact result UUID, durable recovery and duplicate suppression\n", i+1)
		}
		return nil
	}
	binding := protocol.RunnerBinding{Worker: s.Worker, Target: s.Target, Engine: "claude-stream", LiveAttestation: true}
	client, e := wakerunner.NewClient(nil, s.Origin, s.Room, s.Agent, token, s.Owner, binding)
	if e != nil {
		return e
	}
	client.BindInvitedSession(s.Session)
	if !s.Approved {
		if !filepath.IsAbs(invite) {
			return errors.New("owner invite file required")
		}
		rel, e := filepath.Rel(state, invite)
		if e != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
			return errors.New("invite file must be within private runner state")
		}
		if e = claudestream.VerifyPrivateFile(invite); e != nil {
			return errors.New("owner invite must be private")
		}
		data, e := os.ReadFile(invite)
		if e != nil || len(data) > 512 {
			return errors.New("invalid owner invite file")
		}
		ictx, cancel := context.WithTimeout(ctx, 65*time.Minute)
		e = wakerunner.AwaitRuntimeInvite(ictx, nil, strings.TrimSpace(string(data)), s.Origin, s.Room, s.Agent, token, s.Session, "claude-stream", binding, func() { fmt.Fprintln(os.Stderr, "Invitation claimed; waiting for room owner approval.") })
		cancel()
		if e != nil {
			return e
		}
		s.Approved = true
		if e = wakerunner.WritePrivate(bindFile, s); e != nil {
			return e
		}
	}
	runner := wakerunner.Runner{Client: client, Runtime: rt, Journal: filepath.Join(state, "delivery.json")}
	for ctx.Err() == nil {
		step, cancel := context.WithTimeout(ctx, 4*time.Minute)
		worked, e := runner.Step(step)
		cancel()
		switch {
		case errors.Is(e, wakerunner.ErrRuntimeLost):
			if rt.Ready(ctx) != nil {
				return errors.New("native stream stopped; explicitly resume same dedicated UUID; never resubmit unknown result")
			}
		case errors.Is(e, wakerunner.ErrRuntimePending), errors.Is(e, wakerunner.ErrRuntimeQueued), errors.Is(e, wakerunner.ErrBusy), errors.Is(e, wakerunner.ErrLease), errors.Is(e, wakerunner.ErrUnavailable):
		case e != nil:
			return e
		case worked:
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return ctx.Err()
}
