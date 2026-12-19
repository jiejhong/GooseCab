//go:build linux

package wakerunner

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiejhong/GooseCab/internal/protocol"
)

func TestMuseLinuxGatewayRegistration(t *testing.T) {
	binary := os.Getenv("GOOSECAB_TEST_MUSE_BIN")
	if binary == "" {
		t.Skip("provide pinned native Muse Code on Linux arm64")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
	defer cancel()
	root := t.TempDir()
	workspace, state := filepath.Join(root, "work"), filepath.Join(root, "state")
	for _, p := range []string{workspace, state} {
		if err := os.Mkdir(p, 0700); err != nil {
			t.Fatal(err)
		}
	}
	const model = "fixture-muse-model"
	const answer = "isolated original reply"
	const key = "fixture-token-no-network"
	var calls atomic.Int32
	provider := museRoundTripper(func(r *http.Request) (*http.Response, error) {
		body, err := io.ReadAll(r.Body)
		if err != nil || r.URL.String() != museResponseURL || r.Header.Get("Authorization") != "Bearer "+key {
			return nil, errors.New("invalid Muse provider binding")
		}
		n := calls.Add(1)
		if n > 2 || !bytes.Contains(body, []byte(fmt.Sprintf("synthetic muse wake %d", n))) || bytes.Contains(body, []byte(museCanary)) {
			return nil, errors.New("unexpected Muse provider input or synthetic canary escaped")
		}
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"text/event-stream"}},
			Body: io.NopCloser(bytes.NewReader(museFixtureSSE(model, answer)))}, nil
	})
	settings := MuseSettings{Workspace: workspace, State: state, Binary: binary, Model: model, APIKey: key}
	initial, err := startMuse(ctx, ctx, settings, "", provider)
	if err != nil {
		t.Fatal(err)
	}
	defer initial.Close()
	db, client, scope, events := nativeLinuxGateway(t, ctx, "muse")
	runner := Runner{Client: client, Runtime: initial, Journal: filepath.Join(state, "delivery.json")}
	if err := runner.Register(ctx); err != nil {
		t.Fatal(err)
	}
	for _, id := range events {
		receipt, err := db.WakeReceipt(ctx, scope, id, time.Now())
		if err != nil || receipt.State != "queued" || receipt.Delivery != "ready" || receipt.Attempt != 0 {
			t.Fatalf("registration dispatched an input: %+v %v", receipt, err)
		}
	}
	if calls.Load() != 0 {
		t.Fatal("startup or registration reached the upstream provider")
	}
	step := func(engine *Muse, index int) protocol.RunnerStatus {
		t.Helper()
		runner.Runtime = engine
		if worked, err := runner.Step(ctx); err != nil || !worked {
			t.Fatalf("Gateway turn %d failed: %v", index+1, err)
		}
		receipt, err := db.WakeReceipt(ctx, scope, events[index], time.Now())
		if err != nil || receipt.State != "completed" || receipt.TurnID == "" || receipt.ReplyID == "" {
			t.Fatalf("wrong Muse receipt: %+v %v", receipt, err)
		}
		return receipt
	}
	first := step(initial, 0)
	id := initial.ThreadID()
	initial.Close()
	resumed, err := startMuse(ctx, ctx, settings, id, provider)
	if err != nil {
		t.Fatal(err)
	}
	defer resumed.Close()
	turn, reply, err := resumed.Recover(ctx, first.WakeID, first.TurnID)
	if err != nil || turn != first.TurnID || reply != answer || calls.Load() != 1 || resumed.ThreadID() != id {
		t.Fatalf("resume did not keep the original session and stored result: %q %q %v", turn, reply, err)
	}
	if _, err := resumed.Start(ctx, first.WakeID, "duplicate", func(string) error {
		t.Error("duplicate delivery started a native turn")
		return nil
	}); err == nil {
		t.Fatal("duplicate physical model request was not refused")
	}
	second := step(resumed, 1)
	if first.TurnID == second.TurnID || calls.Load() != 2 {
		t.Fatal("did not observe precisely two distinct native turns")
	}
	replay, err := db.EventsAfter(ctx, scope.Room, 0)
	if err != nil || len(replay) != 4 {
		t.Fatalf("expected two originals and two replies: %d (%v)", len(replay), err)
	}
	for i, receipt := range []protocol.RunnerStatus{first, second} {
		if replay[i+2].CausationID != events[i] || replay[i+2].EventID != receipt.ReplyID {
			t.Fatal("reply points to the wrong original")
		}
	}
}
