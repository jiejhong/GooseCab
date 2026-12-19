//go:build darwin || linux

package wakerunner

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type museRoundTripper func(*http.Request) (*http.Response, error)

func (f museRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestMuseNativeRunnerProcess(t *testing.T) {
	binary := os.Getenv("GOOSECAB_TEST_MUSE_BIN")
	if binary == "" {
		t.Skip("set GOOSECAB_TEST_MUSE_BIN to the pinned real native Muse host")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	root := t.TempDir()
	ws, state := filepath.Join(root, "workspace"), filepath.Join(root, "state")
	for _, dir := range []string{ws, state} {
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	var mu sync.Mutex
	var seen []string
	const model = "fake-muse-model"
	fixture := museRoundTripper(func(r *http.Request) (*http.Response, error) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		mu.Lock()
		defer mu.Unlock()
		if r.URL.String() != museResponseURL || r.Header.Get("Authorization") != "Bearer dummy-outer-no-network" || bytes.Contains(body, []byte(museCanary)) {
			t.Errorf("disallowed upstream route or canary content")
		}
		seen = append(seen, string(body))
		h := http.Header{"Content-Type": {"text/event-stream"}}
		return &http.Response{StatusCode: 200, Header: h, Body: io.NopCloser(bytes.NewReader(museFixtureSSE(model, "real native fixture response")))}, nil
	})
	opts := MuseSettings{Binary: binary, Workspace: ws, State: state, Model: model, APIKey: "dummy-outer-no-network"}
	var id, firstTurn string
	for i, text := range []string{"first unique synthetic GooseCab room text", "second unique synthetic GooseCab room text"} {
		r, err := startMuse(ctx, ctx, opts, id, fixture)
		if err != nil {
			t.Fatalf("start native Muse phase %d: %v", i, err)
		}
		if i == 0 {
			id = r.ThreadID()
		} else {
			if r.ThreadID() != id {
				t.Fatal("resume changed the bound session")
			}
			old, answer, e := r.Recover(ctx, "wake-first", firstTurn)
			if e != nil || old != firstTurn || answer != "real native fixture response" {
				t.Fatalf("restart lost confirmed receipt: %q %q %v", old, answer, e)
			}
		}
		if err = r.Ready(ctx); err != nil {
			r.Close()
			t.Fatalf("phase %d bound readiness: %v", i, err)
		}
		runKey := []string{"wake-first", "wake-second"}[i]
		var start string
		answer, err := r.Start(ctx, runKey, text, func(turn string) error {
			if start != "" {
				t.Error("duplicate start")
			}
			start = turn
			return nil
		})
		if err != nil || answer != "real native fixture response" || start == "" || (i > 0 && start == firstTurn) {
			r.Close()
			t.Fatalf("phase %d native turn: answer=%q start=%q error=%v", i, answer, start, err)
		}
		if i == 0 {
			firstTurn = start
		} else {
			if old, reply, err := r.Recover(ctx, "wake-first", firstTurn); err != nil || old != firstTurn || reply != "real native fixture response" {
				t.Fatal("second delivery erased the first receipt")
			}
		}
		if _, err = r.Start(ctx, runKey, text, func(string) error { t.Error("duplicate native turn"); return nil }); err == nil {
			t.Error("duplicate re-submission was accepted")
		}
		r.Close()
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 2 || !strings.Contains(seen[0], "first unique") || !strings.Contains(seen[1], "second unique") {
		t.Fatalf("expected two distinct upstream fixtures, got %d", len(seen))
	}
}
