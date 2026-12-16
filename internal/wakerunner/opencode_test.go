package wakerunner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestOpenCodeProtocolFixture(t *testing.T) {
	const session = "ses_bound"
	const key = "0000000000000000000000000000000000000000000000000000000000000123"
	const password = "synthetic-opencode-password"
	settings := OpenCodeSettings{Workspace: t.TempDir(), Agent: "goosecab", Provider: "example", Model: "reply", Password: password}
	model := openCodeModel{Provider: settings.Provider, ID: settings.Model, Variant: "default"}
	wireModel := func(model openCodeModel) map[string]string {
		wire := map[string]string{"providerID": model.Provider, "id": model.ID}
		if model.Variant != "" {
			wire["variant"] = model.Variant
		}
		return wire
	}
	id := "msg_" + key
	var stateMu sync.Mutex
	var submitted int
	browserDeny := openCodeRule{Action: "browser", Resource: "*", Effect: "deny"}
	agentRules := []openCodeRule{openCodeDenyAll, browserDeny}
	sessionRules := []openCodeRule{openCodeDenyAll}
	sessionModel, stepModel := model, model
	dropStream := true
	var extraEvent string
	inputReady := make(chan struct{})
	frame := func(w http.ResponseWriter, kind string, seq int, data map[string]any) {
		data["sessionID"] = session
		value, _ := json.Marshal(map[string]any{"type": kind, "id": fmt.Sprintf("evt_%d", seq),
			"durable": map[string]any{"aggregateID": session, "seq": seq}, "data": data})
		fmt.Fprintf(w, "data: %s\n\n", value)
	}
	logResult := func(w http.ResponseWriter, includeFinish bool, extra string) {
		frame(w, "session.inbox.enqueued", 1, map[string]any{"inboxID": id, "item": map[string]any{
			"type": "user", "delivery": "queue", "payload": map[string]any{"text": wakeMarker(key) + "synthetic input"},
		}})
		frame(w, "session.execution.started", 2, map[string]any{})
		frame(w, "session.inbox.delivered", 3, map[string]any{"inboxID": id})
		stateMu.Lock()
		reportedModel := stepModel
		stateMu.Unlock()
		frame(w, "session.step.started", 4, map[string]any{"assistantMessageID": "msg_assistant", "agent": settings.Agent, "model": wireModel(reportedModel)})
		if !includeFinish {
			return
		}
		if extra != "" {
			frame(w, extra, 5, map[string]any{})
		}
		frame(w, "session.text.ended", 6, map[string]any{"assistantMessageID": "msg_assistant", "text": "fixture response"})
		frame(w, "session.step.ended", 7, map[string]any{"assistantMessageID": "msg_assistant", "finish": "stop"})
		frame(w, "session.execution.succeeded", 8, map[string]any{})
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, pass, ok := r.BasicAuth()
		if !ok || user != "opencode" || pass != password {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/info":
			fmt.Fprintf(w, `{"version":%q,"urls":[%q]}`, OpenCodeVersion, "http://"+r.Host)
		case "/api/agent/goosecab":
			if r.URL.Query().Get("location[directory]") != settings.Workspace {
				t.Error("Agent lookup escaped the workspace")
			}
			stateMu.Lock()
			permissions := agentRules
			stateMu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"id": settings.Agent, "mode": "primary", "permissions": permissions}})
		case "/api/mcp":
			_, _ = w.Write([]byte(`{"data":[]}`))
		case "/api/plugin":
			_, _ = w.Write([]byte(`{"data":[{"source":{"type":"builtin"}}]}`))
		case "/api/session", "/api/session/" + session:
			stateMu.Lock()
			permissions, reportedModel := sessionRules, sessionModel
			stateMu.Unlock()
			if r.Method == http.MethodPost {
				var requested openCodeSession
				if json.NewDecoder(r.Body).Decode(&requested) != nil || (len(requested.Permissions) != 1 || requested.Permissions[0] != openCodeDenyAll) || requested.Location.Directory != settings.Workspace || requested.Model != model {
					t.Error("session creation did not pin location, model and deny-all")
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"id": session, "agent": settings.Agent, "model": wireModel(reportedModel),
				"location": map[string]string{"directory": settings.Workspace}, "permissions": permissions}})
		case "/api/session/active":
			_, _ = w.Write([]byte(`{"data":{}}`))
		case "/api/session/" + session + "/prompt":
			var input struct {
				ID, Text, Delivery string
				Resume             bool
			}
			if json.NewDecoder(r.Body).Decode(&input) != nil || input.ID != id || input.Text != wakeMarker(key)+"synthetic input" || input.Delivery != "queue" || !input.Resume {
				t.Error("unexpected queue admission input")
			}
			stateMu.Lock()
			submitted++
			if submitted == 1 {
				close(inputReady)
			}
			stateMu.Unlock()
			fmt.Fprintf(w, `{"data":{"id":%q,"sessionID":%q,"type":"user","delivery":"queue"}}`, id, session)
		case "/api/experimental/session/" + session + "/log":
			w.Header().Set("Content-Type", "text/event-stream")
			stateMu.Lock()
			n, drop, extra := submitted, dropStream, extraEvent
			stateMu.Unlock()
			if r.URL.Query().Get("follow") == "true" {
				fmt.Fprintf(w, "data: {\"type\":\"log.synced\",\"aggregateID\":%q}\n\n", session)
				w.(http.Flusher).Flush()
				select {
				case <-inputReady:
				case <-r.Context().Done():
					return
				}
				logResult(w, !drop, extra)
			} else {
				if n != 0 {
					logResult(w, true, extra)
				}
				fmt.Fprintf(w, "data: {\"type\":\"log.synced\",\"aggregateID\":%q}\n\n", session)
			}
		default:
			t.Errorf("unexpected OpenCode API call %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	settings.Origin = server.URL
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	r, err := StartOpenCode(ctx, settings, "")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var witnessed string
	_, err = r.Start(ctx, key, "synthetic input", func(turn string) error { witnessed = turn; return nil })
	if err == nil || witnessed != "evt_2" {
		t.Fatalf("lost stream or start not observed: receipt=%q err=%v", witnessed, err)
	}
	turn, reply, err := r.Recover(ctx, key, witnessed)
	if err != nil || turn != witnessed || reply != "fixture response" {
		t.Fatalf("recovery failed: %q %q %v", turn, reply, err)
	}
	stateMu.Lock()
	if submitted != 1 {
		t.Error("recovery repeated a prompt")
	}
	extraEvent = "session.tool.called"
	stateMu.Unlock()
	if _, _, err := r.Recover(ctx, key, witnessed); !errors.Is(err, ErrTurnFailed) {
		t.Fatalf("unsafe transcript accepted: %v", err)
	}

	for _, test := range []struct {
		name    string
		rules   []openCodeRule
		allowed bool
	}{
		{"deny suffix overrides older allow", []openCodeRule{{Action: "shell", Resource: "*", Effect: "allow"}, openCodeDenyAll, browserDeny}, true},
		{"allow after wildcard deny", []openCodeRule{openCodeDenyAll, {Action: "shell", Resource: "*", Effect: "allow"}, browserDeny}, false},
		{"ask after wildcard deny", []openCodeRule{openCodeDenyAll, {Action: "shell", Resource: "*", Effect: "ask"}, browserDeny}, false},
		{"deny suffix without wildcard", []openCodeRule{browserDeny}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			stateMu.Lock()
			agentRules = test.rules
			stateMu.Unlock()
			if err := r.Ready(ctx); (err == nil) != test.allowed {
				t.Fatalf("Agent readiness returned %v, allowed=%t", err, test.allowed)
			}
		})
	}
	stateMu.Lock()
	agentRules = []openCodeRule{openCodeDenyAll, browserDeny}
	sessionRules = []openCodeRule{openCodeDenyAll, browserDeny}
	extraEvent = ""
	stateMu.Unlock()
	if err := r.Ready(ctx); err == nil {
		t.Fatal("accepted an extra session rule even though it was deny")
	}
	stateMu.Lock()
	sessionRules = []openCodeRule{openCodeDenyAll}
	stateMu.Unlock()
	for _, test := range []struct {
		name  string
		model openCodeModel
	}{
		{"provider changed", openCodeModel{Provider: "another", ID: model.ID, Variant: model.Variant}},
		{"ID changed", openCodeModel{Provider: model.Provider, ID: "another", Variant: model.Variant}},
		{"variant changed", openCodeModel{Provider: model.Provider, ID: model.ID, Variant: "another"}},
		{"variant omitted", openCodeModel{Provider: model.Provider, ID: model.ID}},
	} {
		t.Run(test.name, func(t *testing.T) {
			stateMu.Lock()
			sessionModel = test.model
			stepModel = test.model
			stateMu.Unlock()
			if err := r.Ready(ctx); err == nil {
				t.Fatal("accepted a changed session model")
			}
			if turn, reply, err := r.Recover(ctx, key, witnessed); turn != "" || reply != "" || !errors.Is(err, errOpenCodeUnsafe) {
				t.Fatalf("accepted a reply event from a changed model: %q %q %v", turn, reply, err)
			}
		})
	}
}

func TestOpenCodeRejectsNonloopbackAndMissingBasicAuth(t *testing.T) {
	settings := OpenCodeSettings{Workspace: t.TempDir(), Agent: "goosecab", Provider: "example", Model: "reply", Password: "synthetic-opencode-password"}
	settings.Origin = "http://example.invalid:12345"
	if _, err := StartOpenCode(context.Background(), settings, ""); err == nil {
		t.Fatal("external origin accepted")
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Error("credentials sent before challenge")
		}
	}))
	defer server.Close()
	settings.Origin = server.URL
	if _, err := StartOpenCode(context.Background(), settings, ""); err == nil {
		t.Fatal("unauthenticated server accepted")
	}
}

// TestOpenCodeLiveProbe never posts a user prompt. Run it against an existing
// isolated, version-matched server and supply only that server's probe settings.
func TestOpenCodeLiveProbe(t *testing.T) {
	origin := os.Getenv("GOOSECAB_TEST_OPENCODE_ORIGIN")
	if origin == "" {
		t.Skip("requires an explicitly provisioned OpenCode test server")
	}
	password, err := os.ReadFile(os.Getenv("GOOSECAB_TEST_OPENCODE_PASSWORD_FILE"))
	if err != nil {
		t.Fatal("could not read synthetic test server password")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	r, err := StartOpenCode(ctx, OpenCodeSettings{
		Origin: origin, Password: strings.TrimSpace(string(password)),
		Workspace: os.Getenv("GOOSECAB_TEST_OPENCODE_WORKSPACE"), Agent: os.Getenv("GOOSECAB_TEST_OPENCODE_AGENT"),
		Provider: os.Getenv("GOOSECAB_TEST_OPENCODE_PROVIDER"), Model: os.Getenv("GOOSECAB_TEST_OPENCODE_MODEL"),
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if err := r.Ready(ctx); err != nil {
		t.Fatal(err)
	}
}
