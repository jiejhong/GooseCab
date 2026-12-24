package wakerunner

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestOpenCodeProtocolFixture(t *testing.T) {
	const session = "ses_bound"
	const key = "0000000000000000000000000000000000000000000000000000000000000123"
	const password = "synthetic-opencode-password"
	// A native server reports the canonical location, like StartOpenCode.
	// On macOS the testing temp directory may be reached via /var.
	workspace, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	settings := OpenCodeSettings{Workspace: workspace, Agent: "goosecab", Provider: "example", Model: "reply", Password: password}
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
	var toolProjected bool
	inputReady := make(chan struct{})
	const assistantID = "msg_fixture_assistant"
	prompt := wakeMarker(key) + "synthetic input"
	payload := map[string]any{"text": prompt}
	frame := func(w http.ResponseWriter, kind, owner string, seq int, data map[string]any) {
		data["sessionID"] = owner
		value, _ := json.Marshal(map[string]any{"type": kind, "id": fmt.Sprintf("evt_%d", seq),
			"durable": map[string]any{"aggregateID": owner, "seq": seq}, "data": data})
		fmt.Fprintf(w, "data: %s\n\n", value)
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
		case "/api/session/" + session + "/inbox":
			_, _ = w.Write([]byte(`{"data":[]}`))
		case "/api/session/" + session + "/prompt":
			var input struct {
				ID, Text, Delivery string
				Resume             bool
			}
			if json.NewDecoder(r.Body).Decode(&input) != nil || input.ID != id || input.Text != prompt || input.Delivery != "queue" || !input.Resume {
				t.Error("unexpected queue admission input")
			}
			stateMu.Lock()
			submitted++
			if submitted == 1 {
				close(inputReady)
			}
			stateMu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{
				"id": id, "sessionID": session, "type": "user", "delivery": "queue", "payload": payload,
			}})
		case "/api/event":
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "data: {\"type\":\"server.connected\",\"data\":{}}\n\n")
			w.(http.Flusher).Flush()
			select {
			case <-inputReady:
			case <-r.Context().Done():
				return
			}
			frame(w, "session.step.started", "ses_other", 400, map[string]any{"assistantMessageID": "msg_foreign", "model": "not relevant"})
			frame(w, "session.inbox.enqueued", session, 1, map[string]any{"inboxID": id, "item": map[string]any{
				"type": "user", "delivery": "queue", "payload": payload,
			}})
			frame(w, "session.execution.started", session, 2, map[string]any{})
			frame(w, "session.inbox.delivered", session, 3, map[string]any{"inboxID": id})
			stateMu.Lock()
			reportedModel := stepModel
			stateMu.Unlock()
			frame(w, "session.step.started", session, 4, map[string]any{"assistantMessageID": assistantID, "agent": settings.Agent, "model": wireModel(reportedModel)})
			// Simulate losing the subscription after the verified start. The
			// projected transcript below has the completed result.
		case "/api/session/" + session + "/message/" + id:
			stateMu.Lock()
			exists := submitted != 0
			stateMu.Unlock()
			if !exists {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]string{"id": id, "type": "user", "text": prompt}})
		case "/api/session/" + session + "/message":
			stateMu.Lock()
			reportedModel, tool := stepModel, toolProjected
			stateMu.Unlock()
			switch r.URL.Query().Get("cursor") {
			case "":
				if r.URL.Query().Get("order") != "desc" {
					t.Error("OpenCode recovery did not request stored sequence order")
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"data": []any{map[string]string{
					"id": "msg_idle", "type": "idle", "outcome": "succeeded",
				}}, "cursor": map[string]string{"next": "opaque-next"}})
			case "opaque-next":
				if r.URL.Query().Has("order") {
					t.Error("OpenCode recovery sent order alongside the opaque cursor")
				}
				content := []map[string]string{{"type": "text", "text": "fixture response"}}
				if tool {
					content = append(content, map[string]string{"type": "tool"})
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"data": []any{
					map[string]any{"id": assistantID, "type": "assistant", "agent": settings.Agent, "model": wireModel(reportedModel),
						"finish": "stop", "time": map[string]int{"completed": 1000}, "content": content},
					map[string]string{"id": id, "type": "user", "text": prompt},
				}})
			default:
				t.Error("unexpected OpenCode history cursor")
				w.WriteHeader(http.StatusBadRequest)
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
	if err == nil || witnessed != assistantID {
		t.Fatalf("lost stream or start not observed: receipt=%q err=%v", witnessed, err)
	}
	turn, reply, err := r.Recover(ctx, key, witnessed)
	if err != nil || turn != witnessed || reply != "fixture response" {
		t.Fatalf("recovery failed: %q %q %v", turn, reply, err)
	}
	if turn, _, err := r.Recover(ctx, key, ""); err != nil || turn != witnessed {
		t.Fatalf("lost start callback did not recover the runtime identity: %q (%v)", turn, err)
	}
	if _, _, err := r.Recover(ctx, key, "msg_other_turn"); !errors.Is(err, errOpenCodeUnsafe) {
		t.Fatalf("mismatched journal turn accepted: %v", err)
	}
	stateMu.Lock()
	if submitted != 1 {
		t.Error("recovery repeated a prompt")
	}
	toolProjected = true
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
	toolProjected = false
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
			stateMu.Lock()
			sessionModel = model
			stateMu.Unlock()
			if turn, reply, err := r.Recover(ctx, key, witnessed); turn != "" || reply != "" || !errors.Is(err, errOpenCodeUnsafe) {
				t.Fatalf("accepted a reply event from a changed model: %q %q %v", turn, reply, err)
			}
		})
	}
}

func TestOpenCodeLiveTurnRequiresBoundStart(t *testing.T) {
	const message = "msg_fixture_input"
	const assistant = "msg_fixture_output"
	const prompt = "synthetic input"
	const workspace = "/isolated/workspace"
	const session = "ses_bound"
	r := &OpenCode{session: session, settings: OpenCodeSettings{Workspace: workspace, Agent: "fixture"},
		model: openCodeModel{Provider: "fixture", ID: "model", Variant: "default"}}
	for _, tc := range []struct {
		name, delivery, directory, end string
		queueOnly, wantStart           bool
		wantErr                        error
	}{
		{name: "queue admission only", queueOnly: true, wantErr: io.EOF},
		{name: "different delivered input", delivery: "msg_foreign", wantErr: errOpenCodeUnsafe},
		{name: "different workspace", directory: "/other", wantErr: errOpenCodeUnsafe},
		{name: "matching execution and step", wantStart: true, end: "session.execution.succeeded"},
		{name: "permission change after start", wantStart: true, end: "session.permissions", wantErr: errOpenCodeUnsafe},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var feed strings.Builder
			seq := 0
			frame := func(kind, directory string, data map[string]any) {
				seq++
				data["sessionID"] = session
				value, err := json.Marshal(map[string]any{"type": kind, "id": fmt.Sprintf("evt_%d", seq),
					"durable": map[string]any{"aggregateID": session, "seq": seq}, "data": data,
					"location": map[string]string{"directory": directory}})
				if err != nil {
					t.Fatal(err)
				}
				fmt.Fprintf(&feed, "data: %s\n\n", value)
			}
			frame("session.inbox.enqueued", workspace, map[string]any{"inboxID": message, "item": map[string]any{
				"type": "user", "delivery": "queue", "payload": map[string]string{"text": prompt},
			}})
			if !tc.queueOnly {
				delivery, directory := tc.delivery, tc.directory
				if delivery == "" {
					delivery = message
				}
				if directory == "" {
					directory = workspace
				}
				frame("session.execution.started", workspace, map[string]any{})
				frame("session.inbox.delivered", workspace, map[string]any{"inboxID": delivery})
				frame("session.step.started", directory, map[string]any{"assistantMessageID": assistant, "agent": r.settings.Agent, "model": r.model})
				if tc.end != "" {
					frame(tc.end, workspace, map[string]any{})
				}
			}
			var observed string
			turn, err := r.liveTurn(&openCodeStream{scanner: bufio.NewScanner(strings.NewReader(feed.String()))}, message, prompt,
				func(id string) error { observed = id; return nil })
			if !errors.Is(err, tc.wantErr) || (observed == assistant) != tc.wantStart || (tc.wantErr == nil && turn != assistant) {
				t.Fatalf("unexpected start=%q turn=%q err=%v", observed, turn, err)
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

// A provider may complete even when the runner loses the admission response.
// The live adapter treats the response as ambiguous, reads the exact native
// projection, and never re-submits that input or interrupts the owner's session.
func TestOpenCodeLiveAmbiguousAdmissionNeverResubmits(t *testing.T) {
	const session = "ses_native_existing"
	const key = "0000000000000000000000000000000000000000000000000000000000000432"
	const password = "synthetic-opencode-password"
	const assistant = "msg_native_completed"
	id, prompt := "msg_"+key, wakeMarker(key)+"synthetic native wake"
	workspace, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(workspace, 0700); err != nil {
		t.Fatal(err)
	}
	model := openCodeModel{Provider: "example", ID: "reply", Variant: "default"}
	var mu sync.Mutex
	var posts, creates, interrupts int
	active := false
	allowed := true
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, pass, ok := r.BasicAuth()
		if !ok || user != "opencode" || pass != password {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		write := func(v any) { _ = json.NewEncoder(w).Encode(v) }
		data := func(v any) { write(map[string]any{"data": v}) }
		mu.Lock()
		defer mu.Unlock()
		switch r.URL.Path {
		case "/api/info":
			write(map[string]any{"version": OpenCodeVersion, "urls": []string{"http://" + r.Host}})
		case "/api/agent/goosecab":
			rules := []openCodeRule{openCodeDenyAll}
			if !allowed {
				rules = append(rules, openCodeRule{Action: "shell", Resource: "*", Effect: "allow"})
			}
			data(map[string]any{"id": "goosecab", "mode": "primary", "permissions": rules})
		case "/api/mcp", "/api/plugin":
			data([]any{})
		case "/api/session":
			if r.Method == http.MethodPost {
				creates++
				w.WriteHeader(400)
				return
			}
			data([]any{})
		case "/api/session/" + session:
			item := openCodeSession{ID: session, Agent: "goosecab", Model: model, Permissions: []openCodeRule{openCodeDenyAll}}
			item.Location.Directory = workspace
			data(item)
		case "/api/session/active":
			m := map[string]any{}
			if active {
				m[session] = map[string]any{"active": true}
			}
			data(m)
		case "/api/session/" + session + "/inbox":
			data([]any{})
		case "/api/session/" + session + "/message/" + id:
			if posts == 0 {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			data(map[string]any{"id": id, "type": "user", "text": prompt})
		case "/api/session/" + session + "/prompt":
			var input map[string]any
			if json.NewDecoder(r.Body).Decode(&input) != nil || input["id"] != id || input["text"] != prompt || input["delivery"] != "queue" {
				t.Error("wrong native request")
			}
			posts++
			// Commit before returning an ambiguous failure.
			w.WriteHeader(http.StatusServiceUnavailable)
		case "/api/session/" + session + "/message":
			data([]any{map[string]any{"id": "msg_idle", "type": "idle", "outcome": "succeeded"},
				map[string]any{"id": assistant, "type": "assistant", "agent": "goosecab", "model": model, "finish": "stop", "time": map[string]int{"completed": 1}, "content": []map[string]string{{"type": "text", "text": "native committed reply"}}},
				map[string]any{"id": id, "type": "user", "text": prompt}})
		case "/api/session/" + session + "/interrupt":
			interrupts++
			data(true)
		case "/api/event":
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "data: {\"type\":\"server.connected\",\"data\":{}}\n\n")
			w.(http.Flusher).Flush()
		default:
			t.Errorf("unexpected API request %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	settings := OpenCodeSettings{Origin: server.URL, Password: password, Workspace: workspace, Agent: "goosecab", Provider: model.Provider, Model: model.ID}
	engine, err := StartOpenCodeLive(ctx, settings, session)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	mu.Lock()
	active = true
	mu.Unlock()
	started := func(string) error { t.Error("unexpected native callback"); return nil }
	if _, err := engine.Start(ctx, key, "synthetic native wake", started); !errors.Is(err, ErrBusy) {
		t.Fatalf("busy turn not queued: %v", err)
	}
	mu.Lock()
	active = false
	allowed = false
	mu.Unlock()
	if err := engine.Ready(ctx); !errors.Is(err, ErrRuntimePending) {
		t.Fatalf("unsafe policy still ready: %v", err)
	}
	mu.Lock()
	allowed = true
	mu.Unlock()
	if _, err := engine.Start(ctx, key, "synthetic native wake", started); err == nil || errors.Is(err, ErrBusy) || errors.Is(err, ErrRuntimeQueued) || errors.Is(err, ErrTurnFailed) {
		t.Fatalf("ambiguous admission may cause resubmission or loss: %v", err)
	}
	resumed, err := StartOpenCodeLive(ctx, settings, session)
	if err != nil {
		t.Fatal(err)
	}
	defer resumed.Close()
	turn, reply, err := resumed.Recover(ctx, key, "")
	if err != nil || turn != assistant || reply != "native committed reply" {
		t.Fatalf("idless recovery did not find committed reply: %q %q %v", turn, reply, err)
	}
	if _, err := resumed.Start(ctx, key, "synthetic native wake", started); !errors.Is(err, errOpenCodeAlreadyExists) {
		t.Fatalf("existing key admitted again: %v", err)
	}
	if err := os.WriteFile(filepath.Join(workspace, "private-fixture"), []byte("room-visible test only"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := resumed.Ready(ctx); !errors.Is(err, ErrRuntimePending) {
		t.Fatalf("nonempty workspace still ready: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if creates != 0 || posts != 1 || interrupts != 0 {
		t.Fatalf("live binding changed native session: create=%d prompt=%d interrupt=%d", creates, posts, interrupts)
	}
}
