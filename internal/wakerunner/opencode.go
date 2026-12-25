package wakerunner

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// This API is versioned separately from the older /session (v1) API.
// Standalone v2.0.29 servers stream events and persist the message projection.
const OpenCodeVersion = "2.0.29"

var (
	openCodeID      = regexp.MustCompile(`^[a-zA-Z0-9_.-]{1,128}$`)
	openCodeWakeKey = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

type OpenCodeSettings struct {
	Origin, Password, Workspace, Agent, Provider, Model string
}

type openCodeModel struct {
	Provider string `json:"providerID"`
	ID       string `json:"id"`
	Variant  string `json:"variant"`
}

type openCodeRule struct {
	Action   string `json:"action"`
	Resource string `json:"resource"`
	Effect   string `json:"effect"`
}

var openCodeDenyAll = openCodeRule{Action: "*", Resource: "*", Effect: "deny"}

type OpenCode struct {
	client   *http.Client
	settings OpenCodeSettings
	session  string
	model    openCodeModel
	live     bool
}

type openCodeSession struct {
	ID          string         `json:"id"`
	Agent       string         `json:"agent"`
	Parent      string         `json:"parentID"`
	Model       openCodeModel  `json:"model"`
	Permissions []openCodeRule `json:"permissions"`
	Location    struct {
		Directory   string `json:"directory"`
		WorkspaceID string `json:"workspaceID"`
	} `json:"location"`
}

// StartOpenCode probes an operator-provisioned, isolated OpenCode instance.
// It optionally creates a dedicated deny-all session without sending a prompt.
func StartOpenCode(ctx context.Context, settings OpenCodeSettings, session string) (*OpenCode, error) {
	return startOpenCode(ctx, settings, session, false)
}

// StartOpenCodeLive attaches to an existing operator-owned v2 server session.
// It never creates a session, modifies its settings or interrupts owner work.
// The Gateway separately requires the room owner's approval and the local
// operator's explicit data visibility attestation for the exact session ID.
func StartOpenCodeLive(ctx context.Context, settings OpenCodeSettings, session string) (*OpenCode, error) {
	if !ValidOpenCodeSession(session) {
		return nil, errors.New("OpenCode native live binding requires an existing session ID")
	}
	return startOpenCode(ctx, settings, session, true)
}

func startOpenCode(ctx context.Context, settings OpenCodeSettings, session string, live bool) (*OpenCode, error) {
	settings.Origin = strings.TrimSuffix(settings.Origin, "/")
	origin, err := url.Parse(settings.Origin)
	if err != nil || origin.Scheme != "http" || origin.User != nil || origin.Port() == "" || origin.Path != "" ||
		origin.RawQuery != "" || origin.ForceQuery || origin.Fragment != "" || !net.ParseIP(origin.Hostname()).IsLoopback() ||
		len(settings.Password) < 24 || !filepath.IsAbs(settings.Workspace) || !openCodeID.MatchString(settings.Agent) ||
		strings.TrimSpace(settings.Provider) == "" || strings.TrimSpace(settings.Model) == "" {
		return nil, errors.New("OpenCode requires an authenticated loopback server, a dedicated workspace, and an explicit Agent and model")
	}
	if session != "" && !validOpenCodeSession(session) {
		return nil, errors.New("invalid saved OpenCode session ID")
	}
	workspace, err := filepath.EvalSymlinks(settings.Workspace)
	if err != nil {
		return nil, errors.New("could not resolve OpenCode workspace")
	}
	settings.Workspace = workspace
	r := &OpenCode{
		settings: settings, session: session, live: live, model: openCodeModel{Provider: settings.Provider, ID: settings.Model, Variant: "default"},
		client: &http.Client{
			Transport:     &http.Transport{DialContext: (&net.Dialer{Timeout: 3 * time.Second}).DialContext, ResponseHeaderTimeout: 8 * time.Second},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
	ready := false
	defer func() {
		if !ready {
			r.Close()
		}
	}()
	if err = r.probeWorkspace(); err != nil {
		return nil, err
	}
	if err = r.probeServer(ctx); err != nil {
		return nil, err
	}
	if session == "" {
		var result struct {
			Data openCodeSession `json:"data"`
		}
		input := map[string]any{
			"title": "GooseCab reply-only", "location": map[string]string{"directory": settings.Workspace},
			"agent": settings.Agent, "model": r.model, "permissions": []openCodeRule{openCodeDenyAll},
		}
		if err = r.json(ctx, http.MethodPost, "/api/session", input, &result); err != nil {
			return nil, err
		}
		if !validOpenCodeSession(result.Data.ID) {
			return nil, errors.New("OpenCode did not return a dedicated session ID")
		}
		r.session = result.Data.ID
	}
	if err = r.probeSession(ctx); err != nil {
		return nil, err
	}
	stream, err := r.subscribe(ctx)
	if err != nil {
		return nil, err
	}
	stream.close()
	ready = true
	return r, nil
}

func ValidOpenCodeSession(s string) bool {
	return len(s) > len("ses_") && strings.HasPrefix(s, "ses_") && openCodeID.MatchString(s)
}

func validOpenCodeSession(s string) bool { return ValidOpenCodeSession(s) }

func (r *OpenCode) Close()              { r.client.CloseIdleConnections() }
func (r *OpenCode) ThreadID() string    { return r.session }
func (r *OpenCode) sessionPath() string { return "/api/session/" + r.session }

func (r *OpenCode) request(ctx context.Context, method, path string, input any, auth bool) (*http.Response, error) {
	var body io.Reader
	if input != nil {
		payload, err := json.Marshal(input)
		if err != nil {
			return nil, err
		}
		body = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, method, r.settings.Origin+path, body)
	if err != nil {
		return nil, err
	}
	if input != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if path == "/api/event" {
		req.Header.Set("Accept", "text/event-stream")
	}
	if auth {
		req.SetBasicAuth("opencode", r.settings.Password)
	}
	res, err := r.client.Do(req)
	if err != nil {
		return nil, errors.New("OpenCode loopback request failed")
	}
	return res, nil
}

func (r *OpenCode) json(ctx context.Context, method, path string, input, out any) error {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	res, err := r.request(ctx, method, path, input, true)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("OpenCode %s %s returned HTTP %d", method, strings.Split(path, "?")[0], res.StatusCode)
	}
	if out != nil && json.NewDecoder(io.LimitReader(res.Body, 128<<10)).Decode(out) != nil {
		return errors.New("OpenCode returned invalid JSON")
	}
	return nil
}

// OpenCode evaluates the last matching rule. A deny-only suffix through a
// wildcard deny blocks every action, even if the server appends narrower denies.
func openCodeAgentDeniesAll(rules []openCodeRule) bool {
	for i := len(rules) - 1; i >= 0; i-- {
		rule := rules[i]
		if rule.Effect != "deny" {
			return false
		}
		if rule == openCodeDenyAll {
			return true
		}
	}
	return false
}

// Native mode does not opt an arbitrary project workspace into room data.
// The operator must keep the selected workspace exclusively room-visible.
func (r *OpenCode) probeWorkspace() error {
	if !r.live {
		return nil
	}
	info, err := os.Lstat(r.settings.Workspace)
	if err != nil || !info.IsDir() || info.Mode().Perm() != 0700 {
		return errors.New("OpenCode live workspace must be a private 0700 directory")
	}
	entries, err := os.ReadDir(r.settings.Workspace)
	if err != nil || len(entries) != 0 {
		return errors.New("OpenCode live workspace must remain empty")
	}
	return nil
}

func (r *OpenCode) probeServer(ctx context.Context) error {
	// Recheck after a server restart or an operator configuration change.
	authCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	challenge, err := r.request(authCtx, http.MethodGet, "/api/session", nil, false)
	if err != nil {
		return err
	}
	challenge.Body.Close()
	if challenge.StatusCode != http.StatusUnauthorized {
		return errors.New("OpenCode server did not enforce authentication")
	}
	var info struct {
		Version string   `json:"version"`
		URLs    []string `json:"urls"`
	}
	if err := r.json(ctx, http.MethodGet, "/api/info", nil, &info); err != nil {
		return err
	}
	if info.Version != OpenCodeVersion {
		return fmt.Errorf("OpenCode protocol requires server version %s", OpenCodeVersion)
	}
	if len(info.URLs) == 0 {
		return errors.New("OpenCode did not report an isolated listener")
	}
	matchesOrigin := false
	for _, raw := range info.URLs {
		advertised, err := url.Parse(raw)
		if err != nil || advertised.Scheme != "http" || !net.ParseIP(advertised.Hostname()).IsLoopback() {
			return errors.New("OpenCode advertised a non-loopback listener")
		}
		if strings.TrimSuffix(raw, "/") == r.settings.Origin {
			matchesOrigin = true
		}
	}
	if r.live && !matchesOrigin {
		return errors.New("OpenCode server did not advertise the bound loopback origin")
	}
	location := "?" + url.Values{"location[directory]": {r.settings.Workspace}}.Encode()
	path := "/api/agent/" + url.PathEscape(r.settings.Agent) + location
	var agent struct {
		Data struct {
			ID          string         `json:"id"`
			Mode        string         `json:"mode"`
			Permissions []openCodeRule `json:"permissions"`
		} `json:"data"`
	}
	if err := r.json(ctx, http.MethodGet, path, nil, &agent); err != nil {
		return err
	}
	if agent.Data.ID != r.settings.Agent || agent.Data.Mode != "primary" || !openCodeAgentDeniesAll(agent.Data.Permissions) {
		return errors.New("OpenCode did not confirm a primary Agent with a deny-all suffix")
	}
	var mcp struct {
		Data []struct{} `json:"data"`
	}
	if err := r.json(ctx, http.MethodGet, "/api/mcp"+location, nil, &mcp); err != nil {
		return err
	}
	if mcp.Data == nil || len(mcp.Data) != 0 {
		return errors.New("OpenCode reply profile must have zero configured MCP servers")
	}
	var plugins struct {
		Data []struct {
			Source struct {
				Type string `json:"type"`
			} `json:"source"`
		} `json:"data"`
	}
	if err := r.json(ctx, http.MethodGet, "/api/plugin"+location, nil, &plugins); err != nil {
		return err
	}
	if plugins.Data == nil {
		return errors.New("OpenCode did not report its plugin inventory")
	}
	for _, plugin := range plugins.Data {
		if plugin.Source.Type != "builtin" {
			return errors.New("OpenCode reply profile must have only built-in plugins")
		}
	}
	return nil
}

func (r *OpenCode) probeSession(ctx context.Context) error {
	var session struct {
		Data openCodeSession `json:"data"`
	}
	if err := r.json(ctx, http.MethodGet, r.sessionPath(), nil, &session); err != nil {
		return err
	}
	s := session.Data
	if s.ID != r.session || s.Parent != "" || s.Location.Directory != r.settings.Workspace || s.Location.WorkspaceID != "" ||
		s.Agent != r.settings.Agent || s.Model != r.model || len(s.Permissions) != 1 || s.Permissions[0] != openCodeDenyAll {
		return errors.New("OpenCode session binding, model or deny-all permissions changed")
	}
	return nil
}

func (r *OpenCode) Ready(ctx context.Context) error {
	err := r.probeWorkspace()
	if err == nil {
		err = r.probeServer(ctx)
	}
	if err == nil {
		err = r.probeSession(ctx)
	}
	if err != nil && r.live {
		// An unavailable or unsafe runtime must not register nor claim work.
		// Retry checks of the same immutable binding without replacing it.
		return fmt.Errorf("%w: %v", ErrRuntimePending, err)
	}
	return err
}

func (r *OpenCode) Start(ctx context.Context, key, text string, started func(string) error) (string, error) {
	if !openCodeWakeKey.MatchString(key) {
		return "", ErrTurnFailed
	}
	if err := r.Ready(ctx); err != nil {
		if r.live {
			return "", fmt.Errorf("%w: %v", ErrRuntimeQueued, err)
		}
		return "", err
	}
	stream, err := r.subscribe(ctx)
	if err != nil {
		if r.live {
			return "", fmt.Errorf("%w: %v", ErrRuntimeQueued, err)
		}
		return "", err
	}
	defer stream.close()

	messageID := "msg_" + key
	if err := r.checkIdle(ctx, messageID); err != nil {
		// A key found in history is not evidence that nothing started:
		// preserve the starting journal and recover that exact input.
		if r.live && !errors.Is(err, errOpenCodeAlreadyExists) && !errors.Is(err, ErrBusy) {
			return "", fmt.Errorf("%w: %v", ErrRuntimeQueued, err)
		}
		return "", err
	}
	prompt := wakeMarker(key) + text
	input := map[string]any{"id": messageID, "text": prompt, "delivery": "queue", "resume": true}
	var admission struct {
		Data openCodeInboxItem `json:"data"`
	}
	if err = r.json(ctx, http.MethodPost, r.sessionPath()+"/prompt", input, &admission); err != nil {
		return "", err
	}
	if !admission.Data.matches(r.session, messageID, prompt) {
		return "", errOpenCodeUnsafe
	}

	// The live feed is already subscribed when the input enters the inbox. The
	// committed assistant projection supplies the same identity after a restart.
	turn, err := r.liveTurn(stream, messageID, prompt, started)
	if err == nil {
		_, reply, readErr := r.recoverProjection(ctx, messageID, turn)
		return reply, readErr
	}
	if !r.live && (ctx.Err() != nil || errors.Is(err, errOpenCodeUnsafe)) {
		interruptCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = r.json(interruptCtx, http.MethodPost, r.sessionPath()+"/interrupt", nil, nil)
	}
	return "", err
}

func (r *OpenCode) Recover(ctx context.Context, key, turn string) (string, string, error) {
	if !openCodeWakeKey.MatchString(key) {
		return "", "", ErrTurnFailed
	}
	if err := r.Ready(ctx); err != nil {
		return "", "", ErrRuntimePending
	}
	return r.recoverProjection(ctx, "msg_"+key, turn)
}

var errOpenCodeUnsafe = fmt.Errorf("%w: OpenCode reported a foreign input, changed policy or non-conversation action", ErrTurnFailed)

type openCodeEvent struct {
	Kind    string `json:"type"`
	ID      string `json:"id"`
	Durable *struct {
		Aggregate string `json:"aggregateID"`
		Seq       int64  `json:"seq"`
	} `json:"durable"`
	Location *struct {
		Directory   string `json:"directory"`
		WorkspaceID string `json:"workspaceID"`
	} `json:"location"`
	Data json.RawMessage `json:"data"`
}

type openCodeStream struct {
	body    io.ReadCloser
	cancel  context.CancelFunc
	scanner *bufio.Scanner
	count   int
}

func (r *OpenCode) subscribe(ctx context.Context) (*openCodeStream, error) {
	subCtx, cancel := context.WithCancel(ctx)
	timeout := time.AfterFunc(8*time.Second, cancel)
	res, err := r.request(subCtx, http.MethodGet, "/api/event", nil, true)
	if err != nil {
		timeout.Stop()
		cancel()
		return nil, err
	}
	mimeType, _, _ := mime.ParseMediaType(res.Header.Get("Content-Type"))
	if res.StatusCode != http.StatusOK || mimeType != "text/event-stream" {
		timeout.Stop()
		cancel()
		res.Body.Close()
		return nil, errors.New("OpenCode live event stream unavailable")
	}
	scan := bufio.NewScanner(res.Body)
	scan.Buffer(make([]byte, 16<<10), 256<<10)
	stream := &openCodeStream{body: res.Body, cancel: cancel, scanner: scan}
	connected, err := stream.next()
	if !timeout.Stop() || err != nil || connected.Kind != "server.connected" {
		stream.close()
		return nil, errors.New("OpenCode event stream did not confirm subscription")
	}
	return stream, nil
}

func (s *openCodeStream) close() {
	s.cancel()
	_ = s.body.Close()
}

func (s *openCodeStream) next() (openCodeEvent, error) {
	var data []byte
	for s.scanner.Scan() {
		line := s.scanner.Text()
		if field, value, ok := strings.Cut(line, ":"); ok && field == "data" {
			if len(data)+len(value) > 256<<10 {
				return openCodeEvent{}, errors.New("OpenCode event is too large")
			}
			data = append(data, strings.TrimPrefix(value, " ")...)
			data = append(data, '\n')
			continue
		}
		if line != "" || len(data) == 0 {
			continue
		}
		s.count++
		var event openCodeEvent
		if s.count > 50000 || json.Unmarshal(data, &event) != nil || event.Kind == "" {
			return event, errors.New("OpenCode live event cannot be decoded")
		}
		return event, nil
	}
	if s.scanner.Err() != nil {
		return openCodeEvent{}, errors.New("OpenCode event stream disconnected")
	}
	return openCodeEvent{}, io.EOF
}

func (r *OpenCode) liveTurn(stream *openCodeStream, messageID, prompt string, started func(string) error) (string, error) {
	var enqueued, executing, delivered bool
	var turn string
	sequence := int64(-1)
	for {
		event, err := stream.next()
		if err != nil {
			return "", err
		}
		if !strings.HasPrefix(event.Kind, "session.") {
			continue
		}
		var scope struct{ SessionID string }
		if err := json.Unmarshal(event.Data, &scope); err != nil {
			return "", errors.New("OpenCode live session event cannot be decoded")
		}
		if scope.SessionID != r.session && (event.Durable == nil || event.Durable.Aggregate != r.session) {
			continue
		}
		if scope.SessionID != r.session || (event.Location != nil &&
			(event.Location.Directory != r.settings.Workspace || event.Location.WorkspaceID != "")) {
			return "", errOpenCodeUnsafe
		}
		if event.Durable != nil {
			if event.Durable.Aggregate != r.session || event.Durable.Seq <= sequence {
				return "", errOpenCodeUnsafe
			}
			sequence = event.Durable.Seq
		}
		var data struct {
			InboxID, AssistantMessageID, Agent string
			Model                              openCodeModel
			Item                               openCodeInput
		}
		switch event.Kind {
		case "session.inbox.enqueued", "session.inbox.delivered", "session.step.started":
			if json.Unmarshal(event.Data, &data) != nil {
				return "", errOpenCodeUnsafe
			}
		}
		switch event.Kind {
		case "session.inbox.enqueued":
			if event.Durable == nil || enqueued || data.InboxID != messageID || !data.Item.matches(prompt) {
				return "", errOpenCodeUnsafe
			}
			enqueued = true
		case "session.execution.started":
			if event.Durable == nil || !enqueued || executing || !openCodeID.MatchString(event.ID) {
				return "", errOpenCodeUnsafe
			}
			executing = true
		case "session.inbox.delivered":
			if event.Durable == nil || !executing || delivered || data.InboxID != messageID {
				return "", errOpenCodeUnsafe
			}
			delivered = true
		case "session.step.started":
			if event.Durable == nil || !delivered || turn != "" || !validOpenCodeMessage(data.AssistantMessageID) ||
				data.Agent != r.settings.Agent || data.Model != r.model {
				return "", errOpenCodeUnsafe
			}
			turn = data.AssistantMessageID
			if err = started(turn); err != nil {
				return "", err
			}
		case "session.execution.succeeded":
			if event.Durable == nil || turn == "" {
				return "", errOpenCodeUnsafe
			}
			return turn, nil
		case "session.inbox.cancelled", "session.execution.failed", "session.execution.interrupted", "session.step.failed":
			return "", ErrTurnFailed
		default:
			if strings.HasPrefix(event.Kind, "session.tool.") || strings.HasPrefix(event.Kind, "session.shell.") ||
				event.Kind == "session.skill.activated" || event.Kind == "session.permissions" || event.Kind == "session.moved" ||
				event.Kind == "session.agent.selected" || event.Kind == "session.model.selected" ||
				event.Kind == "session.inbox.delivery.changed" || strings.HasPrefix(event.Kind, "session.revert.") {
				return "", errOpenCodeUnsafe
			}
		}
	}
}
