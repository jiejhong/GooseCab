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
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// This API is versioned separately from the older /session (v1) API.
// The implementation uses v2.0.29's durable session log, not the volatile feed.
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
}

type openCodeSession struct {
	ID          string         `json:"id"`
	Agent       string         `json:"agent"`
	Parent      string         `json:"parentID"`
	Model       openCodeModel  `json:"model"`
	Permissions []openCodeRule `json:"permissions"`
	Location    struct {
		Directory string `json:"directory"`
	} `json:"location"`
}

// StartOpenCode probes an operator-provisioned, isolated OpenCode instance.
// It optionally creates a dedicated deny-all session without sending a prompt.
func StartOpenCode(ctx context.Context, settings OpenCodeSettings, session string) (*OpenCode, error) {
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
		settings: settings, session: session, model: openCodeModel{Provider: settings.Provider, ID: settings.Model, Variant: "default"},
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
	log, err := r.log(ctx, false)
	if err != nil {
		return nil, err
	}
	defer log.body.Close()
	for {
		event, err := log.next()
		if err == io.EOF {
			return nil, errors.New("OpenCode did not confirm the replay watermark")
		}
		if err != nil {
			return nil, err
		}
		if event.Kind == "log.synced" {
			ready = true
			return r, nil
		}
	}
}

func validOpenCodeSession(s string) bool {
	return strings.HasPrefix(s, "ses_") && openCodeID.MatchString(s)
}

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
	if strings.Contains(path, "/log?") {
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
	for _, raw := range info.URLs {
		advertised, err := url.Parse(raw)
		if err != nil || advertised.Scheme != "http" || !net.ParseIP(advertised.Hostname()).IsLoopback() {
			return errors.New("OpenCode advertised a non-loopback listener")
		}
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
	if s.ID != r.session || s.Parent != "" || s.Location.Directory != r.settings.Workspace ||
		s.Agent != r.settings.Agent || s.Model != r.model || len(s.Permissions) != 1 || s.Permissions[0] != openCodeDenyAll {
		return errors.New("OpenCode session binding, model or deny-all permissions changed")
	}
	return nil
}

func (r *OpenCode) Ready(ctx context.Context) error {
	if err := r.probeServer(ctx); err != nil {
		return err
	}
	return r.probeSession(ctx)
}

func (r *OpenCode) Start(ctx context.Context, key, text string, started func(string) error) (string, error) {
	if !openCodeWakeKey.MatchString(key) {
		return "", ErrTurnFailed
	}
	if err := r.Ready(ctx); err != nil {
		return "", err
	}
	var active struct {
		Data map[string]json.RawMessage `json:"data"`
	}
	if err := r.json(ctx, http.MethodGet, "/api/session/active", nil, &active); err != nil {
		return "", err
	}
	if active.Data == nil || active.Data[r.session] != nil {
		return "", errors.New("OpenCode session must be idle before a wake")
	}
	log, err := r.log(ctx, true)
	if err != nil {
		return "", err
	}
	defer log.body.Close()
	// Establish the replay-to-live boundary before admitting this message.
	// A reused input identity is reconciled read-only by Recover.
	messageID := "msg_" + key
	for {
		event, err := log.next()
		if err != nil {
			return "", err
		}
		if event.Data.Inbox == messageID {
			return "", errors.New("OpenCode input already exists in session history")
		}
		if event.Kind == "log.synced" {
			break
		}
	}
	var result struct {
		Data struct {
			ID       string `json:"id"`
			Session  string `json:"sessionID"`
			Type     string `json:"type"`
			Delivery string `json:"delivery"`
		} `json:"data"`
	}
	input := map[string]any{"id": messageID, "text": wakeMarker(key) + text, "delivery": "queue", "resume": true}
	if err = r.json(ctx, http.MethodPost, r.sessionPath()+"/prompt", input, &result); err != nil {
		return "", err
	}
	if result.Data.ID != messageID || result.Data.Session != r.session || result.Data.Type != "user" || result.Data.Delivery != "queue" {
		return "", errors.New("OpenCode did not acknowledge the exact queued input")
	}
	// Interrupt only our bound session on cancellation or a forbidden event.
	// A dropped transport is recovered by reading the durable log.
	_, reply, err := r.result(log, messageID, "", started, false)
	if ctx.Err() != nil || errors.Is(err, errOpenCodeUnsafe) {
		interruptCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = r.json(interruptCtx, http.MethodPost, r.sessionPath()+"/interrupt", nil, nil)
	}
	return reply, err
}

func (r *OpenCode) Recover(ctx context.Context, key, turn string) (string, string, error) {
	if !openCodeWakeKey.MatchString(key) {
		return "", "", ErrTurnFailed
	}
	log, err := r.log(ctx, false)
	if err != nil {
		return "", "", ErrRuntimePending
	}
	defer log.body.Close()
	return r.result(log, "msg_"+key, turn, nil, true)
}

var errOpenCodeUnsafe = fmt.Errorf("%w: OpenCode reported a foreign input, changed policy or non-conversation action", ErrTurnFailed)

type openCodeEvent struct {
	Kind      string `json:"type"`
	Aggregate string `json:"aggregateID"`
	ID        string `json:"id"`
	Durable   struct {
		Aggregate string `json:"aggregateID"`
		Seq       int64  `json:"seq"`
	} `json:"durable"`
	Data struct {
		Session   string        `json:"sessionID"`
		Inbox     string        `json:"inboxID"`
		Assistant string        `json:"assistantMessageID"`
		Agent     string        `json:"agent"`
		Model     openCodeModel `json:"model"`
		Item      struct {
			Type     string `json:"type"`
			Delivery string `json:"delivery"`
			Payload  struct {
				Text string `json:"text"`
			} `json:"payload"`
		} `json:"item"`
		Finish string `json:"finish"`
		Text   string `json:"text"`
	} `json:"data"`
}

type openCodeLog struct {
	body    io.ReadCloser
	scanner *bufio.Scanner
	session string
	count   int
	seq     int64
}

func (r *OpenCode) log(ctx context.Context, follow bool) (*openCodeLog, error) {
	path := "/api/experimental/session/" + r.session + "/log?follow=" + fmt.Sprint(follow)
	res, err := r.request(ctx, http.MethodGet, path, nil, true)
	if err != nil {
		return nil, err
	}
	mimeType, _, _ := mime.ParseMediaType(res.Header.Get("Content-Type"))
	if res.StatusCode != http.StatusOK || mimeType != "text/event-stream" {
		res.Body.Close()
		return nil, errors.New("OpenCode durable session event stream unavailable")
	}
	scan := bufio.NewScanner(res.Body)
	scan.Buffer(make([]byte, 16<<10), 256<<10)
	return &openCodeLog{body: res.Body, scanner: scan, session: r.session, seq: -1}, nil
}

func (l *openCodeLog) next() (openCodeEvent, error) {
	var data []byte
	for l.scanner.Scan() {
		line := l.scanner.Text()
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
		l.count++
		var event openCodeEvent
		if l.count > 50000 || json.Unmarshal(data, &event) != nil || event.Kind == "" {
			return event, errors.New("OpenCode replay cannot be verified")
		}
		if event.Kind == "log.synced" {
			if event.Aggregate != l.session {
				return event, errOpenCodeUnsafe
			}
			return event, nil
		}
		if event.Durable.Aggregate != l.session || event.Data.Session != l.session || event.Durable.Seq <= l.seq {
			return event, errOpenCodeUnsafe
		}
		l.seq = event.Durable.Seq
		return event, nil
	}
	if err := l.scanner.Err(); err != nil {
		return openCodeEvent{}, errors.New("OpenCode log disconnected")
	}
	return openCodeEvent{}, io.EOF
}

func (r *OpenCode) result(log *openCodeLog, messageID, previousTurn string, started func(string) error, replay bool) (string, string, error) {
	var admitted, delivered, finished, synced bool
	var turn, assistant, reply string
	for {
		event, err := log.next()
		if err != nil {
			if !replay || errors.Is(err, errOpenCodeUnsafe) {
				return "", "", err
			}
			if !synced || admitted {
				return "", "", ErrRuntimePending
			}
			return "", "", ErrTurnFailed
		}
		switch event.Kind {
		case "log.synced":
			synced = true
		case "session.execution.started":
			if delivered {
				return "", "", errOpenCodeUnsafe
			}
			turn = event.ID
		case "session.inbox.enqueued":
			if event.Data.Inbox == messageID {
				item := event.Data.Item
				if admitted || item.Type != "user" || item.Delivery != "queue" ||
					!strings.HasPrefix(item.Payload.Text, wakeMarker(strings.TrimPrefix(messageID, "msg_"))) {
					return "", "", errOpenCodeUnsafe
				}
				admitted = true
			} else if admitted {
				return "", "", errOpenCodeUnsafe
			}
		case "session.inbox.cancelled":
			if event.Data.Inbox == messageID {
				return "", "", ErrTurnFailed
			}
		case "session.inbox.delivered":
			if event.Data.Inbox != messageID {
				if admitted {
					return "", "", errOpenCodeUnsafe
				}
				continue
			}
			if delivered || !admitted || !openCodeID.MatchString(turn) || (previousTurn != "" && previousTurn != turn) {
				return "", "", errOpenCodeUnsafe
			}
			delivered = true
		case "session.step.started":
			if !delivered {
				continue
			}
			if assistant != "" || !openCodeID.MatchString(event.Data.Assistant) ||
				event.Data.Agent != r.settings.Agent || event.Data.Model != r.model {
				return "", "", errOpenCodeUnsafe
			}
			assistant = event.Data.Assistant
			if started != nil {
				if err = started(turn); err != nil {
					return "", "", err
				}
			}
		case "session.text.ended":
			if !delivered {
				continue
			}
			if event.Data.Assistant != assistant || assistant == "" || len(reply)+len(event.Data.Text) > 4096 {
				return "", "", errOpenCodeUnsafe
			}
			reply += event.Data.Text
		case "session.step.ended":
			if delivered {
				finished = assistant != "" && event.Data.Assistant == assistant && event.Data.Finish == "stop"
			}
		case "session.execution.succeeded":
			if delivered {
				if !finished || strings.TrimSpace(reply) == "" {
					return "", "", ErrTurnFailed
				}
				return turn, reply, nil
			}
			turn = ""
		case "session.execution.failed", "session.execution.interrupted", "session.step.failed":
			if delivered {
				return "", "", ErrTurnFailed
			}
			turn = ""
		default:
			if admitted && (strings.HasPrefix(event.Kind, "session.tool.") ||
				strings.HasPrefix(event.Kind, "session.shell.") || event.Kind == "session.skill.activated" ||
				event.Kind == "session.permissions" || event.Kind == "session.moved" ||
				event.Kind == "session.agent.selected" || event.Kind == "session.model.selected") {
				return "", "", errOpenCodeUnsafe
			}
		}
	}
}
