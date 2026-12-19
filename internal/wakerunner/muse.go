package wakerunner

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
)

const museSchema = "sha256:33703b4303bfe0605a52bb2b29607a34709f1cc25acc4e429b320079c97759d2"
const museModel = "meta"
const museCanary = "GooseCab reply-only local admission canary. Reply with fixture text."
const museFixtureReply = "GooseCab isolated Muse admission confirmed."

type MuseSettings struct{ Binary, Workspace, State, Model, APIKey string }
type museMessage struct {
	ID      int             `json:"id,omitempty"`
	JSONRPC string          `json:"jsonrpc"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   json.RawMessage `json:"error,omitempty"`
}
type museItem struct{ Kind, TurnID, CommandID, Text, MessagePhase, Status string }
type museEvent struct {
	SessionID string   `json:"sessionId"`
	TurnID    string   `json:"turnId"`
	Terminal  string   `json:"terminal"`
	Item      museItem `json:"item"`
}
type museBinding struct{ Session, Model string }
type museReceipt struct{ Key, Command, Turn, Reply, Session, Model string }
type museSession struct {
	ID         string `json:"sessionId"`
	Model      string `json:"modelId"`
	Provider   string `json:"providerId"`
	Workspace  string `json:"workspaceRoot"`
	ActiveTurn string `json:"activeTurnId"`
}
type Muse struct {
	binding   museBinding
	workspace string
	state     string
	guard     *museEgress
	cmd       *exec.Cmd
	stdin     io.WriteCloser
	enc       *json.Encoder
	messages  chan museMessage
	seq       int
	closed    chan struct{}
	stop      func()
}

func museUUID() string           { return uuid.Must(uuid.NewV7()).String() }
func (m *Muse) ThreadID() string { return m.binding.Session }
func (m *Muse) Close()           { m.stop(); <-m.closed }
func (m *Muse) write(ctx context.Context, method string, id int, args any) error {
	data, err := json.Marshal(args)
	if err != nil {
		return err
	}
	if args == nil {
		data = nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- m.enc.Encode(museMessage{ID: id, JSONRPC: "2.0", Method: method, Params: data}) }()
	select {
	case err := <-done:
		return err
	case <-deadline.Done():
		m.stop()
		<-done
		return deadline.Err()
	}
}
func (m *Muse) next(ctx context.Context) (museMessage, error) {
	select {
	case x, ok := <-m.messages:
		if !ok {
			return museMessage{}, ErrRuntimeLost
		}
		return x, nil
	case <-ctx.Done():
		return museMessage{}, ctx.Err()
	}
}
func (m *Muse) call(ctx context.Context, method string, args, out any, event func(museMessage) error) error {
	m.seq++
	id := m.seq
	if err := m.write(ctx, method, id, args); err != nil {
		return ErrRuntimeLost
	}
	for {
		x, err := m.next(ctx)
		if err != nil {
			return err
		}
		if x.ID == id && x.Method == "" {
			if len(x.Error) > 0 || len(x.Result) == 0 {
				return fmt.Errorf("Muse rejected %s", method)
			}
			if out != nil {
				return json.Unmarshal(x.Result, out)
			}
			return nil
		}
		if x.ID != 0 || x.Method == "" || museForbiddenEvent(x.Method) {
			return ErrRuntimeLost
		}
		if event != nil {
			if err := event(x); err != nil {
				return err
			}
		}
	}
}
func museForbiddenEvent(s string) bool {
	return strings.HasPrefix(s, "approval/") || strings.HasPrefix(s, "tool/") ||
		strings.HasPrefix(s, "plugin/") || strings.HasPrefix(s, "mcpServer/") ||
		strings.HasPrefix(s, "userInput/")
}

// openMusePipe wires a launched, isolated connection and verifies the identity
// using a synthetic turn that cannot reach the configured upstream provider.
func openMusePipe(ctx, lifetime context.Context, cmd *exec.Cmd, workspace, state string, b museBinding, resume bool, guard *museEgress, quit func()) (_ *Muse, retErr error) {
	life, cancel := context.WithCancel(lifetime)
	m := &Muse{binding: b, workspace: workspace, state: state, guard: guard, cmd: cmd, messages: make(chan museMessage, 64), closed: make(chan struct{})}
	m.stop = func() {
		cancel()
		quit()
		if m.stdin != nil {
			_ = m.stdin.Close()
		}
	}
	var err error
	m.stdin, err = cmd.StdinPipe()
	if err != nil {
		m.stop()
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		m.stop()
		return nil, err
	}
	cmd.Stderr = io.Discard
	if err = cmd.Start(); err != nil {
		m.stop()
		return nil, err
	}
	go func() {
		defer close(m.closed)
		defer close(m.messages)
		defer cmd.Wait()
		scan := bufio.NewScanner(stdout)
		scan.Buffer(make([]byte, 64<<10), 512<<10)
		for scan.Scan() {
			var x museMessage
			if json.Unmarshal(scan.Bytes(), &x) != nil || x.JSONRPC != "2.0" {
				_ = cmd.Process.Kill()
				return
			}
			select {
			case m.messages <- x:
			case <-life.Done():
				_ = cmd.Process.Kill()
				return
			}
		}
	}()
	m.enc = json.NewEncoder(m.stdin)
	defer func() {
		if retErr != nil {
			m.Close()
		}
	}()
	var init struct {
		ServerInfo struct{ Name, Version string } `json:"serverInfo"`
		Schema     struct {
			Version            int
			Fingerprint        string
			CompatibilityEpoch int
		} `json:"schema"`
		Experimental bool     `json:"experimentalApi"`
		Granted      []string `json:"grantedCapabilities"`
	}
	if err = m.call(ctx, "initialize", map[string]any{"clientInfo": map[string]string{"name": "goosecab_wake", "version": "1.0.0"}}, &init, nil); err != nil || init.ServerInfo.Name != "muse" || init.ServerInfo.Version != "1.5.1" || init.Schema.Version != 1 || init.Schema.CompatibilityEpoch != 2 || init.Schema.Fingerprint != museSchema || init.Experimental || init.Granted == nil || len(init.Granted) != 0 {
		return nil, errors.New("Muse MSP identity/capabilities did not match pinned native runner")
	}
	if err = m.write(ctx, "initialized", 0, nil); err != nil {
		return nil, err
	}
	canaryID := museUUID()
	if err = m.bindSession(ctx, canaryID, false); err != nil {
		return nil, err
	}
	reply, err := m.turn(ctx, canaryID, museUUID(), museCanary, true, func(string) error { return nil })
	if err != nil || reply != museFixtureReply {
		return nil, errors.New("Muse native reply-only canary failed")
	}
	if err = m.bindSession(ctx, b.Session, resume); err != nil {
		return nil, err
	}
	return m, nil
}

func (m *Muse) bindSession(ctx context.Context, id string, resume bool) error {
	method := "session/start"
	in := map[string]any{"commandId": museUUID(), "sessionId": id}
	if resume {
		method = "session/resume"
	} else {
		in["workspaceRoot"] = m.workspace
		in["modelId"] = m.binding.Model
		in["providerId"] = museModel
		in["config"] = map[string]any{"developerPrompt": replyInstructions}
	}
	var r struct {
		Session museSession `json:"session"`
	}
	if err := m.call(ctx, method, in, &r, nil); err != nil || !m.equalSession(r.Session, id) {
		return errors.New("Muse could not prove its exclusive bound session")
	}
	return nil
}
func (m *Muse) equalSession(s museSession, id string) bool {
	return s.ID == id && s.Model == m.binding.Model && s.Provider == museModel && s.Workspace == m.workspace && s.ActiveTurn == ""
}
func (m *Muse) Ready(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var r struct {
		Session museSession `json:"session"`
	}
	if err := m.call(ctx, "session/read", map[string]any{"sessionId": m.binding.Session}, &r, nil); err != nil || !m.equalSession(r.Session, m.binding.Session) {
		return ErrRuntimeLost
	}
	return nil
}
func (m *Muse) turn(ctx context.Context, sid, command, text string, canary bool, started func(string) error) (string, error) {
	// Unique native delivery label prevents a delayed request from a prior
	// identical room message from matching the next provider turn.
	text = "GooseCab message " + command + " (reply only to the text below):\n" + text
	epoch := m.guard.begin(text, canary)
	defer m.guard.end(epoch)
	var seenStart, seenTerminal bool
	var user, answer string
	var sawUser, sawAnswer bool
	onEvent := func(x museMessage) error {
		switch x.Method {
		case "turn/started", "turn/completed", "item/completed":
		default:
			return nil
		}
		var e museEvent
		if json.Unmarshal(x.Params, &e) != nil {
			return ErrRuntimeLost
		}
		if e.SessionID != sid {
			return ErrRuntimeLost
		}
		switch x.Method {
		case "turn/started":
			if e.TurnID != command || seenStart {
				return ErrRuntimeLost
			}
			seenStart = true
			return started(command)
		case "item/completed":
			if e.Item.TurnID != command || e.Item.Status != "completed" {
				return ErrRuntimeLost
			}
			switch e.Item.Kind {
			case "userMessage":
				if sawUser || e.Item.CommandID != command {
					return ErrRuntimeLost
				}
				sawUser = true
				user = e.Item.Text
			case "agentMessage":
				if sawAnswer || e.Item.MessagePhase != "finalAnswer" {
					return ErrRuntimeLost
				}
				sawAnswer = true
				answer = e.Item.Text
			default:
				return ErrRuntimeLost
			}
		case "turn/completed":
			if e.TurnID != command || seenTerminal {
				return ErrRuntimeLost
			}
			if e.Terminal != "completed" {
				return ErrTurnFailed
			}
			seenTerminal = true
		}
		return nil
	}
	var ack struct{ CommandID, TurnID, Disposition string }
	input := map[string]any{"commandId": command, "sessionId": sid, "input": []map[string]string{{"type": "text", "text": text}}}
	if err := m.call(ctx, "turn/start", input, &ack, onEvent); err != nil {
		return "", err
	}
	if ack.CommandID != command || ack.TurnID != command || ack.Disposition != "started" {
		return "", ErrRuntimeLost
	}
	for !seenTerminal {
		x, err := m.next(ctx)
		if err != nil {
			return "", err
		}
		if x.ID != 0 || x.Method == "" || museForbiddenEvent(x.Method) {
			return "", ErrRuntimeLost
		}
		if err = onEvent(x); err != nil {
			return "", err
		}
	}
	if !seenStart || !sawUser || user != text || !sawAnswer || strings.TrimSpace(answer) == "" || len(answer) > 16384 || !m.guard.one(epoch) {
		return "", ErrRuntimeLost
	}
	return answer, nil
}
func (m *Muse) Start(ctx context.Context, key, text string, started func(string) error) (string, error) {
	if key == "" || strings.TrimSpace(text) == "" || len(text) > 16384 {
		return "", ErrTurnFailed
	}
	marker := museReceipt{Key: key, Command: museUUID(), Session: m.binding.Session, Model: m.binding.Model}
	path := m.receiptPath(key)
	if r, err := readMuseReceipt(path); err == nil && r.Key == key {
		return "", ErrRuntimeLost
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if err := WritePrivate(path, marker); err != nil {
		return "", err
	}
	answer, err := m.turn(ctx, m.binding.Session, marker.Command, text, false, func(turn string) error {
		marker.Turn = turn
		if err := WritePrivate(path, marker); err != nil {
			return err
		}
		return started(turn)
	})
	if err != nil {
		return "", err
	}
	marker.Reply = answer
	if err := WritePrivate(path, marker); err != nil {
		return "", err
	}
	return answer, nil
}
func (m *Muse) receiptPath(key string) string {
	digest := sha256.Sum256([]byte(key))
	return filepath.Join(m.state, "receipts", fmt.Sprintf("%x.json", digest))
}
func readMuseReceipt(path string) (museReceipt, error) {
	var r museReceipt
	data, err := os.ReadFile(path)
	if err != nil {
		return r, err
	}
	if json.Unmarshal(data, &r) != nil || r.Key == "" || r.Command == "" || (r.Turn != "" && r.Turn != r.Command) {
		return r, ErrRuntimeLost
	}
	return r, nil
}
func (m *Muse) Recover(_ context.Context, key, turn string) (string, string, error) {
	r, err := readMuseReceipt(m.receiptPath(key))
	if err != nil || r.Key != key || r.Session != m.binding.Session || r.Model != m.binding.Model || turn != "" && r.Turn != turn || r.Turn == "" || r.Reply == "" {
		return "", "", ErrRuntimeLost
	}
	return r.Turn, r.Reply, nil
}
