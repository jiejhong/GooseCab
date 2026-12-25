// Package wakerunner drives one operator-bound, reply-only runtime from the
// Gateway queue. Room messages never select a runtime, session or tool.
package wakerunner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/jiejhong/GooseCab/internal/protocol"
)

var (
	ErrUnavailable    = errors.New("wake gateway unavailable")
	ErrDenied         = errors.New("wake gateway denied this binding")
	ErrLease          = errors.New("wake lease not current")
	ErrRuntimePending = errors.New("the runtime has not settled the original turn")
	ErrRuntimeLost    = errors.New("cannot confirm runtime result, resume the bound runner")
	ErrTurnFailed     = errors.New("runtime confirmed failed turn")
	// ErrRuntimeQueued marks a failure that provably happened before any
	// turn ran (for example the bound runtime could not be attached). The
	// delivery stays queued instead of being marked failed; an ambiguous
	// transport failure is never reported this way.
	ErrRuntimeQueued = errors.New("runtime unavailable before the turn started; keep queued")
)

type Client struct {
	http                     *http.Client
	url, token, owner, agent string
	binding                  protocol.RunnerBinding
	nominatedSession         string
}

func NewClient(httpClient *http.Client, origin, room, agent, token, owner string, binding protocol.RunnerBinding) (*Client, error) {
	u, err := url.Parse(origin)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" ||
		room == "" || agent == "" || len(token) < 32 || owner == "" || binding.Worker == "" || binding.Target == "" {
		return nil, errors.New("wake runner requires an HTTPS origin and complete binding")
	}
	u.Path = "/api/room-chat/runner"
	u.RawQuery = url.Values{"room_id": {room}}.Encode()
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	h := *httpClient
	h.Timeout = 8 * time.Second
	h.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Client{http: &h, url: u.String(), token: token, owner: owner, agent: agent, binding: binding}, nil
}

// BindInvitedSession adds the stable native session identifier approved by the owner.
func (c *Client) BindInvitedSession(session string) { c.nominatedSession = session }

func (c *Client) send(ctx context.Context, action string, job *protocol.RunnerJob, turn, reply string, out any) error {
	input := protocol.RunnerRequest{Binding: c.binding, Agent: c.agent, Action: action, Owner: c.owner, Session: c.nominatedSession, TurnID: turn, Text: reply}
	if job != nil {
		input.WakeID, input.Attempt = job.ID, job.Attempt
	}
	payload, err := json.Marshal(input)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "GooseCabWake "+c.token)
	req.Header.Set("Content-Type", "application/json")
	response, err := c.http.Do(req)
	if err != nil {
		return ErrUnavailable
	}
	defer response.Body.Close()
	switch response.StatusCode {
	case http.StatusNoContent:
		return nil
	case http.StatusOK:
		if out != nil && json.NewDecoder(io.LimitReader(response.Body, 128<<10)).Decode(out) != nil {
			return ErrUnavailable
		}
		return nil
	case http.StatusConflict:
		return ErrLease
	case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound:
		return ErrDenied
	default:
		return ErrUnavailable
	}
}

// Runtime is a locally selected, reply-only adapter. Native transports
// identify their actual turn; operator-mediated modes explicitly use a local
// correlation receipt (not a native turn ID). Recover never starts another turn.
type Runtime interface {
	Ready(ctx context.Context) error
	Start(ctx context.Context, key, text string, started func(string) error) (string, error)
	Recover(ctx context.Context, key, turn string) (turnID, reply string, err error)
}

type journalEntry struct {
	ID    string `json:"wake_id"`
	Turn  string `json:"turn_id,omitempty"`
	Reply string `json:"reply,omitempty"`
	Stage string `json:"stage"`
	// Queued counts pre-turn queue rollbacks so a permanently rejected
	// delivery cannot retry once per second forever. Why keeps the last
	// runtime answer so the operator sees the real reason it failed.
	Queued int    `json:"queued,omitempty"`
	Why    string `json:"why,omitempty"`
	// PendingSince records when this delivery first stayed pending after a
	// possibly-started turn, so a permanently stuck pending state (a turn
	// the daemon never finishes, an unreadable oversized history) ends in a
	// visible failure instead of blocking the queue forever. It never
	// re-runs the turn.
	PendingSince string `json:"pending_since,omitempty"`
}

// pendingBudget bounds how long a delivery may stay pending after a
// possibly-started turn whose outcome recovery cannot settle. A real turn
// is bounded by its own delivery budget; this only ends states that can
// never settle (a daemon that never finishes the turn, a history read that
// can never complete).
const pendingBudget = 30 * time.Minute

// maxQueuedRetries bounds how often a delivery that provably never started a
// turn is re-queued. After this many pre-turn rollbacks the delivery is
// reported failed with the last runtime answer instead of blocking the room's
// wake queue indefinitely. A daemon outage or a busy thread keeps its own
// pending/busy accounting and is not counted here once a turn may have run.
const maxQueuedRetries = 8

type Runner struct {
	Client  *Client
	Runtime Runtime
	Journal string
}

// Register verifies the bound runtime before acquiring or renewing the
// Gateway's registration lease. It never claims a job or starts a model turn.
// An acknowledged lease is temporary; continuing to poll with Step renews it.
func (r *Runner) Register(ctx context.Context) error {
	if err := r.Runtime.Ready(ctx); err != nil {
		return err
	}
	return r.Client.send(ctx, "register", nil, "", "", nil)
}

// Step claims at most one notice. Call it serially with a private, exclusively
// locked journal and a runtime bound to the same room/identity.
func (r *Runner) Step(ctx context.Context) (bool, error) {
	if err := r.Register(ctx); err != nil {
		return false, err
	}
	var job protocol.RunnerJob
	if err := r.Client.send(ctx, "claim", nil, "", "", &job); err != nil || job.ID == "" {
		return false, err
	}
	payload, _ := job.Event.Payload.(map[string]any)
	body, _ := payload["text"].(string)
	if job.Event.Type != "chat.message" || job.Event.EventID == "" || strings.TrimSpace(body) == "" {
		return true, r.Client.send(ctx, "failed", &job, "", "", nil)
	}
	entry, err := readJournal(r.Journal)
	if err != nil {
		return false, err
	}
	if entry.ID != job.ID {
		if job.TurnID != "" || job.State != "queued" || (entry.ID != "" && entry.Stage != "replied" && entry.Stage != "failed") {
			return true, r.Client.send(ctx, "failed", &job, "", "", nil)
		}
		entry = journalEntry{ID: job.ID, Stage: "accepted"}
		if err := WritePrivate(r.Journal, entry); err != nil {
			return false, err
		}
	}
	if entry.Stage == "failed" {
		return true, r.Client.send(ctx, "failed", &job, "", "", nil)
	}
	if err := r.Client.send(ctx, "received", &job, "", "", nil); err != nil {
		return false, err
	}
	if entry.Stage != "replied" {
		turnCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
		stopHeartbeat := r.keepLease(turnCtx, &job)
		var reply, turn string
		started := func(id string) error {
			if id == "" {
				return errors.New("runtime did not identify its turn")
			}
			entry.Turn = id
			if err := WritePrivate(r.Journal, entry); err != nil {
				return err
			}
			// The local receipt survives even if the Gateway is unreachable now.
			_ = r.Client.send(turnCtx, "started", &job, id, "", nil)
			return nil
		}
		fresh := entry.Stage == "accepted"
		switch entry.Stage {
		case "accepted":
			entry.Stage = "starting"
			if err = WritePrivate(r.Journal, entry); err == nil {
				reply, err = r.Runtime.Start(turnCtx, job.ID, body, started)
				if errors.Is(err, ErrBusy) {
					// The owner's thread is actively working. Never interrupt,
					// steer or replace it: leave the delivery queued so the
					// Gateway retries after the thread settles.
					stopHeartbeat()
					cancel()
					entry.Stage = "accepted"
					if writeErr := WritePrivate(r.Journal, entry); writeErr != nil {
						return false, writeErr
					}
					return false, ErrBusy
				}
			} else {
				stopHeartbeat()
				cancel()
				return false, err
			}
		case "starting":
			turn, reply, err = r.Runtime.Recover(turnCtx, job.ID, entry.Turn)
			if err == nil {
				entry.Turn = turn
			}
		default:
			err = errors.New("unknown wake journal stage")
		}
		stopHeartbeat()
		cancel()
		if !fresh && errors.Is(err, ErrRuntimePending) {
			// Bound the pending state: record when it started and fail it
			// visibly once it can no longer plausibly settle. The turn is
			// never re-run.
			if entry.PendingSince == "" {
				entry.PendingSince = time.Now().UTC().Format(time.RFC3339Nano)
				if writeErr := WritePrivate(r.Journal, entry); writeErr != nil {
					return false, writeErr
				}
			}
			if since, parseErr := time.Parse(time.RFC3339Nano, entry.PendingSince); parseErr == nil && time.Since(since) > pendingBudget {
				entry.Stage = "failed"
				entry.Why = "the runtime did not settle the started turn within the recovery budget; the turn was never re-run: " + err.Error()
				if writeErr := WritePrivate(r.Journal, entry); writeErr != nil {
					return false, writeErr
				}
				return true, r.Client.send(ctx, "failed", &job, "", "", nil)
			}
			return false, ErrRuntimePending
		}
		if fresh && errors.Is(err, ErrRuntimeQueued) {
			// No turn ever reached the runtime: the delivery stays queued
			// and the Gateway retries; nothing is marked failed. Only a
			// fresh delivery can roll back this way: once a turn may have
			// run, a failed recovery stays pending and is never re-run.
			// The rollback runs before the parent-context check on purpose:
			// WritePrivate is a local journal write that does not use the
			// cancelled context, and skipping it during shutdown would
			// strand the delivery in "starting" forever.
			entry.Queued++
			if entry.Queued > maxQueuedRetries {
				// A runtime that keeps refusing before any turn started is
				// not going to accept this delivery: fail it visibly with
				// the last runtime answer instead of retrying forever.
				entry.Stage = "failed"
				entry.Why = err.Error()
				if writeErr := WritePrivate(r.Journal, entry); writeErr != nil {
					return false, writeErr
				}
				return true, r.Client.send(ctx, "failed", &job, "", "", nil)
			}
			entry.Why = err.Error()
			entry.Stage = "accepted"
			if writeErr := WritePrivate(r.Journal, entry); writeErr != nil {
				return false, writeErr
			}
			return false, ErrRuntimeQueued
		}
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if fresh && err != nil && !errors.Is(err, ErrTurnFailed) {
			// The turn may have started and its outcome is unconfirmed:
			// keep the journal in "starting" so the NEXT attempt recovers
			// from persisted history and never re-runs the turn. The live
			// engine redials for every operation, so this never stops the
			// runner: report the state and let the loop retry the step.
			return false, ErrRuntimeLost
		}
		if err != nil || entry.Turn == "" || strings.TrimSpace(reply) == "" {
			entry.Stage = "failed"
			entry.PendingSince = ""
			if err := WritePrivate(r.Journal, entry); err != nil {
				return false, err
			}
			return true, r.Client.send(ctx, "failed", &job, "", "", nil)
		}
		entry.Stage, entry.Reply = "replied", strings.TrimSpace(reply)
		entry.PendingSince = ""
		if err := WritePrivate(r.Journal, entry); err != nil {
			return false, err
		}
	}
	if err := r.Client.send(ctx, "started", &job, entry.Turn, "", nil); err != nil {
		return false, err
	}
	err = r.Client.send(ctx, "complete", &job, entry.Turn, entry.Reply, nil)
	if errors.Is(err, ErrDenied) {
		entry.Stage, entry.Reply = "failed", ""
		if err := WritePrivate(r.Journal, entry); err != nil {
			return false, err
		}
		return true, r.Client.send(ctx, "failed", &job, "", "", nil)
	}
	return err == nil, err
}

func (r *Runner) keepLease(ctx context.Context, job *protocol.RunnerJob) func() {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(5 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				if r.Client.send(ctx, "register", nil, "", "", nil) == nil {
					_ = r.Client.send(ctx, "renew", job, "", "", nil)
				}
			}
		}
	}()
	return func() { cancel(); <-done }
}

func readJournal(path string) (journalEntry, error) {
	var entry journalEntry
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return entry, nil
	}
	if err != nil {
		return entry, err
	}
	err = json.Unmarshal(data, &entry)
	return entry, err
}

// WritePrivate replaces private local state only after its replacement is
// durable. Callers serialize access to a pre-existing private directory.
func WritePrivate(path string, value any) error {
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	f, err := os.CreateTemp(dir.Name(), ".wake-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if err = json.NewEncoder(f).Encode(value); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	if err = dir.Sync(); err != nil {
		return fmt.Errorf("sync wake journal directory: %w", err)
	}
	return nil
}
