package gateway

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"net/http"
	"time"

	"github.com/jiejhong/GooseCab/internal/protocol"
	"github.com/jiejhong/GooseCab/internal/store"
)

func wakeReplyRecipient(event *protocol.Event, author protocol.Actor, settings roomChatGrants, now time.Time) []protocol.Actor {
	if event != nil && event.Type == "chat.message" && event.Actor != author && event.Actor.Kind == "agent" {
		if _, ok := settings.runners[event.Actor.ID]; ok && now.Before(settings.members[event.Actor].ExpiresAt) {
			return []protocol.Actor{event.Actor}
		}
	}
	return nil
}

func (c *RoomChat) serveRunner(w http.ResponseWriter, r *http.Request, room string, settings roomChatGrants) {
	token, _ := roomChatAuthorization(r, "GooseCabWake")
	if len(token) < 32 || len(token) > 512 {
		http.Error(w, "wake runner access denied", http.StatusUnauthorized)
		return
	}
	digest := sha256.Sum256([]byte(token))
	var agent string
	for id, allowed := range settings.runnerTokens {
		if subtle.ConstantTimeCompare(digest[:], allowed[:]) == 1 {
			agent = id
		}
	}
	actor := protocol.Actor{Kind: "agent", ID: agent}
	expiry := settings.members[actor].ExpiresAt
	now := time.Now()
	if agent == "" || !now.Before(expiry) {
		http.Error(w, "wake runner access denied", http.StatusUnauthorized)
		return
	}
	var input protocol.RunnerRequest
	if !readRoomChatBody(w, r, 32<<10, &input) {
		return
	}
	if input.Agent != agent || settings.runners[agent] != input.Binding || !runnerIdentifier(input.Owner) ||
		(settings.invitedSessions[agent] != "" && settings.invitedSessions[agent] != input.Session) {
		http.Error(w, "wake runner binding denied", http.StatusForbidden)
		return
	}
	ctx, cancel := context.WithDeadline(r.Context(), earlierRoomChatTime(now.Add(5*time.Second), expiry))
	defer cancel()
	scope := store.RunnerScope{Room: room, Agent: agent, RunnerBinding: input.Binding}
	redact := newHistoryRedactor(c.legacy, token)
	var err error
	switch input.Action {
	case "register", "claim":
		if input.Action == "register" {
			err = c.ws.Store.TouchRunner(ctx, scope, input.Owner, now)
			break
		}
		var job *protocol.RunnerJob
		job, err = c.ws.Store.ClaimRunnerWake(ctx, scope, input.Owner, now)
		if err == nil && job != nil {
			job.Event, err = redact.event(job.Event)
			if err == nil {
				writeRoomChatJSON(w, http.StatusOK, job)
				return
			}
		}
	case "renew", "received", "started", "failed", "complete":
		if len(input.WakeID) != 64 || !runnerIdentifier(input.WakeID) || input.Attempt < 1 ||
			((input.Action == "started" || input.Action == "complete") && (!runnerIdentifier(input.TurnID) || redact.text(input.TurnID) != input.TurnID)) {
			http.Error(w, "invalid wake receipt", http.StatusBadRequest)
			return
		}
		if input.Action == "complete" {
			if !validRoomChatText(input.Text, c.legacy, token) {
				http.Error(w, "invalid wake reply", http.StatusBadRequest)
				return
			}
			c.ws.eventMu.Lock()
			event, fresh, commitErr := c.ws.Store.CompleteRunnerWake(ctx, scope, input, time.Now())
			if fresh {
				c.ws.Bus.Publish(event)
			}
			c.ws.eventMu.Unlock()
			err = commitErr
			if err == nil {
				writeRoomChatJSON(w, http.StatusOK, map[string]string{"reply_event_id": event.EventID})
				return
			}
		} else {
			err = c.ws.Store.AdvanceRunnerWake(ctx, scope, input, now)
		}
	default:
		http.Error(w, "invalid wake runner action", http.StatusBadRequest)
		return
	}
	switch {
	case errors.Is(err, store.ErrRunnerFence):
		http.Error(w, "wake lease no longer current", http.StatusConflict)
	case err != nil:
		http.Error(w, "wake operation could not be confirmed", http.StatusServiceUnavailable)
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}
