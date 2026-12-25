package gateway

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"maps"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jiejhong/GooseCab/internal/protocol"
	"github.com/jiejhong/GooseCab/internal/store"
)

const roomInviteScope = "wake_reply"
const roomInviteTTL = time.Hour
const roomInviteGrantTTL = 24 * time.Hour

func newInviteSecret(n int) (string, error) {
	raw := make([]byte, n)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(raw), nil
}

func inviteHash(text string) string {
	h := sha256.Sum256([]byte(text))
	return hex.EncodeToString(h[:])
}

func (c *RoomChat) serveInviteClaim(w http.ResponseWriter, r *http.Request, room string, settings roomChatGrants) {
	var input struct {
		Invite    string                 `json:"invite"`
		Action    string                 `json:"action"`
		Agent     string                 `json:"agent,omitempty"`
		Runtime   string                 `json:"runtime,omitempty"`
		Session   string                 `json:"session,omitempty"`
		Binding   protocol.RunnerBinding `json:"binding,omitempty"`
		TokenHash string                 `json:"token_sha256,omitempty"`
	}
	if !readRoomChatBody(w, r, 4096, &input) {
		return
	}
	b, err := base64.RawURLEncoding.Strict().DecodeString(input.Invite)
	if err != nil || len(b) != 32 || len(input.Invite) != 43 {
		http.Error(w, "invalid invite", http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	now := time.Now()
	var v store.RoomInvite
	switch input.Action {
	case "preview":
		v, err = c.ws.Store.PreviewRoomInvite(ctx, room, inviteHash(input.Invite), now)
	case "claim":
		hash, hashErr := hex.DecodeString(input.TokenHash)
		// Legacy native auto-onboarding remains Codex-only. Live bindings
		// accept only the matching, explicitly supported runtime/session
		// syntax, with native data visibility attested at claim time.
		validBinding := input.Runtime == "codex" && input.Binding.Engine == "" && !input.Binding.LiveAttestation
		if input.Binding.LiveAttestation && input.Binding.Engine == input.Runtime {
			switch input.Runtime {
			case "muse-desktop":
				validBinding = protocol.ValidMuseDesktopMarker(input.Session)
			case "codex":
				validBinding = codexThreadUUID(input.Session)
			case "opencode":
				validBinding = strings.HasPrefix(input.Session, "ses_") && len(input.Session) > len("ses_")
			case "claude", "claude-stream":
				id, err := uuid.Parse(input.Session)
				validBinding = err == nil && id != uuid.Nil && id.String() == input.Session
			}
		}
		if !runnerIdentifier(input.Agent) || !validBinding || !runnerIdentifier(input.Session) || !runnerIdentifier(input.Binding.Worker) ||
			!runnerIdentifier(input.Binding.Target) || hashErr != nil || len(hash) != 32 ||
			(c.legacy != "" && (input.TokenHash == inviteHash(c.legacy) ||
				newHistoryRedactor(c.legacy, "").text(input.Agent) != input.Agent ||
				newHistoryRedactor(c.legacy, "").text(input.Session) != input.Session ||
				newHistoryRedactor(c.legacy, "").text(input.Binding.Worker) != input.Binding.Worker ||
				newHistoryRedactor(c.legacy, "").text(input.Binding.Target) != input.Binding.Target)) {
			http.Error(w, "invalid runner nomination", http.StatusBadRequest)
			return
		}
		if _, ok := settings.members[protocol.Actor{Kind: "agent", ID: input.Agent}]; ok {
			http.Error(w, "invite cannot reuse a configured agent", http.StatusConflict)
			return
		}
		if c.policy.reservedDigests[hex.EncodeToString(hash)] || hex.EncodeToString(hash) == inviteHash(c.legacy) {
			http.Error(w, "invite requires a new runner credential", http.StatusConflict)
			return
		}
		v, err = c.ws.Store.ClaimRoomInvite(ctx, room, inviteHash(input.Invite), store.RoomInvite{
			Agent: input.Agent, Runtime: input.Runtime, Session: input.Session, Binding: input.Binding, TokenHash: hex.EncodeToString(hash),
		}, now)
	default:
		http.Error(w, "invalid invite operation", http.StatusBadRequest)
		return
	}
	if !writeInviteError(w, err) {
		return
	}
	writeRoomChatJSON(w, http.StatusOK, map[string]any{"room_id": room, "scope": roomInviteScope, "invite": v})
}

func writeInviteError(w http.ResponseWriter, err error) bool {
	switch {
	case errors.Is(err, store.ErrInviteState):
		http.Error(w, "invitation no longer available", http.StatusConflict)
	case err != nil:
		http.Error(w, "invitation operation could not be confirmed", http.StatusServiceUnavailable)
	default:
		return true
	}
	return false
}

func (c *RoomChat) serveInviteOwner(w http.ResponseWriter, r *http.Request, room string, ownerExpires time.Time) {
	now := time.Now()
	if r.Method == http.MethodGet {
		items, err := c.ws.Store.ListRoomInvites(r.Context(), room, now, false)
		if !writeInviteError(w, err) {
			return
		}
		for i := range items {
			v := &items[i]
			if v.State != "approved" {
				continue
			}
			scope := store.RunnerScope{Room: room, Agent: v.Agent, RunnerBinding: v.Binding}
			v.Delivery, err = c.ws.Store.RunnerDelivery(r.Context(), scope, now)
			if !writeInviteError(w, err) {
				return
			}
			v.Replied, err = c.ws.Store.InviteRunnerReplied(r.Context(), scope)
			if !writeInviteError(w, err) {
				return
			}
		}
		writeRoomChatJSON(w, http.StatusOK, map[string]any{"invites": items})
		return
	}
	var input struct {
		Action string `json:"action"`
		ID     string `json:"id,omitempty"`
		TTL    int    `json:"ttl_seconds,omitempty"`
	}
	if !readRoomChatBody(w, r, 4096, &input) {
		return
	}
	switch input.Action {
	case "create":
		ttl := time.Duration(input.TTL) * time.Second
		if input.ID != "" || input.TTL < 60 || input.TTL > int(roomInviteTTL/time.Second) {
			http.Error(w, "invalid invite lifetime", http.StatusBadRequest)
			return
		}
		id, err := newInviteSecret(16)
		if !writeInviteError(w, err) {
			return
		}
		secret, err := newInviteSecret(32)
		if !writeInviteError(w, err) {
			return
		}
		expires := earlierRoomChatTime(now.Add(ttl), ownerExpires).Unix()
		if !writeInviteError(w, c.ws.Store.CreateRoomInvite(r.Context(), room, id, inviteHash(secret), now, expires)) {
			return
		}
		target := *c.policy.origin
		target.Path = "/room-chat/invite"
		target.Fragment = url.Values{"room_id": {room}, "invite": {secret}}.Encode()
		writeRoomChatJSON(w, http.StatusCreated, map[string]any{"id": id, "scope": roomInviteScope, "url": target.String(), "expires_at": expires})
	case "approve", "revoke":
		if !runnerIdentifier(input.ID) || input.TTL != 0 {
			http.Error(w, "invalid invite ID", http.StatusBadRequest)
			return
		}
		c.inviteMu.Lock()
		defer c.inviteMu.Unlock()
		var err error
		if input.Action == "approve" {
			err = c.ws.Store.ApproveRoomInvite(r.Context(), room, input.ID, now, earlierRoomChatTime(now.Add(roomInviteGrantTTL), ownerExpires).Unix())
		} else {
			err = c.ws.Store.RevokeRoomInvite(r.Context(), room, input.ID)
		}
		if !writeInviteError(w, err) {
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "invalid invite operation", http.StatusBadRequest)
	}
}

func (c *RoomChat) invitedGrants(w http.ResponseWriter, r *http.Request, room string, settings roomChatGrants) (roomChatGrants, bool) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	current, err := c.loadInvitedGrants(ctx, room, settings, time.Now())
	return current, writeInviteError(w, err)
}

func (c *RoomChat) loadInvitedGrants(ctx context.Context, room string, settings roomChatGrants, now time.Time) (roomChatGrants, error) {
	entries, err := c.ws.Store.ListRoomInvites(ctx, room, now, true)
	if err != nil || len(entries) == 0 {
		return settings, err
	}
	settings.members = maps.Clone(settings.members)
	settings.runners = maps.Clone(settings.runners)
	settings.runnerTokens = maps.Clone(settings.runnerTokens)
	settings.invitedSessions = make(map[string]string, len(entries))
	for _, v := range entries {
		hash, err := hex.DecodeString(v.TokenHash)
		if err != nil || len(hash) != sha256.Size {
			return settings, errors.New("invalid active invite credential")
		}
		// A live binding must carry the thread owner's recorded attestation.
		// An approve-time or older-database row without it can never become
		// an active wake grant, even if some runner nominates the same binding.
		if v.Binding.Engine != "" && !v.Binding.LiveAttestation {
			return settings, errors.New("live invite lost its data-visibility attestation")
		}
		actor := protocol.Actor{Kind: "agent", ID: v.Agent}
		if _, exists := settings.members[actor]; exists {
			continue
		}
		settings.members[actor] = RoomChatMember{ID: v.Agent, DisplayName: v.Agent, ExpiresAt: time.Unix(v.GrantExpiresAt, 0)}
		settings.runners[v.Agent] = v.Binding
		settings.runnerTokens[v.Agent] = [32]byte(hash)
		settings.invitedSessions[v.Agent] = v.Session
	}
	return settings, nil
}
