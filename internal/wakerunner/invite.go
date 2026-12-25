package wakerunner

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/jiejhong/GooseCab/internal/protocol"
)

// AwaitCodexInvite activates a locally held, fresh credential only after the
// named room owner approves. The raw credential never appears in the invitation
// request, and redirects cannot move the invite or digest to another host.
func AwaitCodexInvite(ctx context.Context, client *http.Client, link, origin, room, agent, token, session string, binding protocol.RunnerBinding, pending func()) error {
	return AwaitRuntimeInvite(ctx, client, link, origin, room, agent, token, session, "codex", binding, pending)
}

// AwaitRuntimeInvite nominates an explicit runtime and session (or the
// synthetic marker for muse-desktop); the approved response must match exactly.
func AwaitRuntimeInvite(ctx context.Context, client *http.Client, link, origin, room, agent, token, session, runtime string, binding protocol.RunnerBinding, pending func()) error {
	base, err := url.Parse(origin)
	if err != nil || base.Scheme != "https" || base.Hostname() == "" || base.User != nil || base.EscapedPath() != "" ||
		base.RawQuery != "" || base.ForceQuery || base.Fragment != "" || base.String() != origin || len(token) < 32 {
		return errors.New("invalid protected Gateway or invitation credential")
	}
	u, err := url.Parse(link)
	if err != nil || u.Scheme != base.Scheme || u.Host != base.Host || u.User != nil || u.EscapedPath() != "/room-chat/invite" || u.RawQuery != "" || u.ForceQuery {
		return errors.New("invite URL is not for the configured Gateway")
	}
	query, err := url.ParseQuery(u.Fragment)
	if err != nil || len(query) != 2 || len(query["room_id"]) != 1 || len(query["invite"]) != 1 || query.Get("room_id") != room || len(query.Get("invite")) != 43 {
		return errors.New("invite URL is not for the configured room")
	}
	sum := sha256.Sum256([]byte(token))
	raw, err := json.Marshal(map[string]any{"action": "claim", "invite": query.Get("invite"), "agent": agent, "runtime": runtime,
		"binding": binding, "session": session, "token_sha256": hex.EncodeToString(sum[:])})
	if err != nil {
		return err
	}
	base.Path = "/api/room-chat/invites/claim"
	base.RawQuery = url.Values{"room_id": {room}}.Encode()
	if client == nil {
		client = http.DefaultClient
	}
	h := *client
	h.Timeout = 8 * time.Second
	h.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	for {
		var result struct {
			Room   string `json:"room_id"`
			Scope  string `json:"scope"`
			Invite struct {
				State   string                 `json:"state"`
				Agent   string                 `json:"agent"`
				Runtime string                 `json:"runtime"`
				Session string                 `json:"session"`
				Binding protocol.RunnerBinding `json:"binding"`
			} `json:"invite"`
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, base.String(), bytes.NewReader(raw))
		if err != nil {
			return ErrDenied
		}
		req.Header.Set("Content-Type", "application/json")
		res, err := h.Do(req)
		if err == nil {
			status := res.StatusCode
			if status == http.StatusOK {
				if json.NewDecoder(io.LimitReader(res.Body, 8192)).Decode(&result) != nil {
					_ = res.Body.Close()
					return ErrUnavailable
				}
			}
			_ = res.Body.Close()
			if status == http.StatusOK {
				v := result.Invite
				if result.Room != room || result.Scope != "wake_reply" || v.Agent != agent || v.Runtime != runtime || v.Session != session || v.Binding != binding {
					return ErrDenied
				}
				switch v.State {
				case "approved":
					return nil
				case "pending":
					if pending != nil {
						pending()
						pending = nil
					}
				default:
					return ErrDenied
				}
			} else if status < 500 {
				return ErrDenied
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}
