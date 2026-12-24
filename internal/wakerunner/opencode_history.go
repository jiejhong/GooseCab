package wakerunner

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

type openCodeText struct {
	Text                  string
	Files, Agents, Skills []json.RawMessage
}

func (t openCodeText) conversationOnly() bool {
	return len(t.Files)+len(t.Agents)+len(t.Skills) == 0
}

type openCodeInput struct {
	Type, Delivery string
	Payload        openCodeText
}

func (i openCodeInput) matches(prompt string) bool {
	return i.Type == "user" && i.Delivery == "queue" && i.Payload.conversationOnly() && i.Payload.Text == prompt
}

type openCodeInboxItem struct {
	ID, SessionID string
	openCodeInput
}

func (i openCodeInboxItem) matches(session, id, prompt string) bool {
	return i.ID == id && i.SessionID == session && i.openCodeInput.matches(prompt)
}

type openCodeMessage struct {
	ID, Type, Agent, Finish, Outcome string
	openCodeText
	Model   openCodeModel
	Error   json.RawMessage
	Time    struct{ Completed int64 }
	Content []struct{ Type, Text string }
}

func validOpenCodeMessage(id string) bool {
	return strings.HasPrefix(id, "msg_") && openCodeID.MatchString(id)
}

var errOpenCodeAlreadyExists = errors.New("OpenCode input already exists in session history")

func (r *OpenCode) checkIdle(ctx context.Context, messageID string) error {
	var active struct{ Data map[string]json.RawMessage }
	if err := r.json(ctx, http.MethodGet, "/api/session/active", nil, &active); err != nil {
		return err
	}
	inbox, err := r.inbox(ctx)
	if err != nil {
		return err
	}
	if active.Data == nil {
		return errors.New("OpenCode did not report active sessions")
	}
	if active.Data[r.session] != nil || len(inbox) != 0 {
		if r.live {
			// A prior admission with this delivery's ID must be recovered,
			// not retried as an unrelated busy owner turn.
			for _, item := range inbox {
				if item.ID == messageID {
					return errOpenCodeAlreadyExists
				}
			}
			_, exists, err := r.projectedMessage(ctx, messageID)
			if err != nil {
				return err
			}
			if exists {
				return errOpenCodeAlreadyExists
			}
			return ErrBusy
		}
		return errors.New("OpenCode session must be idle with an empty inbox before a wake")
	}
	_, exists, err := r.projectedMessage(ctx, messageID)
	if err != nil {
		return err
	}
	if exists {
		return errOpenCodeAlreadyExists
	}
	return nil
}

func (r *OpenCode) inbox(ctx context.Context) ([]openCodeInboxItem, error) {
	var inbox struct{ Data []openCodeInboxItem }
	if err := r.json(ctx, http.MethodGet, r.sessionPath()+"/inbox", nil, &inbox); err != nil {
		return nil, err
	}
	if inbox.Data == nil {
		return nil, errors.New("OpenCode did not report its session inbox")
	}
	return inbox.Data, nil
}

func (r *OpenCode) projectedMessage(ctx context.Context, id string) (openCodeMessage, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	var message struct{ Data openCodeMessage }
	res, err := r.request(ctx, http.MethodGet, r.sessionPath()+"/message/"+url.PathEscape(id), nil, true)
	if err != nil {
		return message.Data, false, err
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusNotFound {
		return message.Data, false, nil
	}
	if res.StatusCode != http.StatusOK || json.NewDecoder(io.LimitReader(res.Body, 128<<10)).Decode(&message) != nil || message.Data.ID != id {
		return message.Data, false, errors.New("OpenCode did not return the requested projected message")
	}
	return message.Data, true, nil
}

// The v2 standalone server projects conversation rows even when it does not
// retain event payloads. Use the exact delivered user as the boundary and
// verify the following step and idle marker in server-provided sequence order.
func (r *OpenCode) recoverProjection(ctx context.Context, messageID, turn string) (string, string, error) {
	marker := wakeMarker(strings.TrimPrefix(messageID, "msg_"))
	message, exists, err := r.projectedMessage(ctx, messageID)
	if err != nil {
		return "", "", ErrRuntimePending
	}
	if !exists {
		pending, err := r.inbox(ctx)
		if err != nil {
			return "", "", ErrRuntimePending
		}
		for _, item := range pending {
			if item.ID != messageID {
				continue
			}
			if item.SessionID != r.session || item.Type != "user" || item.Delivery != "queue" ||
				!item.Payload.conversationOnly() || !strings.HasPrefix(item.Payload.Text, marker) {
				return "", "", errOpenCodeUnsafe
			}
			return "", "", ErrRuntimePending
		}
		// Delivery may have promoted the item between the two reads.
		message, exists, err = r.projectedMessage(ctx, messageID)
		if err != nil {
			return "", "", ErrRuntimePending
		}
		if !exists {
			if r.live {
				// Ambiguous admission cannot justify resubmission. Keep
				// recovery pending until the journal budget is exhausted.
				return "", "", ErrRuntimePending
			}
			return "", "", ErrTurnFailed
		}
	}
	if message.Type != "user" || !message.conversationOnly() || !strings.HasPrefix(message.Text, marker) {
		return "", "", errOpenCodeUnsafe
	}

	messages, err := r.messagesAfter(ctx, message)
	if err != nil {
		return "", "", err
	}
	var step openCodeMessage
	for _, message := range messages {
		switch message.Type {
		case "assistant":
			if step.ID != "" || !validOpenCodeMessage(message.ID) || (turn != "" && message.ID != turn) ||
				message.Agent != r.settings.Agent || message.Model != r.model {
				return "", "", errOpenCodeUnsafe
			}
			step = message
			for _, content := range step.Content {
				if content.Type != "text" && content.Type != "reasoning" {
					return "", "", errOpenCodeUnsafe
				}
			}
		case "idle":
			if message.Outcome != "succeeded" || step.ID == "" || step.Finish != "stop" || step.Time.Completed <= 0 ||
				(len(step.Error) != 0 && string(step.Error) != "null") {
				return "", "", ErrTurnFailed
			}
			var reply strings.Builder
			for _, content := range step.Content {
				if content.Type == "text" {
					if reply.Len()+len(content.Text) > 4096 {
						return "", "", errOpenCodeUnsafe
					}
					reply.WriteString(content.Text)
				}
			}
			if strings.TrimSpace(reply.String()) == "" {
				return "", "", ErrTurnFailed
			}
			if err := r.Ready(ctx); err != nil {
				return "", "", ErrRuntimePending
			}
			return step.ID, reply.String(), nil
		default:
			return "", "", errOpenCodeUnsafe
		}
	}
	return "", "", ErrRuntimePending
}

func (r *OpenCode) messagesAfter(ctx context.Context, input openCodeMessage) ([]openCodeMessage, error) {
	var messages []openCodeMessage
	seen := make(map[string]bool)
	query := url.Values{"limit": {"24"}, "order": {"desc"}}
	for range 12 {
		var page struct {
			Data   []openCodeMessage
			Cursor struct{ Next string }
		}
		if err := r.json(ctx, http.MethodGet, r.sessionPath()+"/message?"+query.Encode(), nil, &page); err != nil {
			return nil, ErrRuntimePending
		}
		for _, message := range page.Data {
			if !validOpenCodeMessage(message.ID) || seen[message.ID] {
				return nil, errOpenCodeUnsafe
			}
			seen[message.ID] = true
			if message.ID == input.ID {
				if message.Type != input.Type || message.Text != input.Text || !message.conversationOnly() {
					return nil, errOpenCodeUnsafe
				}
				slices.Reverse(messages)
				return messages, nil
			}
			messages = append(messages, message)
		}
		if len(page.Data) == 0 || page.Cursor.Next == "" {
			break
		}
		query.Del("order")
		query.Set("cursor", page.Cursor.Next)
	}
	return nil, ErrRuntimePending
}
