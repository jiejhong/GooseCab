// Package mentionbridge connects the protected Gateway mention inbox to an
// explicitly configured existing session. It does not start a session.
package mentionbridge

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"

	"github.com/google/uuid"
	"github.com/jiejhong/GooseCab/internal/agent/localtransport"
	"github.com/jiejhong/GooseCab/internal/protocol"
)

type Binding struct {
	GatewayURL string
	RoomID     string
	AgentID    string
	SessionID  string
	// Set once to the last room sequence before activation and preserve across
	// reconnects. An explicit zero is appropriate only for a new, empty room.
	ActivationSeq *int64
}

// Notice contains only display text and the metadata needed to route and
// correlate it. It grants no authority to execute what the sender writes.
type Notice struct {
	Key       string
	SessionID string
	RoomID    string
	EventID   string
	Sender    protocol.Actor
	Text      string
}

// Session is an adapter for a pre-authorized existing session. Accept must
// durably accept a notice at most once by Key, including across restarts, and
// return success for an already accepted key. A transient failure must not be
// reported as acceptance. Reply retrieves the stable plain-text result for that
// same accepted key without restarting the session or processing the notice again.
type Session interface {
	Accept(context.Context, Notice) error
	Reply(ctx context.Context, sessionID, key string) (string, error)
}

type Bridge struct {
	client  *localtransport.PullClient
	binding Binding
	after   int64
	session Session
}

// Connect explicitly opts in to processing for one protected room, recipient
// and session. Neither the Gateway nor the task Worker enables this by default.
func Connect(ctx context.Context, binding Binding, token string, session Session) (*Bridge, error) {
	if session == nil || binding.ActivationSeq == nil || *binding.ActivationSeq < 0 ||
		strings.TrimSpace(binding.SessionID) == "" {
		return nil, errors.New("session bridge requires a bound session and activation sequence")
	}
	client, err := localtransport.DialGatewayRoom(ctx, binding.GatewayURL, binding.RoomID, binding.AgentID, token)
	if err != nil {
		return nil, err
	}
	return &Bridge{client: client, binding: binding, after: *binding.ActivationSeq, session: session}, nil
}

func (b *Bridge) Close() error { return b.client.Close() }

// Step long-polls for one notice and completes its reply. Call it serially.
// If interrupted, reconnect with the same binding and adapter. The Gateway
// returns the unfinished notice with a new delivery proof, even after receipt.
func (b *Bridge) Step(ctx context.Context) (bool, error) {
	result, err := b.client.NextSessionMention(ctx, b.after)
	if err != nil || len(result.Page.Events) == 0 {
		return false, err
	}
	event := result.Page.Events[0]
	if event.CausationID != "" || event.Actor.ID == "" ||
		(event.Actor.Kind != "human" && event.Actor.Kind != "agent") ||
		event.Actor == (protocol.Actor{Kind: "agent", ID: b.binding.AgentID}) {
		return false, errors.New("session bridge rejected an invalid mention sender or reply")
	}
	payload, ok := event.Payload.(map[string]any)
	body, _ := payload["text"].(string)
	if !ok || strings.TrimSpace(body) == "" {
		return false, errors.New("session bridge rejected a mention without text")
	}

	// A binding and source event yield stable identifiers on every reconnect.
	scope, _ := json.Marshal([]string{b.binding.RoomID, b.binding.AgentID, b.binding.SessionID, event.EventID})
	key := sha256.Sum256(scope)
	notice := Notice{
		Key: hex.EncodeToString(key[:]), SessionID: b.binding.SessionID, RoomID: b.binding.RoomID,
		EventID: event.EventID, Sender: event.Actor, Text: body,
	}
	if err := b.session.Accept(ctx, notice); err != nil {
		return false, errors.New("bound session did not confirm mention acceptance")
	}
	if err := b.client.ConfirmLocalRoomPage(ctx, *result.Receipt); err != nil {
		return false, err
	}
	reply, err := b.session.Reply(ctx, b.binding.SessionID, notice.Key)
	if err != nil || strings.TrimSpace(reply) == "" {
		return false, errors.New("bound session has no confirmed reply")
	}

	// Gateway mention replies use the UUIDv4 wire format.
	var messageID uuid.UUID
	copy(messageID[:], key[:])
	messageID[6] = messageID[6]&0x0f | 0x40
	messageID[8] = messageID[8]&0x3f | 0x80
	_, err = b.client.SendMentionReply(ctx, protocol.MentionReply{
		EventID: event.EventID, MessageID: messageID.String(), Text: reply,
	})
	return err == nil, err
}
