//go:build linux

package wakerunner

import (
	"context"
	"errors"
	"fmt"

	"github.com/jiejhong/GooseCab/internal/claudechannel"
)

// ClaudeLive directly addresses the native, opt-in Claude Code Channel. It
// stages inbound events for manual review, never sends them itself, and only
// accepts an explicitly released reply from the channel's exact wake receipt.
// The Channels protocol has no provider turn ID: channel_<wake key> is the
// durable local correlation ID, not a claimed native turn identifier.
type ClaudeLive struct{ state, session string }

func ClaudeThreadUUID(id string) bool { return claudechannel.ValidateSession(id) }

func StartClaudeLive(ctx context.Context, state, session string) (*ClaudeLive, error) {
	if !claudechannel.ValidateSession(session) {
		return nil, errors.New("invalid Claude session UUID")
	}
	r := &ClaudeLive{state: state, session: session}
	if err := r.Ready(ctx); err != nil {
		return nil, err
	}
	return r, nil
}
func (r *ClaudeLive) ThreadID() string { return r.session }
func (r *ClaudeLive) Close()           {}
func (r *ClaudeLive) Ready(ctx context.Context) error {
	_, err := claudechannel.Call(ctx, r.state, r.session, "ready", "", "", "")
	if errors.Is(err, claudechannel.ErrPending) {
		return ErrRuntimeQueued
	}
	return err
}
func (r *ClaudeLive) Start(ctx context.Context, key, text string, started func(string) error) (string, error) {
	v, err := claudechannel.Call(ctx, r.state, r.session, "stage", key, text, "")
	if errors.Is(err, claudechannel.ErrBusy) {
		return "", ErrBusy
	}
	if err != nil {
		return "", fmt.Errorf("%w: channel staging unconfirmed", ErrRuntimePending)
	}
	if v == nil {
		return "", ErrRuntimePending
	}
	// Staging is NOT a native turn. Do not call started until a human has
	// approved the exact reply (Recover returns the durable channel receipt).
	// Stage response contains no native turn identity and never denotes success.
	return "", ErrRuntimePending
}
func (r *ClaudeLive) Recover(ctx context.Context, key, turn string) (string, string, error) {
	v, err := claudechannel.Call(ctx, r.state, r.session, "result", key, "", "")
	if errors.Is(err, claudechannel.ErrRejected) {
		return "", "", ErrTurnFailed
	}
	if err != nil {
		return "", "", ErrRuntimePending
	}
	if v == nil {
		return "", "", ErrRuntimePending
	}
	if turn != "" && turn != v.Receipt {
		return "", "", ErrTurnFailed
	}
	switch v.Status {
	case "released":
		return v.Receipt, v.Reply, nil
	case "rejected":
		return "", "", ErrTurnFailed
	default:
		return "", "", ErrRuntimePending
	}
}
