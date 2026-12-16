package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/jiejhong/GooseCab/internal/protocol"
)

func TestRunnerWakeFenceAndCommitRecovery(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "wake.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if err = s.EnableTrackedMentions(ctx); err != nil {
		t.Fatal(err)
	}
	scope := RunnerScope{Room: "trial", Agent: "agent", RunnerBinding: protocol.RunnerBinding{Worker: "worker", Target: "target"}}
	agent := protocol.Actor{Kind: "agent", ID: "agent"}
	event := protocol.Event{RoomID: scope.Room, EventID: "original", Type: "chat.message", Actor: protocol.Actor{Kind: "human", ID: "sender"},
		Payload: map[string]string{"text": "synthetic wake"}}
	if err = s.AppendTrackedRoomChat(ctx, &event, []protocol.Actor{agent}, "", map[string]protocol.RunnerBinding{agent.ID: scope.RunnerBinding}); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 1, 1, 12, 0, 0, 1, time.UTC)
	if err = s.TouchRunner(ctx, scope, "old", now); err != nil {
		t.Fatal(err)
	}
	job, err := s.ClaimRunnerWake(ctx, scope, "old", now)
	if err != nil || job == nil {
		t.Fatalf("initial claim: %+v %v", job, err)
	}
	old := protocol.RunnerRequest{Owner: "old", WakeID: job.ID, Attempt: job.Attempt, Action: "received"}
	if err = s.AdvanceRunnerWake(ctx, scope, old, now); err != nil {
		t.Fatal(err)
	}
	old.Action, old.TurnID = "started", "turn-a"
	if err = s.AdvanceRunnerWake(ctx, scope, old, now); err != nil {
		t.Fatal(err)
	}
	edge := now.Add(RunnerLease - time.Nanosecond)
	if err = s.TouchRunner(ctx, scope, "replacement", edge); !errors.Is(err, ErrRunnerFence) {
		t.Fatalf("premature takeover within same second: %v", err)
	}
	edge = edge.Add(time.Nanosecond)
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.TouchRunner(ctx, scope, "replacement", edge); err != nil {
		t.Fatal(err)
	}
	next, err := s.ClaimRunnerWake(ctx, scope, "replacement", edge)
	if err != nil || next == nil || next.ID != job.ID || next.Attempt != job.Attempt+1 || next.TurnID != "turn-a" || next.State != "started" {
		t.Fatalf("unexpected recovery: %+v %v", next, err)
	}
	old.Action = "received"
	if err = s.AdvanceRunnerWake(ctx, scope, old, edge); !errors.Is(err, ErrRunnerFence) {
		t.Fatalf("late receipt accepted: %v", err)
	}
	old.Text = "lost old owner"
	if _, _, err = s.CompleteRunnerWake(ctx, scope, old, edge); !errors.Is(err, ErrRunnerFence) {
		t.Fatalf("late reply accepted: %v", err)
	}
	current := old
	current.Owner, current.Attempt, current.Text = "replacement", next.Attempt, "one synthetic reply"
	saved, fresh, err := s.CompleteRunnerWake(ctx, scope, current, edge)
	if err != nil || !fresh || saved.CausationID != event.EventID {
		t.Fatalf("no committed reply: %+v %t %v", saved, fresh, err)
	}
	again, fresh, err := s.CompleteRunnerWake(ctx, scope, current, edge.Add(RunnerLease))
	if err != nil || fresh || again.EventID != saved.EventID || again.Seq != saved.Seq {
		t.Fatalf("lost response created a second reply: %+v %t %v", again, fresh, err)
	}
	history, err := s.EventsAfter(ctx, scope.Room, 0)
	if err != nil || len(history) != 2 {
		t.Fatalf("want original and one reply, got %+v %v", history, err)
	}
}
