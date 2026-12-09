package store

import (
	"context"
	"testing"
	"time"
)

func TestWakeIdempotentLeaseAndStatus(t *testing.T) {
	s, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	w := Wake{WakeID: "w1", RoomID: "r", EventID: "e", TargetAgent: "a", Payload: map[string]any{"text": "hi"}}
	if err := s.EnqueueWake(context.Background(), w); err != nil {
		t.Fatal(err)
	}
	if err := s.EnqueueWake(context.Background(), w); err != nil {
		t.Fatal(err)
	}
	ws, err := s.LeaseWakes(context.Background(), "a", 10, time.Minute)
	if err != nil || len(ws) != 1 {
		t.Fatalf("lease=%v len=%d", err, len(ws))
	}
	if err := s.UpdateWakeStatus(context.Background(), "w1", "completed"); err != nil {
		t.Fatal(err)
	}
	ws, err = s.PendingWakes(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	if len(ws) != 0 {
		t.Fatalf("completed wake still pending")
	}
}
