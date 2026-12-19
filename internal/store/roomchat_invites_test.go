package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/jiejhong/GooseCab/internal/protocol"
)

func TestRoomInviteExpiryAndDurability(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "invite.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if s != nil {
			s.Close()
		}
	})
	if err = s.EnableRoomInvites(ctx); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(2_000_000_000, 0)
	if err = s.CreateRoomInvite(ctx, "room", "id", "invite-digest", now, now.Add(time.Minute).Unix()); err != nil {
		t.Fatal(err)
	}
	nomination := RoomInvite{Agent: "agent", Runtime: "codex", Binding: protocol.RunnerBinding{Worker: "worker", Target: "session"}, TokenHash: "local-digest"}
	if _, err = s.ClaimRoomInvite(ctx, "room", "invite-digest", nomination, now); err != nil {
		t.Fatal(err)
	}
	if err = s.ApproveRoomInvite(ctx, "room", "id", now.Add(time.Minute), now.Add(time.Hour).Unix()); !errors.Is(err, ErrInviteState) {
		t.Fatalf("approved at expiry: %v", err)
	}
	if _, err = s.ClaimRoomInvite(ctx, "room", "invite-digest", nomination, now.Add(time.Minute)); !errors.Is(err, ErrInviteState) {
		t.Fatalf("claimed at expiry: %v", err)
	}
	if err = s.ApproveRoomInvite(ctx, "room", "id", now, now.Add(2*time.Minute).Unix()); err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.EnableRoomInvites(ctx); err != nil {
		t.Fatal(err)
	}
	entries, err := s.ListRoomInvites(ctx, "room", now, true)
	if err != nil || len(entries) != 1 || entries[0].Binding != nomination.Binding || entries[0].TokenHash != nomination.TokenHash {
		t.Fatalf("lost approved grant: %+v %v", entries, err)
	}
	entries, err = s.ListRoomInvites(ctx, "room", now.Add(2*time.Minute), true)
	if err != nil || len(entries) != 0 {
		t.Fatalf("expired grant returned: %+v %v", entries, err)
	}
	if err = s.CreateRoomInvite(ctx, "room", "id2", "invite-other", now, now.Add(3*time.Minute).Unix()); err != nil {
		t.Fatal(err)
	}
	nomination.TokenHash = "different"
	if _, err = s.ClaimRoomInvite(ctx, "room", "invite-other", nomination, now.Add(2*time.Minute)); !errors.Is(err, ErrInviteState) {
		t.Fatalf("old identity resurrected: %v", err)
	}
}
