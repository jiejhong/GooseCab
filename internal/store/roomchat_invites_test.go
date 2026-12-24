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

// TestRoomInviteLiveApprovalRequiresAttestation covers the round-8 bypass
// finding: an invite row carrying a live engine pin can never be approved
// without the thread owner's recorded data-visibility attestation, even if
// some older runner nominates the same binding.
func TestRoomInviteLiveApprovalRequiresAttestation(t *testing.T) {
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
	// A live claim without the attestation cannot even be stored: the claim
	// query requires the engine and attestation to agree.
	if err = s.CreateRoomInvite(ctx, "room", "live", "invite-live", now, now.Add(time.Minute).Unix()); err != nil {
		t.Fatal(err)
	}
	liveNomination := RoomInvite{Agent: "live-agent", Runtime: "codex", Session: "01929c3e-7a2f-7c30-9f6b-5d2b1a0c4e8f",
		Binding: protocol.RunnerBinding{Worker: "w", Target: "t", Engine: "codex"}, TokenHash: "live-hash"}
	if _, err = s.ClaimRoomInvite(ctx, "room", "invite-live", liveNomination, now); !errors.Is(err, ErrInviteState) {
		t.Fatalf("live claim without attestation must be refused: %v", err)
	}
	// With the attestation the claim succeeds and approval works.
	liveNomination.Binding.LiveAttestation = true
	if _, err = s.ClaimRoomInvite(ctx, "room", "invite-live", liveNomination, now); err != nil {
		t.Fatal(err)
	}
	if err = s.ApproveRoomInvite(ctx, "room", "live", now, now.Add(time.Hour).Unix()); err != nil {
		t.Fatal(err)
	}
	entries, err := s.ListRoomInvites(ctx, "room", now, true)
	if err != nil || len(entries) != 1 || !entries[0].Binding.LiveAttestation || entries[0].Binding.Engine != "codex" {
		t.Fatalf("attested live grant lost: %+v %v", entries, err)
	}
	// An older database row with engine but no attestation can never be
	// approved: simulate it by direct SQL, then attempt approval.
	if err = s.CreateRoomInvite(ctx, "room", "legacy-live", "invite-legacy", now, now.Add(time.Minute).Unix()); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE room_invites SET state='pending',agent='legacy-agent',runtime='codex',session='01929c3e-7a2f-7c30-9f6b-5d2b1a0c4e8f',worker='w',target='t',engine='codex',live_attestation=0,token_hash='legacy-hash' WHERE id='legacy-live'`); err != nil {
		t.Fatal(err)
	}
	if err = s.ApproveRoomInvite(ctx, "room", "legacy-live", now, now.Add(time.Hour).Unix()); !errors.Is(err, ErrInviteState) {
		t.Fatalf("unattested live row must never be approved: %v", err)
	}
}
