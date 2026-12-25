//go:build linux

package wakerunner

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMuseDesktopMarkerManualReview(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("private review refuses root")
	}
	ctx := context.Background()
	a := "muse_marker_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	b := "muse_marker_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	key := strings.Repeat("a", 64)
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := MuseDesktopPair(ctx, dir, a, false); !errors.Is(err, ErrDenied) {
		t.Fatal(err)
	}
	if err := MuseDesktopPair(ctx, dir, a, true); err != nil {
		t.Fatal(err)
	}
	if err := MuseDesktopPair(ctx, dir, b, true); !errors.Is(err, ErrDenied) {
		t.Fatal("rebind", err)
	}
	if _, err := StartMuseDesktop(ctx, dir, b, "agent", "https://fixture", "room"); !errors.Is(err, ErrDenied) {
		t.Fatal("wrong marker", err)
	}
	r, err := StartMuseDesktop(ctx, dir, a, "agent", "https://fixture", "room")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := StartMuseDesktop(ctx, dir, a, "agent", "https://fixture", "wrong-room"); !errors.Is(err, ErrDenied) {
		t.Fatal("scope rebind", err)
	}
	noStart := func(string) error { t.Fatal("not a native started turn"); return nil }
	if _, err := r.Start(ctx, key, "arbitrary private room text", noStart); !errors.Is(err, ErrTurnFailed) {
		t.Fatal("must reject arbitrary text", err)
	}
	if _, err := r.Start(ctx, key, "GC-MUSE-TEST-0123456789abcdef", noStart); !errors.Is(err, ErrRuntimePending) {
		t.Fatal(err)
	}
	status, err := MuseDesktopReview(ctx, dir, a, "status", "", "", "", true)
	if err != nil || status.Status != "staged" || status.Prompt != "" || status.Expected != "" {
		t.Fatal(status, err)
	}
	if _, err := MuseDesktopReview(ctx, dir, b, "dispatch", key, "", "", true); !errors.Is(err, ErrDenied) {
		t.Fatal("wrong marker accepted", err)
	}
	v, err := MuseDesktopReview(ctx, dir, a, "dispatch", key, "", "", true)
	if err != nil || v.Status != "dispatched" || !strings.Contains(v.Prompt, v.Expected) {
		t.Fatal(v, err)
	}
	if _, err := MuseDesktopReview(ctx, dir, a, "dispatch", key, "", "", true); !errors.Is(err, ErrDenied) {
		t.Fatal("republishing dispatched prompt", err)
	}
	if _, err := r.Start(ctx, strings.Repeat("b", 64), "GC-MUSE-TEST-1123456789abcdef", noStart); !errors.Is(err, ErrBusy) {
		t.Fatal("second pending wake", err)
	}
	// Restart with the same marker; a dispatched but unconfirmed receipt never
	// triggers another send and never releases an unreviewed reply.
	r, err = StartMuseDesktop(ctx, dir, a, "agent", "https://fixture", "room")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := r.Recover(ctx, key, ""); !errors.Is(err, ErrRuntimePending) {
		t.Fatal(err)
	}
	if _, err := MuseDesktopReview(ctx, dir, a, "release", key, v.Prompt, "other reply", true); !errors.Is(err, ErrDenied) {
		t.Fatal("wrong response", err)
	}
	if _, err := MuseDesktopReview(ctx, dir, a, "release", key, v.Prompt, v.Expected, false); !errors.Is(err, ErrDenied) {
		t.Fatal("no witness", err)
	}
	if _, err := MuseDesktopReview(ctx, dir, a, "release", key, v.Prompt, v.Expected, true); err != nil {
		t.Fatal(err)
	}
	id, reply, err := r.Recover(ctx, key, "")
	if err != nil || id != "marker_"+key || reply != v.Expected {
		t.Fatal(id, reply, err)
	}
	if _, _, err := r.Recover(ctx, key, "other"); !errors.Is(err, ErrTurnFailed) {
		t.Fatal(err)
	}
}
func TestMuseDesktopStateRejectsLink(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip()
	}
	ctx := context.Background()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	marker := "muse_marker_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	other := filepath.Join(dir, "other")
	if err := os.WriteFile(other, []byte("\""+marker+"\""), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(other, filepath.Join(dir, "marker.json")); err != nil {
		t.Fatal(err)
	}
	if err := MuseDesktopPair(ctx, dir, marker, true); err == nil {
		t.Fatal("symlink accepted")
	}
}
