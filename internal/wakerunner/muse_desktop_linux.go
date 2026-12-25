//go:build linux

package wakerunner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/jiejhong/GooseCab/internal/protocol"
)

// MuseDesktop is a manually operated synthetic acceptance bridge. It does not
// identify a native session, automate the Windows desktop, or send raw room
// messages to Muse. Its receipts assert an operator's visible read-back only.
type MuseDesktop struct{ state, marker, agent, scope string }

type MuseDesktopReceipt struct {
	Marker   string
	Wake     string
	Receipt  string
	Status   string
	Prompt   string
	Expected string
}

func StartMuseDesktop(ctx context.Context, state, marker, agent, origin, room string) (*MuseDesktop, error) {
	if !protocol.ValidMuseDesktopMarker(marker) || agent == "" || origin == "" || room == "" {
		return nil, ErrDenied
	}
	scopeBytes := sha256.Sum256([]byte(origin + "\x00" + room + "\x00" + agent + "\x00" + marker))
	r := &MuseDesktop{state: state, marker: marker, agent: agent, scope: hex.EncodeToString(scopeBytes[:])}
	if err := museDesktopLocked(ctx, state, func() error {
		if !museDesktopBinding(state, marker) {
			return ErrDenied
		}
		var prev string
		err := museDesktopRead(state, "scope.json", &prev)
		if err == nil {
			if prev != r.scope {
				return ErrDenied
			}
			return nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return WritePrivate(filepath.Join(state, "scope.json"), r.scope)
	}); err != nil {
		return nil, err
	}
	if err := r.Ready(ctx); err != nil {
		return nil, err
	}
	return r, nil
}
func (r *MuseDesktop) validBinding() bool {
	var scope string
	return museDesktopBinding(r.state, r.marker) && museDesktopRead(r.state, "scope.json", &scope) == nil && scope == r.scope
}
func (r *MuseDesktop) ThreadID() string { return r.marker }
func (r *MuseDesktop) Close()           {}
func (r *MuseDesktop) Ready(ctx context.Context) error {
	if !protocol.ValidMuseDesktopMarker(r.marker) || r.agent == "" {
		return ErrDenied
	}
	return museDesktopLocked(ctx, r.state, func() error {
		if !r.validBinding() {
			return ErrDenied
		}
		return nil
	})
}
func (r *MuseDesktop) Start(ctx context.Context, key, text string, started func(string) error) (string, error) {
	// Raw room text is never copied to an external personal agent. This
	// acceptance-only adapter accepts just a bounded random test nonce,
	// either alone or preceded by the exact nominated agent mention.
	text = strings.TrimPrefix(text, "@"+r.agent+" ")
	const prefix = "GC-MUSE-TEST-"
	if !strings.HasPrefix(text, prefix) || !museDesktopHex(text[len(prefix):], 16) || !museDesktopHex(key, 64) {
		return "", ErrTurnFailed
	}
	h := sha256.Sum256([]byte(r.marker + "\x00" + key + "\x00" + text))
	suffix := hex.EncodeToString(h[:16])
	expected := "GC-MUSE-PONG-" + suffix
	candidate := MuseDesktopReceipt{
		Marker: r.marker, Wake: key, Receipt: "marker_" + key, Status: "staged",
		Prompt:   "Synthetic GooseCab acceptance only. In this dedicated side chat with marker " + r.marker + ", reply with exactly " + expected + ". Do not use tools or discuss other chats.",
		Expected: expected,
	}
	err := museDesktopLocked(ctx, r.state, func() error {
		if !r.validBinding() {
			return ErrDenied
		}
		var prev MuseDesktopReceipt
		e := museDesktopRead(r.state, "receipt.json", &prev)
		if e == nil {
			if prev.Marker != r.marker {
				return ErrDenied
			}
			if prev.Wake == key {
				return ErrRuntimePending
			}
			if prev.Status != "released" && prev.Status != "rejected" {
				return ErrBusy
			}
		} else if !errors.Is(e, os.ErrNotExist) {
			return e
		}
		if e := WritePrivate(filepath.Join(r.state, "receipt.json"), candidate); e != nil {
			return e
		}
		return ErrRuntimePending
	})
	return "", err
}
func (r *MuseDesktop) Recover(ctx context.Context, key, turn string) (id, reply string, err error) {
	if !museDesktopHex(key, 64) {
		return "", "", ErrTurnFailed
	}
	err = museDesktopLocked(ctx, r.state, func() error {
		if !r.validBinding() {
			return ErrDenied
		}
		var v MuseDesktopReceipt
		if e := museDesktopRead(r.state, "receipt.json", &v); e != nil {
			return ErrRuntimePending
		}
		if v.Marker != r.marker || v.Wake != key || v.Receipt != "marker_"+key {
			return ErrRuntimePending
		}
		if turn != "" && turn != v.Receipt {
			return ErrTurnFailed
		}
		switch v.Status {
		case "released":
			id, reply = v.Receipt, v.Expected
			return nil
		case "rejected":
			return ErrTurnFailed
		default:
			return ErrRuntimePending
		}
	})
	return
}

// MuseDesktopPair records an explicit visible side-chat marker. It is not proof
// of the actual desktop chat's identity and must not be shown as such.
func MuseDesktopPair(ctx context.Context, state, marker string, observed bool) error {
	if !observed || !protocol.ValidMuseDesktopMarker(marker) {
		return ErrDenied
	}
	return museDesktopLocked(ctx, state, func() error {
		var prev string
		e := museDesktopRead(state, "marker.json", &prev)
		if e == nil {
			if prev == marker {
				return nil
			}
			return ErrDenied
		}
		if !errors.Is(e, os.ErrNotExist) {
			return e
		}
		return WritePrivate(filepath.Join(state, "marker.json"), marker)
	})
}

// MuseDesktopReview is a local, explicit operator step. "dispatch" commits the
// attempt before exposing the generated safe prompt, so an ambiguous send is
// never presented for resubmission. "release" requires exact visible marker,
// assistant output and input evidence. It cannot verify this evidence without
// a supported native API; the operator must freshly observe it.
func MuseDesktopReview(ctx context.Context, state, marker, action, wake, input, reply string, observed bool) (out MuseDesktopReceipt, err error) {
	if !observed || !protocol.ValidMuseDesktopMarker(marker) {
		return out, ErrDenied
	}
	err = museDesktopLocked(ctx, state, func() error {
		if !museDesktopBinding(state, marker) {
			return ErrDenied
		}
		var v MuseDesktopReceipt
		if e := museDesktopRead(state, "receipt.json", &v); e != nil {
			return e
		}
		if v.Marker != marker || !museDesktopHex(v.Wake, 64) || v.Receipt != "marker_"+v.Wake {
			return ErrDenied
		}
		if action == "status" {
			// status cannot recover or re-present a prompt that might already
			// have been sent. The visible input can be checked with its hash.
			v.Prompt = ""
			v.Expected = ""
			out = v
			return nil
		}
		if v.Wake != wake {
			return ErrDenied
		}
		switch action {
		case "dispatch":
			if v.Status != "staged" || input != "" || reply != "" {
				return ErrDenied
			}
			v.Status = "dispatched"
		case "release":
			if v.Status != "dispatched" || input != v.Prompt || reply != v.Expected {
				return ErrDenied
			}
			v.Status = "released"
		case "reject":
			if v.Status != "staged" && v.Status != "dispatched" {
				return ErrDenied
			}
			v.Status = "rejected"
		default:
			return ErrDenied
		}
		if e := WritePrivate(filepath.Join(state, "receipt.json"), v); e != nil {
			return e
		}
		if action != "dispatch" {
			v.Prompt = ""
			v.Expected = ""
		}
		out = v
		return nil
	})
	return
}
func museDesktopHex(x string, n int) bool {
	if len(x) != n {
		return false
	}
	b, e := hex.DecodeString(x)
	return e == nil && hex.EncodeToString(b) == x
}
func museDesktopBinding(state, marker string) bool {
	var got string
	return museDesktopRead(state, "marker.json", &got) == nil && got == marker
}
func museDesktopRead(state, name string, value any) error {
	path := filepath.Join(state, name)
	f, e := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if e != nil {
		return e
	}
	defer f.Close()
	i, e := f.Stat()
	if e != nil {
		return e
	}
	s, ok := i.Sys().(*syscall.Stat_t)
	if !ok || int(s.Uid) != os.Geteuid() || !i.Mode().IsRegular() || i.Mode().Perm() != 0600 || i.Size() > 32<<10 {
		return ErrDenied
	}
	d := json.NewDecoder(io.LimitReader(f, 32<<10))
	if e = d.Decode(value); e != nil {
		return e
	}
	var extra any
	if e = d.Decode(&extra); e != io.EOF {
		return ErrDenied
	}
	return nil
}
func museDesktopLocked(ctx context.Context, state string, fn func() error) error {
	if e := ctx.Err(); e != nil {
		return e
	}
	if !filepath.IsAbs(state) || os.Geteuid() == 0 {
		return ErrDenied
	}
	d, e := os.Lstat(state)
	if e != nil {
		return e
	}
	s, ok := d.Sys().(*syscall.Stat_t)
	if !ok || !d.IsDir() || d.Mode().Perm() != 0700 || int(s.Uid) != os.Geteuid() {
		return ErrDenied
	}
	canonical, e := filepath.EvalSymlinks(state)
	if e != nil || canonical != state {
		return ErrDenied
	}
	f, e := os.OpenFile(filepath.Join(state, "review.lock"), os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if e != nil {
		return e
	}
	defer f.Close()
	i, e := f.Stat()
	if e != nil {
		return e
	}
	fs, ok := i.Sys().(*syscall.Stat_t)
	if !ok || !i.Mode().IsRegular() || i.Mode().Perm() != 0600 || int(fs.Uid) != os.Geteuid() {
		return ErrDenied
	}
	if e = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); e != nil {
		return fmt.Errorf("%w: operator state locked", ErrRuntimePending)
	}
	defer syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	if e = ctx.Err(); e != nil {
		return e
	}
	return fn()
}
