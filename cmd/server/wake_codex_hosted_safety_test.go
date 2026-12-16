//go:build darwin || linux

package main

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jiejhong/GooseCab/internal/wakerunner"
)

const codexHostedApproval = "two-synthetic-codex-turns"

var codexHostedModelID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

var nonHostedNetworks = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("100.64.0.0/10"), netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"), netip.MustParsePrefix("198.18.0.0/15"), netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"), netip.MustParsePrefix("240.0.0.0/4"),
}

var codexHostedCases = [2]wakeProcessCase{
	{"wake-codex-hosted:first", "@target Reply exactly GOOSE-LIVE-ONE.", "GOOSE-LIVE-ONE"},
	{"wake-codex-hosted:second", "@target Reply exactly GOOSE-LIVE-TWO.", "GOOSE-LIVE-TWO"},
}

type codexHostedStart struct {
	wake, turn string
	release    chan struct{}
}

// Only the two queued fixture wakes may reach the external model, once each.
type syntheticCodexWakes struct {
	wakerunner.Runtime
	wakes   [2]string
	started [2]string
	used    [2]bool
	proof   chan codexHostedStart
}

func (r *syntheticCodexWakes) Start(ctx context.Context, key, text string, started func(string) error) (string, error) {
	index := slices.Index(r.wakes[:], key)
	if key == "" || index < 0 || r.used[index] || codexHostedCases[index].text != text {
		return "", errors.New("refusing input outside the two synthetic Codex wakes")
	}
	r.used[index] = true
	return r.Runtime.Start(ctx, key, text, func(turn string) error {
		if turn == "" || r.started[index] != "" {
			return errors.New("Codex did not start a distinct fixture turn")
		}
		r.started[index] = turn
		if err := started(turn); err != nil {
			return err
		}
		proof := codexHostedStart{wake: key, turn: turn, release: make(chan struct{})}
		select {
		case r.proof <- proof:
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case <-proof.release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
}

func (r *syntheticCodexWakes) Recover(ctx context.Context, key, turn string) (string, string, error) {
	index := slices.Index(r.wakes[:], key)
	if key == "" || index < 0 || turn == "" || r.started[index] != turn {
		return "", "", errors.New("refusing to read a turn outside the two synthetic Codex wakes")
	}
	return r.Runtime.Recover(ctx, key, turn)
}

func privateCodexHostedHome(path, temporaryBase string) (string, error) {
	if !filepath.IsAbs(path) || !strings.HasPrefix(filepath.Base(path), "goosecab-codex-hosted.") {
		return "", errors.New("use a dedicated HOME named goosecab-codex-hosted.* in the system temporary directory")
	}
	home, err := filepath.EvalSymlinks(path)
	if err != nil || filepath.Dir(home) != temporaryBase || filepath.Base(home) != filepath.Base(path) {
		return "", errors.New("dedicated Codex HOME must resolve directly inside the system temporary directory")
	}
	for _, dir := range []string{home, filepath.Join(home, ".codex")} {
		info, err := os.Lstat(dir)
		if err != nil || !info.IsDir() || info.Mode().Perm() != 0700 {
			return "", errors.New("dedicated HOME and its .codex directory must be real directories with mode 0700")
		}
		stat, ok := info.Sys().(*syscall.Stat_t)
		if !ok || stat.Uid != uint32(os.Geteuid()) {
			return "", errors.New("dedicated Codex HOME must belong to the current user")
		}
	}
	// Inspect only these configuration/history paths. Auth is read by Codex
	// itself when the operator explicitly runs the hosted trial.
	for _, name := range []string{
		".codex/config.toml", ".codex/AGENTS.md", ".codex/AGENTS.override.md",
		".codex/hooks.json", ".codex/skills", ".codex/plugins", ".codex/memories",
		".codex/sessions", ".codex/archived_sessions", ".agents", ".gitconfig",
	} {
		if _, err := os.Lstat(filepath.Join(home, name)); !errors.Is(err, os.ErrNotExist) {
			return "", errors.New("dedicated Codex HOME must be freshly signed in with no custom configuration or sessions")
		}
	}
	return home, nil
}

func codexHostedSeatbelt(ctx context.Context, resolve func(context.Context, string, string) ([]netip.Addr, error)) (string, error) {
	var addrs []netip.Addr
	for _, host := range []string{"chatgpt.com", "auth.openai.com"} {
		resolved, err := resolve(ctx, "ip4", host)
		if err != nil || len(resolved) == 0 {
			return "", fmt.Errorf("could not resolve public IPv4 addresses for %s", host)
		}
		for _, addr := range resolved {
			if !addr.Is4() || !addr.IsGlobalUnicast() || addr.IsPrivate() ||
				slices.ContainsFunc(nonHostedNetworks, func(network netip.Prefix) bool { return network.Contains(addr) }) {
				return "", fmt.Errorf("non-public address returned for %s", host)
			}
			addrs = append(addrs, addr)
		}
	}
	slices.SortFunc(addrs, netip.Addr.Compare)
	var profile strings.Builder
	profile.WriteString(`(version 1)
(allow default)
(deny network*)
(allow network-outbound (literal "/private/var/run/mDNSResponder"))
(deny file-read* (subpath "/Users") (subpath (param "PERSONAL_HOME")))
(allow file-read* (literal (param "EXECUTABLE")))
(deny file-write*)
(allow file-write* (subpath (param "SCRATCH")) (subpath (param "PRIVATE_HOME")))
(deny process-exec)
(allow process-exec (literal (param "EXECUTABLE")))
`)
	for _, addr := range slices.Compact(addrs) {
		fmt.Fprintf(&profile, "(allow network-outbound (require-all (remote tcp) (remote ip %q)))\n", netip.AddrPortFrom(addr, 443).String())
	}
	return profile.String(), nil
}

func exerciseHostedCodexWakes(t *testing.T, ctx context.Context, engine wakerunner.Runtime) {
	t.Helper()
	guard := &syntheticCodexWakes{Runtime: engine, proof: make(chan codexHostedStart)}
	wakes, turns := exerciseWakeTurns(t, ctx, "codex-hosted-acceptance", codexHostedCases, guard, 85*time.Second,
		func(wakes [2]string) { guard.wakes = wakes },
		func(ctx context.Context, _ wakeProcessCase, wake string, result <-chan error) (chan struct{}, error) {
			select {
			case proof := <-guard.proof:
				if proof.wake != wake || proof.turn == "" {
					return nil, errors.New("received a start receipt for another synthetic wake")
				}
				return proof.release, nil
			case err := <-result:
				return nil, fmt.Errorf("runner exited before Codex confirmed a start (%v)", err)
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		})
	if guard.started != turns || guard.used != ([2]bool{true, true}) {
		t.Fatal("Gateway receipts did not match the two actual Codex starts")
	}
	for i, entry := range codexHostedCases {
		turn, reply, err := guard.Recover(ctx, wakes[i], turns[i])
		if err != nil || turn != turns[i] || strings.TrimSpace(reply) != entry.reply {
			t.Fatalf("Codex could not recover the original tool-free turn for %s", entry.eventID)
		}
	}
}

type offlineHostedCodex struct {
	turns map[string]string
	count int
}

func (*offlineHostedCodex) Ready(context.Context) error { return nil }

func (r *offlineHostedCodex) Start(_ context.Context, wake, text string, started func(string) error) (string, error) {
	for i, entry := range codexHostedCases {
		if entry.text == text {
			id := fmt.Sprintf("synthetic-turn-%d", i)
			r.turns[wake] = id
			r.count++
			return entry.reply, started(id)
		}
	}
	r.count++
	return "", errors.New("unexpected input reached the runtime")
}

func (r *offlineHostedCodex) Recover(_ context.Context, wake, turn string) (string, string, error) {
	for i, entry := range codexHostedCases {
		if r.turns[wake] == turn && turn == fmt.Sprintf("synthetic-turn-%d", i) {
			return turn, entry.reply, nil
		}
	}
	return "", "", errors.New("unexpected turn recovery")
}

func TestCodexHostedSyntheticBoundaryOffline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	runtime := &offlineHostedCodex{turns: make(map[string]string)}
	exerciseHostedCodexWakes(t, ctx, runtime)
	if runtime.count != 2 {
		t.Fatalf("expected two calls to the offline Codex substitute, got %d", runtime.count)
	}

	guard := &syntheticCodexWakes{Runtime: runtime, wakes: [2]string{"bound-first", "bound-second"}, used: [2]bool{true}}
	for _, tc := range [][2]string{
		{"bound-first", codexHostedCases[0].text},    // already attempted
		{"bound-second", "body outside the fixture"}, // another body
		{"other-wake", codexHostedCases[1].text},     // an unrelated event
		{"", codexHostedCases[1].text},               // no proven binding
	} {
		if _, err := guard.Start(ctx, tc[0], tc[1], func(string) error { return nil }); err == nil {
			t.Fatal("unapproved input reached the Codex test runtime")
		}
	}
	if _, _, err := guard.Recover(ctx, "other-wake", "synthetic-turn-0"); err == nil || runtime.count != 2 {
		t.Fatal("unapproved work or recovery was forwarded")
	}
}

func TestCodexHostedIsolatedHomeAndEgressOffline(t *testing.T) {
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	home := filepath.Join(base, "goosecab-codex-hosted.test")
	for _, dir := range []string{home, filepath.Join(home, ".codex")} {
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	if result, err := privateCodexHostedHome(home, base); err != nil || result != home {
		t.Fatalf("rejected fresh private home (%v)", err)
	}
	if _, err := privateCodexHostedHome(home, filepath.Dir(base)); err == nil {
		t.Fatal("accepted a home outside the required temporary directory")
	}
	if err := os.Chmod(filepath.Join(home, ".codex"), 0755); err != nil {
		t.Fatal(err)
	}
	if _, err := privateCodexHostedHome(home, base); err == nil {
		t.Fatal("accepted a non-private Codex home")
	}
	if err := os.Chmod(filepath.Join(home, ".codex"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(home, ".codex", "sessions"), 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := privateCodexHostedHome(home, base); err == nil {
		t.Fatal("accepted a pre-existing session directory")
	}

	var hosts []string
	profile, err := codexHostedSeatbelt(context.Background(), func(_ context.Context, network, host string) ([]netip.Addr, error) {
		if network != "ip4" {
			t.Fatalf("unexpected resolver address family %s", network)
		}
		hosts = append(hosts, host)
		return []netip.Addr{netip.MustParseAddr("1.1.1.1")}, nil
	})
	if err != nil || !slices.Equal(hosts, []string{"chatgpt.com", "auth.openai.com"}) ||
		strings.Count(profile, `(remote ip "1.1.1.1:443")`) != 1 ||
		!strings.Contains(profile, "(deny network*)") || !strings.Contains(profile, "(deny process-exec)") {
		t.Fatal("sandbox did not confine the fixture to the fixed destinations")
	}
	for _, address := range []string{"127.0.0.1", "100.64.0.1", "198.18.0.1"} {
		if _, err := codexHostedSeatbelt(context.Background(), func(context.Context, string, string) ([]netip.Addr, error) {
			return []netip.Addr{netip.MustParseAddr(address)}, nil
		}); err == nil {
			t.Fatal("accepted a local, shared, or synthetic resolver address")
		}
	}
}
