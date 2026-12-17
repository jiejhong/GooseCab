//go:build goosecab_hosted_codex && (darwin || linux)

package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/jiejhong/GooseCab/internal/wakerunner"
)

func TestCodexHostedSyntheticWake(t *testing.T) {
	if os.Getenv("GOOSECAB_CODEX_HOSTED_CONFIRM") != codexHostedApproval {
		t.Skip("the hosted trial requires the explicit synthetic-inference command")
	}
	if runtime.GOOS != "darwin" {
		t.Fatal("the hosted trial requires macOS Seatbelt")
	}
	binary, model := os.Getenv("GOOSECAB_CODEX_HOSTED_BIN"), os.Getenv("GOOSECAB_CODEX_HOSTED_MODEL")
	if !filepath.IsAbs(binary) || !codexHostedModelID.MatchString(model) {
		t.Fatal("supply an absolute native Codex executable and an authorized model ID")
	}
	home, err := privateCodexHostedHome(os.Getenv("GOOSECAB_CODEX_HOSTED_HOME"), "/private/tmp")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	lockPath := filepath.Join(home, ".goosecab-hosted-wake.lock")
	lock, err := os.OpenFile(lockPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal("dedicated Codex HOME is already in use or cannot be reserved")
	}
	_ = lock.Close()
	defer os.Remove(lockPath)
	workspace := prepareHostedCodexLaunch(t, ctx, binary, home, model)
	initCtx, stop := context.WithTimeout(ctx, 25*time.Second)
	engine, err := wakerunner.StartCodex(initCtx, ctx, workspace, "")
	stop()
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	exerciseHostedCodexWakes(t, ctx, engine)
	t.Log("verified two Codex turn starts, two original-linked replies, lost-receipt recovery, and no tool execution")
}

func prepareHostedCodexLaunch(t *testing.T, ctx context.Context, binary, home, model string) string {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	binary, err = filepath.EvalSymlinks(binary)
	if err != nil {
		t.Fatal("could not resolve the native Codex executable")
	}
	current, err := user.Current()
	if err != nil || !filepath.IsAbs(current.HomeDir) || current.HomeDir == "/" {
		t.Fatal("could not identify the system account home to exclude it")
	}
	personalHome, err := filepath.EvalSymlinks(current.HomeDir)
	if err != nil || personalHome == home {
		t.Fatal("could not separate the system account home from the dedicated test HOME")
	}
	workspace, bin, emptyHome := filepath.Join(root, "empty"), filepath.Join(root, "bin"), filepath.Join(root, "probe-home")
	for _, dir := range []string{workspace, bin, emptyHome} {
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	dns, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	profile, err := codexHostedSeatbelt(dns, net.DefaultResolver.LookupNetIP)
	if err != nil {
		t.Fatal(err)
	}
	profilePath := filepath.Join(root, "hosted.sb")
	if err := os.WriteFile(profilePath, []byte(profile), 0600); err != nil {
		t.Fatal(err)
	}
	sandboxArgs := func(executable, writableHome string) []string {
		return []string{"-f", profilePath, "-D", "SCRATCH=" + root,
			"-D", "PERSONAL_HOME=" + personalHome, "-D", "PRIVATE_HOME=" + writableHome,
			"-D", "EXECUTABLE=" + executable, executable}
	}
	probeCtx, stopProbe := context.WithTimeout(ctx, 10*time.Second)
	defer stopProbe()
	run := func(executable string, args ...string) *exec.Cmd {
		cmd := exec.CommandContext(probeCtx, "/usr/bin/sandbox-exec", append(sandboxArgs(executable, emptyHome), args...)...)
		cmd.Dir = workspace
		cmd.Env = []string{"HOME=" + emptyHome, "PATH=/usr/bin:/bin", "TMPDIR=" + root, "LANG=C"}
		return cmd
	}
	// Probe only version and a disposable loopback decoy before using the
	// already authorized profile. Neither probe reads the dedicated login.
	version, err := run(binary, "--version").Output()
	if err != nil || strings.TrimSpace(string(version)) != codexWakeVersion {
		t.Fatalf("hosted fixture requires the native %s executable", codexWakeVersion)
	}
	decoy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer decoy.Close()
	res, err := decoy.Client().Get(decoy.URL)
	if err != nil {
		t.Fatal("could not reach the local sandbox control")
	}
	_ = res.Body.Close()
	if err := run("/usr/bin/curl", "-q", "--noproxy", "*", "-fsS", "--max-time", "2", decoy.URL).Run(); err == nil || probeCtx.Err() != nil {
		t.Fatal("hosted Codex sandbox failed its unrelated loopback-port control")
	}

	args := append([]string{"/usr/bin/sandbox-exec"}, sandboxArgs(binary, home)...)
	args = append(args,
		"-c", fmt.Sprintf("model=%q", model),
		"-c", "model_provider=\"openai\"",
		"-c", "forced_login_method=\"chatgpt\"",
		"-c", "cli_auth_credentials_store=\"file\"",
		"-c", "chatgpt_base_url=\"https://chatgpt.com/backend-api/\"",
		"-c", "openai_base_url=\"\"",
		"-c", "check_for_update_on_startup=false",
		"-c", "analytics.enabled=false",
		"-c", "feedback.enabled=false",
		"-c", "otel.metrics_exporter=\"none\"",
		"--disable", "hooks", "--disable", "plugin_hooks", "--disable", "memories",
		"--disable", "respect_system_proxy", "--disable", "system_proxy_fallback",
	)
	for i, arg := range args {
		args[i] = "'" + strings.ReplaceAll(arg, "'", "'\\''") + "'"
	}
	launcher := "#!/bin/sh\nunset SSL_CERT_FILE SSL_CERT_DIR\nexec " + strings.Join(args, " ") + " \"$@\"\n"
	if err := os.WriteFile(filepath.Join(bin, "codex"), []byte(launcher), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", home)
	t.Setenv("PATH", bin+":/usr/bin:/bin")
	return workspace
}
