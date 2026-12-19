//go:build linux || darwin

package wakerunner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
)

var museModelRE = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,120}$`)
var museArgs = []string{"serve", "--preset", "empty", "--disable-request-user-input", "--disable-shell", "--disable-write"}

const museLinuxShell = `/usr/bin/socat TCP-LISTEN:8877,bind=127.0.0.1,reuseaddr,fork UNIX-CONNECT:/relay/provider.sock </dev/null >/dev/null 2>&1 &
exec /native/muse "$@"`

func StartMuse(ctx, lifetime context.Context, cfg MuseSettings, session string) (*Muse, error) {
	if runtime.GOOS != "linux" || os.Geteuid() == 0 {
		return nil, errors.New("Muse requires a dedicated non-root Linux runner")
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = nil
	return startMuse(ctx, lifetime, cfg, session, tr)
}

func startMuse(ctx, lifetime context.Context, cfg MuseSettings, session string, transport http.RoundTripper) (_ *Muse, retErr error) {
	if !museModelRE.MatchString(cfg.Model) || len(strings.TrimSpace(cfg.APIKey)) < 4 || len(cfg.APIKey) > 512 || strings.ContainsAny(cfg.APIKey, "\r\n") || transport == nil {
		return nil, errors.New("Muse requires a pinned model and private provider credential")
	}
	if err := verifyMuseExecutable(cfg.Binary); err != nil {
		return nil, err
	}
	for _, p := range []string{cfg.Workspace, cfg.State} {
		if !museDirectory(p) {
			return nil, errors.New("Muse runner paths must be private absolute directories")
		}
	}
	entries, err := os.ReadDir(cfg.Workspace)
	if err != nil || len(entries) != 0 {
		return nil, errors.New("Muse runner requires an empty dedicated workspace")
	}
	state := filepath.Join(cfg.State, "muse")
	for _, p := range []string{state, filepath.Join(state, "receipts"), filepath.Join(state, "home"), filepath.Join(state, "home", ".config"), filepath.Join(state, "home", ".config", "muse")} {
		if err = os.Mkdir(p, 0700); err != nil && !errors.Is(err, os.ErrExist) {
			return nil, err
		}
		if !museDirectory(p) {
			return nil, errors.New("Muse runner state directory is not private")
		}
	}
	var binding museBinding
	bindFile := filepath.Join(state, "binding.json")
	raw, err := os.ReadFile(bindFile)
	if err == nil {
		if json.Unmarshal(raw, &binding) != nil || binding.Model != cfg.Model || (session != "" && session != binding.Session) {
			return nil, errors.New("Muse binding mismatched")
		}
		id, e := uuid.Parse(binding.Session)
		if e != nil || id.String() != binding.Session || id.Version() != 7 {
			return nil, errors.New("invalid Muse bound session ID")
		}
	} else if errors.Is(err, os.ErrNotExist) && session == "" {
		binding = museBinding{Session: museUUID(), Model: cfg.Model}
		if err = WritePrivate(bindFile, binding); err != nil {
			return nil, err
		}
	} else {
		return nil, errors.New("Muse runner missing expected binding")
	}
	opened := filepath.Join(state, "opening")
	resume := false
	if buf, err := os.ReadFile(opened); err == nil {
		var marker string
		if json.Unmarshal(buf, &marker) != nil || marker != binding.Session {
			return nil, errors.New("Muse session marker differs from binding")
		}
		resume = true
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	// Mark before a first open so a restart never silently creates a replacement.
	if !resume {
		if err = WritePrivate(opened, binding.Session); err != nil {
			return nil, err
		}
	}
	home := filepath.Join(state, "home")
	socketDir, err := os.MkdirTemp("/tmp", "gc-muse-relay-")
	if err != nil {
		return nil, err
	}
	life, cancel := context.WithCancel(lifetime)
	var listener net.Listener
	var server *http.Server
	var stopOnce sync.Once
	quit := func() {
		stopOnce.Do(func() {
			cancel()
			if server != nil {
				_ = server.Close()
			}
			if listener != nil {
				_ = listener.Close()
			}
			_ = os.RemoveAll(socketDir)
		})
	}
	defer func() {
		if retErr != nil {
			quit()
		}
	}()
	guard := &museEgress{model: cfg.Model, key: cfg.APIKey, outbound: &http.Client{Transport: transport, Timeout: 110 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	var cmd *exec.Cmd
	var addr, ws string
	if runtime.GOOS == "darwin" {
		listener, err = net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		port := strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
		addr = "http://127.0.0.1:" + port
		profile := `(version 1)(allow default)(deny network*)(allow network-outbound (remote ip "localhost:` + port + `"))`
		args := append([]string{"-p", profile, cfg.Binary}, museArgs...)
		cmd = exec.CommandContext(life, "/usr/bin/sandbox-exec", args...)
		ws, err = filepath.EvalSymlinks(cfg.Workspace)
		if err != nil {
			return nil, err
		}
		cmd.Dir = ws
		cmd.Env = museEnv(home)
	} else {
		sock := filepath.Join(socketDir, "provider.sock")
		listener, err = net.Listen("unix", sock)
		if err != nil {
			return nil, err
		}
		if err = os.Chmod(sock, 0600); err != nil {
			return nil, err
		}
		addr = "http://127.0.0.1:8877"
		ws = "/workspace"
		args := []string{"--unshare-all", "--die-with-parent", "--new-session", "--cap-drop", "ALL", "--clearenv",
			"--proc", "/proc", "--dev", "/dev", "--tmpfs", "/tmp",
			"--ro-bind", "/usr/bin", "/usr/bin", "--ro-bind", "/usr/lib", "/usr/lib", "--ro-bind-try", "/lib", "/lib", "--ro-bind-try", "/lib64", "/lib64", "--ro-bind-try", "/bin", "/bin",
			"--ro-bind", cfg.Binary, "/native/muse", "--ro-bind", cfg.Workspace, ws, "--bind", home, "/home/wake", "--ro-bind", filepath.Join(home, ".config"), "/home/wake/.config", "--ro-bind", socketDir, "/relay", "--chdir", ws}
		for _, pair := range museEnv("/home/wake") {
			p := strings.SplitN(pair, "=", 2)
			args = append(args, "--setenv", p[0], p[1])
		}
		args = append(args, "/usr/bin/sh", "-c", museLinuxShell, "launcher")
		args = append(args, museArgs...)
		cmd = exec.CommandContext(life, "/usr/bin/bwrap", args...)
		cmd.Env = []string{"PATH=/usr/bin:/bin"}
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	}
	settings := map[string]any{"schema_version": 1, "provider": museModel, "endpoint_transport": map[string]string{"base_url": addr, "auth": "bearer"}}
	plugins := map[string]any{}
	for _, name := range []string{"skill-reminder", "verify-reminder", "memory-reminder", "goal-reminder", "todo-reminder", "title-reminder"} {
		plugins[name] = map[string]bool{"enabled": false}
	}
	settings["plugins"] = plugins
	homeCfg := filepath.Join(home, ".config", "muse")
	if err = WritePrivate(filepath.Join(homeCfg, "settings.json"), settings); err != nil {
		return nil, err
	}
	if err = WritePrivate(filepath.Join(homeCfg, "auth.json"), map[string]any{"schema_version": 1, "providers": map[string]any{museModel: map[string]string{"api_key": museDummy}}}); err != nil {
		return nil, err
	}
	server = &http.Server{Handler: guard, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = server.Serve(listener) }()
	return openMusePipe(ctx, life, cmd, ws, state, binding, resume, guard, quit)
}

func museEnv(home string) []string {
	return []string{"PATH=/usr/bin:/bin", "HOME=" + home, "TMPDIR=/tmp", "XDG_CONFIG_HOME=" + home + "/.config", "XDG_DATA_HOME=" + home + "/.local/share", "XDG_STATE_HOME=" + home + "/.local/state", "XDG_CACHE_HOME=" + home + "/.cache", "TBH_CREDENTIAL_BACKEND=file", "TBH_DISABLE_TELEMETRY=1", "DISABLE_TELEMETRY=1"}
}

func museDirectory(p string) bool {
	if !filepath.IsAbs(p) {
		return false
	}
	st, e := os.Lstat(p)
	if e != nil || !st.IsDir() || st.Mode().Perm() != 0700 {
		return false
	}
	info, ok := st.Sys().(*syscall.Stat_t)
	return ok && info.Uid == uint32(os.Geteuid())
}
func verifyMuseExecutable(path string) error {
	if runtime.GOARCH != "arm64" || !filepath.IsAbs(path) {
		return errors.New("Muse candidate requires an absolute pinned ARM64 binary")
	}
	var expected string
	var size int64
	switch runtime.GOOS {
	case "darwin":
		expected = "b412695ab374939b701bec2811f934e14effdcc2a784968e45aa044fcdd159f1"
		size = 537735168
	case "linux":
		expected = "132420aa4fc4fc53adfea24443274bc62fe5648a44987854096803fc47e9f0de"
		size = 459591720
	default:
		return errors.New("Muse platform is not qualified")
	}
	st, err := os.Lstat(path)
	if err != nil || !st.Mode().IsRegular() || st.Size() != size || st.Mode().Perm()&0111 == 0 || st.Mode().Perm()&0022 != 0 {
		return errors.New("Muse binary does not match the pinned release")
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	hash := sha256.New()
	n, err := io.Copy(hash, io.LimitReader(f, size+1))
	if err != nil || n != size || hex.EncodeToString(hash.Sum(nil)) != expected {
		return errors.New("Muse binary checksum did not match")
	}
	return nil
}
