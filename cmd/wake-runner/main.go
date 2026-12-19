//go:build linux

package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/jiejhong/GooseCab/internal/protocol"
	"github.com/jiejhong/GooseCab/internal/wakerunner"
)

type bindingState struct {
	Origin, Room, Agent, Workspace, Owner, Thread                           string
	Binding                                                                 protocol.RunnerBinding
	Runtime, OpenCodeOrigin, OpenCodeAgent, OpenCodeProvider, OpenCodeModel string
	ClaudeSDKPrefix, ClaudeBridgeScript, ClaudeModel                        string
	MuseBinary, MuseModel                                                   string
}

func main() {
	if err := run(); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	var binding bindingState
	var stateDir, tokenPath, openCodePasswordPath, claudeAPIKeyPath, museAPIKeyPath, invitePath string
	var probe bool
	flag.StringVar(&binding.Runtime, "runtime", "codex", "reply runtime (codex, opencode, claude or muse)")
	flag.BoolVar(&probe, "probe", false, "check a fresh local runtime session without contacting the Gateway or a hosted model")
	flag.StringVar(&binding.OpenCodeOrigin, "opencode-origin", "", "isolated OpenCode HTTP loopback origin")
	flag.StringVar(&binding.OpenCodeAgent, "opencode-agent", "", "deny-all OpenCode primary Agent")
	flag.StringVar(&binding.OpenCodeProvider, "opencode-provider", "", "OpenCode provider ID")
	flag.StringVar(&binding.OpenCodeModel, "opencode-model", "", "OpenCode model ID")
	flag.StringVar(&openCodePasswordPath, "opencode-password-file", "", "private isolated OpenCode server password file")
	flag.StringVar(&binding.ClaudeSDKPrefix, "claude-sdk-prefix", "", "absolute path to the pinned isolated Claude Agent SDK installation")
	flag.StringVar(&binding.ClaudeBridgeScript, "claude-bridge-script", "", "absolute path to the installed GooseCab Claude bridge")
	flag.StringVar(&binding.ClaudeModel, "claude-model", "", "exact model ID authorized for the Claude runner")
	flag.StringVar(&claudeAPIKeyPath, "claude-api-key-file", "", "private Claude provider credential file")
	flag.StringVar(&binding.MuseBinary, "muse-binary", "", "absolute path to the pinned native Muse Code executable")
	flag.StringVar(&binding.MuseModel, "muse-model", "", "exact model ID authorized for the Muse Code runner")
	flag.StringVar(&museAPIKeyPath, "muse-api-key-file", "", "private Muse provider credential file")
	flag.StringVar(&binding.Origin, "gateway", "", "Gateway HTTPS origin")
	flag.StringVar(&binding.Room, "room", "", "authorized room")
	flag.StringVar(&binding.Agent, "agent", "", "authorized recipient")
	flag.StringVar(&binding.Binding.Worker, "worker", "", "configured Worker ID")
	flag.StringVar(&binding.Binding.Target, "target", "", "configured logical target")
	flag.StringVar(&binding.Workspace, "workspace", "", "empty dedicated runtime working directory")
	flag.StringVar(&stateDir, "state", "", "private durable runner state directory")
	flag.StringVar(&invitePath, "invite-file", "", "private one-time Codex invitation URL file")
	flag.StringVar(&tokenPath, "token-file", "", "private runner credential file")
	flag.Parse()
	if invitePath != "" {
		if probe || binding.Runtime != "codex" || !filepath.IsAbs(invitePath) || !filepath.IsAbs(stateDir) {
			return errors.New("invite-file requires a private absolute path, Codex runtime and a dedicated state directory")
		}
		candidatePath := filepath.Join(stateDir, "invite-token")
		if tokenPath != "" && tokenPath != candidatePath {
			return errors.New("use a fresh invited runner state and its dedicated invite-token")
		}
		tokenPath = candidatePath
	}
	if err := validateRuntimeOptions(binding, openCodePasswordPath, claudeAPIKeyPath, museAPIKeyPath); err != nil {
		return err
	}
	if os.Geteuid() == 0 || !filepath.IsAbs(binding.Workspace) ||
		(!probe && (binding.Agent == "" || !filepath.IsAbs(stateDir) || !filepath.IsAbs(tokenPath))) {
		return errors.New("run as a dedicated unprivileged user with explicit workspace and runner binding paths")
	}
	paths := []string{binding.Workspace}
	if !probe {
		paths = append(paths, stateDir)
	}
	for _, path := range paths {
		info, err := os.Lstat(path)
		if err != nil || !info.IsDir() || info.Mode().Perm() != 0700 {
			return errors.New("runner state and workspace require pre-existing 0700 directories")
		}
	}
	workspace, err := os.ReadDir(binding.Workspace)
	if err != nil || len(workspace) != 0 {
		return errors.New("reply runtime workspace must be empty")
	}
	if binding.Runtime == "claude" || binding.Runtime == "muse" {
		// Both credentials belong to the Go parent, never the vendor worker.
		mounts := []string{binding.Workspace, "/usr/bin", "/usr/lib", "/usr/lib64", "/lib", "/lib64", "/bin", "/usr/share/nodejs"}
		keyPath := claudeAPIKeyPath
		if binding.Runtime == "claude" {
			mounts = append(mounts, binding.ClaudeSDKPrefix, filepath.Dir(binding.ClaudeBridgeScript))
		} else {
			mounts = append(mounts, filepath.Dir(binding.MuseBinary))
			keyPath = museAPIKeyPath
		}
		if !probe {
			mounts = append(mounts, stateDir)
		}
		if err := requireCredentialOutsideRuntimeMounts(keyPath, mounts); err != nil {
			return err
		}
		if !probe {
			if err := requireCredentialOutsideRuntimeMounts(tokenPath, mounts); err != nil {
				return err
			}
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if probe {
		probeState := ""
		if binding.Runtime == "claude" || binding.Runtime == "muse" {
			var err error
			probeState, err = os.MkdirTemp("", "goosecab-wake-probe-")
			if err != nil {
				return errors.New("could not initialize private probe state")
			}
			defer os.RemoveAll(probeState)
		}
		initCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		runtime, err := startRuntime(initCtx, ctx, binding, probeState, openCodePasswordPath, claudeAPIKeyPath, museAPIKeyPath)
		if err != nil {
			return err
		}
		defer runtime.Close()
		fmt.Printf("%s: isolated session, reply-only policy and transport verified; no Gateway or hosted model contacted\n", binding.Runtime)
		return nil
	}
	dir, err := os.Open(stateDir)
	if err != nil {
		return err
	}
	defer dir.Close()
	if err = syscall.Flock(int(dir.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return errors.New("runner state directory is in use")
	}
	if invitePath != "" {
		if err = ensureInviteToken(tokenPath); err != nil {
			return err
		}
	}
	token, err := readPrivateCredential(tokenPath)
	if err != nil {
		return err
	}
	bindingPath := filepath.Join(stateDir, "binding.json")
	rawState, err := os.ReadFile(bindingPath)
	switch {
	case err == nil:
		var prior bindingState
		if json.Unmarshal(rawState, &prior) != nil || prior.Owner == "" {
			return errors.New("invalid saved runner binding")
		}
		if prior.Runtime == "" {
			prior.Runtime = "codex"
		}
		binding.Owner, binding.Thread = prior.Owner, prior.Thread
		if binding != prior {
			return errors.New("runner state belongs to a different Gateway, room, recipient or target")
		}
	case errors.Is(err, os.ErrNotExist):
		binding.Owner = uuid.NewString()
		if err = wakerunner.WritePrivate(bindingPath, binding); err != nil {
			return err
		}
	default:
		return err
	}
	client, err := wakerunner.NewClient(nil, binding.Origin, binding.Room, binding.Agent, token, binding.Owner, binding.Binding)
	if err != nil {
		return err
	}
	initCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	runtime, err := startRuntime(initCtx, ctx, binding, stateDir, openCodePasswordPath, claudeAPIKeyPath, museAPIKeyPath)
	cancel()
	if err != nil {
		return err
	}
	defer runtime.Close()
	if binding.Thread == "" {
		binding.Thread = runtime.ThreadID()
		if err = wakerunner.WritePrivate(bindingPath, binding); err != nil {
			return err
		}
	}
	if binding.Runtime == "codex" && tokenPath == filepath.Join(stateDir, "invite-token") {
		client.BindInvitedSession(binding.Thread)
	}
	if invitePath != "" {
		link, err := readPrivateCredential(invitePath)
		if err != nil {
			return err
		}
		inviteCtx, inviteCancel := context.WithTimeout(ctx, 65*time.Minute)
		err = wakerunner.AwaitCodexInvite(inviteCtx, nil, link, binding.Origin, binding.Room, binding.Agent, token, binding.Thread, binding.Binding, func() {
			fmt.Fprintln(os.Stderr, "Invitation claimed; waiting for room owner approval.")
		})
		inviteCancel()
		if err != nil {
			return err
		}
	}
	runner := wakerunner.Runner{Client: client, Runtime: runtime, Journal: filepath.Join(stateDir, "delivery.json")}
	for ctx.Err() == nil {
		stepCtx, cancel := context.WithTimeout(ctx, 4*time.Minute)
		worked, err := runner.Step(stepCtx)
		cancel()
		switch {
		case errors.Is(err, wakerunner.ErrLease), errors.Is(err, wakerunner.ErrUnavailable), errors.Is(err, wakerunner.ErrRuntimePending):
			fmt.Fprintln(os.Stderr, err)
		case binding.Runtime == "opencode" && errors.Is(err, wakerunner.ErrRuntimeLost):
			fmt.Fprintln(os.Stderr, err)
		case err != nil:
			return err
		case worked:
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return ctx.Err()
}

type managedRuntime interface {
	wakerunner.Runtime
	ThreadID() string
	Close()
}

func validateRuntimeOptions(binding bindingState, openCodePasswordPath, claudeAPIKeyPath, museAPIKeyPath string) error {
	switch binding.Runtime {
	case "codex", "opencode", "claude", "muse":
	default:
		return errors.New("unknown reply runtime")
	}
	if binding.Runtime != "opencode" && (binding.OpenCodeOrigin != "" || binding.OpenCodeAgent != "" ||
		binding.OpenCodeProvider != "" || binding.OpenCodeModel != "" || openCodePasswordPath != "") {
		return errors.New("OpenCode flags require the OpenCode runtime")
	}
	if binding.Runtime != "claude" && (binding.ClaudeSDKPrefix != "" || binding.ClaudeBridgeScript != "" ||
		binding.ClaudeModel != "" || claudeAPIKeyPath != "") {
		return errors.New("Claude flags require the Claude runtime")
	}
	if binding.Runtime == "claude" && (!filepath.IsAbs(binding.ClaudeSDKPrefix) ||
		!filepath.IsAbs(binding.ClaudeBridgeScript) || !filepath.IsAbs(claudeAPIKeyPath) ||
		strings.TrimSpace(binding.ClaudeModel) == "" || strings.TrimSpace(binding.ClaudeModel) != binding.ClaudeModel) {
		return errors.New("Claude runtime requires absolute SDK, bridge and key-file paths and an explicit model")
	}
	if binding.Runtime != "muse" && (binding.MuseBinary != "" || binding.MuseModel != "" || museAPIKeyPath != "") {
		return errors.New("Muse flags require the Muse runtime")
	}
	if binding.Runtime == "muse" && (!filepath.IsAbs(binding.MuseBinary) ||
		!filepath.IsAbs(museAPIKeyPath) || strings.TrimSpace(binding.MuseModel) == "" ||
		strings.TrimSpace(binding.MuseModel) != binding.MuseModel) {
		return errors.New("Muse runtime requires absolute binary and key-file paths and an explicit model")
	}
	return nil
}

func startRuntime(ctx, lifetime context.Context, binding bindingState, stateDir, openCodePasswordPath, claudeAPIKeyPath, museAPIKeyPath string) (managedRuntime, error) {
	switch binding.Runtime {
	case "codex":
		return wakerunner.StartCodex(ctx, lifetime, binding.Workspace, binding.Thread)
	case "opencode":
		password, err := readPrivateCredential(openCodePasswordPath)
		if err != nil {
			return nil, err
		}
		return wakerunner.StartOpenCode(ctx, wakerunner.OpenCodeSettings{
			Origin: binding.OpenCodeOrigin, Workspace: binding.Workspace, Agent: binding.OpenCodeAgent,
			Provider: binding.OpenCodeProvider, Model: binding.OpenCodeModel, Password: password,
		}, binding.Thread)
	case "claude":
		apiKey, err := readPrivateCredential(claudeAPIKeyPath)
		if err != nil {
			return nil, err
		}
		if apiKey == "" {
			return nil, errors.New("Claude provider credential file is empty")
		}
		return wakerunner.StartClaude(ctx, lifetime, wakerunner.ClaudeSettings{
			Workspace: binding.Workspace, State: stateDir, SDKPrefix: binding.ClaudeSDKPrefix,
			BridgeScript: binding.ClaudeBridgeScript, Model: binding.ClaudeModel, APIKey: apiKey,
		}, binding.Thread)
	case "muse":
		apiKey, err := readPrivateCredential(museAPIKeyPath)
		if err != nil {
			return nil, err
		}
		if apiKey == "" {
			return nil, errors.New("Muse provider credential file is empty")
		}
		return wakerunner.StartMuse(ctx, lifetime, wakerunner.MuseSettings{
			Workspace: binding.Workspace, State: stateDir, Binary: binding.MuseBinary,
			Model: binding.MuseModel, APIKey: apiKey,
		}, binding.Thread)
	default:
		return nil, errors.New("unknown reply runtime")
	}
}

func requireCredentialOutsideRuntimeMounts(path string, mounts []string) error {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return errors.New("could not resolve private runtime credential file")
	}
	for _, mount := range mounts {
		root, err := filepath.EvalSymlinks(mount)
		if errors.Is(err, os.ErrNotExist) {
			// Some system library locations do not exist on every Linux image.
			continue
		}
		if err != nil {
			return errors.New("could not verify credential is outside runtime paths")
		}
		if relative, err := filepath.Rel(root, resolved); err == nil &&
			relative != ".." && !strings.HasPrefix(relative, ".."+string(os.PathSeparator)) {
			return errors.New("private credentials must be outside the runtime's mounted paths")
		}
	}
	return nil
}

func ensureInviteToken(path string) error {
	if _, err := os.Lstat(path); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err = f.WriteString(base64.RawURLEncoding.EncodeToString(raw)); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func readPrivateCredential(path string) (string, error) {
	info, err := os.Lstat(path)
	if err != nil || !filepath.IsAbs(path) || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > 512 {
		return "", errors.New("runner credentials must come from private regular files")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", errors.New("could not read runner credential")
	}
	return strings.TrimSpace(string(data)), nil
}
