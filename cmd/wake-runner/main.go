//go:build linux

package main

import (
	"context"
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
}

func main() {
	if err := run(); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	var binding bindingState
	var stateDir, tokenPath, openCodePasswordPath string
	var probe bool
	flag.StringVar(&binding.Runtime, "runtime", "codex", "reply runtime (codex or opencode)")
	flag.BoolVar(&probe, "probe", false, "check a fresh local runtime session without contacting the Gateway or requesting a model turn")
	flag.StringVar(&binding.OpenCodeOrigin, "opencode-origin", "", "isolated OpenCode HTTP loopback origin")
	flag.StringVar(&binding.OpenCodeAgent, "opencode-agent", "", "deny-all OpenCode primary Agent")
	flag.StringVar(&binding.OpenCodeProvider, "opencode-provider", "", "OpenCode provider ID")
	flag.StringVar(&binding.OpenCodeModel, "opencode-model", "", "OpenCode model ID")
	flag.StringVar(&openCodePasswordPath, "opencode-password-file", "", "private isolated OpenCode server password file")
	flag.StringVar(&binding.Origin, "gateway", "", "Gateway HTTPS origin")
	flag.StringVar(&binding.Room, "room", "", "authorized room")
	flag.StringVar(&binding.Agent, "agent", "", "authorized recipient")
	flag.StringVar(&binding.Binding.Worker, "worker", "", "configured Worker ID")
	flag.StringVar(&binding.Binding.Target, "target", "", "configured logical target")
	flag.StringVar(&binding.Workspace, "workspace", "", "empty dedicated runtime working directory")
	flag.StringVar(&stateDir, "state", "", "private durable runner state directory")
	flag.StringVar(&tokenPath, "token-file", "", "private runner credential file")
	flag.Parse()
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
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if probe {
		initCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		runtime, err := startRuntime(initCtx, ctx, binding, openCodePasswordPath)
		if err != nil {
			return err
		}
		defer runtime.Close()
		fmt.Printf("%s: isolated session, reply-only policy and transport verified; no turn requested\n", binding.Runtime)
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
	runtime, err := startRuntime(initCtx, ctx, binding, openCodePasswordPath)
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

func startRuntime(ctx, lifetime context.Context, binding bindingState, openCodePasswordPath string) (managedRuntime, error) {
	switch binding.Runtime {
	case "codex":
		if binding.OpenCodeOrigin != "" || binding.OpenCodeAgent != "" || binding.OpenCodeProvider != "" || binding.OpenCodeModel != "" || openCodePasswordPath != "" {
			return nil, errors.New("OpenCode flags require the OpenCode runtime")
		}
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
	default:
		return nil, errors.New("unknown reply runtime")
	}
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
