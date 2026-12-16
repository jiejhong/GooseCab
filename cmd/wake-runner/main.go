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
	Origin, Room, Agent, Workspace, Owner, Thread string
	Binding                                       protocol.RunnerBinding
}

func main() {
	if err := run(); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	var binding bindingState
	var stateDir, tokenPath string
	flag.StringVar(&binding.Origin, "gateway", "", "Gateway HTTPS origin")
	flag.StringVar(&binding.Room, "room", "", "authorized room")
	flag.StringVar(&binding.Agent, "agent", "", "authorized recipient")
	flag.StringVar(&binding.Binding.Worker, "worker", "", "configured Worker ID")
	flag.StringVar(&binding.Binding.Target, "target", "", "configured logical target")
	flag.StringVar(&binding.Workspace, "workspace", "", "empty dedicated Codex working directory")
	flag.StringVar(&stateDir, "state", "", "private durable runner state directory")
	flag.StringVar(&tokenPath, "token-file", "", "private runner credential file")
	flag.Parse()
	if binding.Agent == "" || !filepath.IsAbs(binding.Workspace) || !filepath.IsAbs(stateDir) ||
		!filepath.IsAbs(tokenPath) || os.Geteuid() == 0 {
		return errors.New("run as a dedicated unprivileged user with explicit Agent, workspace, state and credential paths")
	}
	for _, path := range []string{binding.Workspace, stateDir} {
		info, err := os.Lstat(path)
		if err != nil || !info.IsDir() || info.Mode().Perm() != 0700 {
			return errors.New("runner state and workspace require pre-existing 0700 directories")
		}
	}
	workspace, err := os.ReadDir(binding.Workspace)
	if err != nil || len(workspace) != 0 {
		return errors.New("Codex reply workspace must be empty")
	}
	dir, err := os.Open(stateDir)
	if err != nil {
		return err
	}
	defer dir.Close()
	if err = syscall.Flock(int(dir.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return errors.New("runner state directory is in use")
	}
	info, err := os.Lstat(tokenPath)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > 512 {
		return errors.New("runner credential must be a private regular file")
	}
	raw, err := os.ReadFile(tokenPath)
	if err != nil {
		return errors.New("could not read runner credential")
	}
	bindingPath := filepath.Join(stateDir, "binding.json")
	rawState, err := os.ReadFile(bindingPath)
	switch {
	case err == nil:
		var prior bindingState
		if json.Unmarshal(rawState, &prior) != nil || prior.Owner == "" {
			return errors.New("invalid saved runner binding")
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
	client, err := wakerunner.NewClient(nil, binding.Origin, binding.Room, binding.Agent, strings.TrimSpace(string(raw)), binding.Owner, binding.Binding)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	initCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	codex, err := wakerunner.StartCodex(initCtx, ctx, binding.Workspace, binding.Thread)
	cancel()
	if err != nil {
		return err
	}
	defer codex.Close()
	if binding.Thread == "" {
		binding.Thread = codex.ThreadID()
		if err = wakerunner.WritePrivate(bindingPath, binding); err != nil {
			return err
		}
	}
	runner := wakerunner.Runner{Client: client, Runtime: codex, Journal: filepath.Join(stateDir, "delivery.json")}
	for ctx.Err() == nil {
		stepCtx, cancel := context.WithTimeout(ctx, 4*time.Minute)
		worked, err := runner.Step(stepCtx)
		cancel()
		switch {
		case errors.Is(err, wakerunner.ErrLease), errors.Is(err, wakerunner.ErrUnavailable):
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
