//go:build linux

package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/jiejhong/GooseCab/internal/claudechannel"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	if len(os.Args) < 2 {
		return errors.New("usage: claude-channel prepare|serve|hook|pair|review|approve|release|reject --state DIR --session UUID [--key KEY --digest DIGEST]")
	}
	op := os.Args[1]
	f := flag.NewFlagSet(op, flag.ContinueOnError)
	state := f.String("state", "", "private local channel directory")
	session := f.String("session", "", "exact native Claude Code session UUID")
	key := f.String("key", "", "exact delivery wake key")
	digest := f.String("digest", "", "digest from review output; binds approval to the exact content")
	if err := f.Parse(os.Args[2:]); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("unexpected arguments")
	}
	switch op {
	case "prepare":
		return claudechannel.Prepare(*state, *session)
	case "serve":
		return claudechannel.Serve(*state, *session, os.Stdin, os.Stdout)
	case "hook":
		return claudechannel.RecordHook(*state, os.Stdin)
	case "pair", "review", "approve", "release", "reject":
	default:
		return errors.New("unknown operation")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	r, err := claudechannel.Call(ctx, *state, *session, op, *key, "", *digest)
	if err != nil {
		return err
	}
	if op == "pair" {
		fmt.Println("paired")
		return nil
	}
	if r == nil {
		return errors.New("no channel record")
	}
	return json.NewEncoder(os.Stdout).Encode(struct {
		Record *claudechannel.Record `json:"record"`
		Digest string                `json:"digest"`
	}{r, r.Digest()})
}
