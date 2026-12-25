//go:build linux

package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"github.com/jiejhong/GooseCab/internal/wakerunner"
)

func main() {
	state := flag.String("state", "", "private 0700 review directory (separate from runner state/workspace)")
	marker := flag.String("observed-marker", "", "exact marker freshly observed in dedicated room-visible Muse side chat")
	action := flag.String("action", "", "pair, status, dispatch, release, reject")
	wake := flag.String("wake", "", "exact staged wake ID")
	input := flag.String("observed-input", "", "exact sent prompt visibly present in the same side chat")
	reply := flag.String("observed-reply", "", "exact assistant reply visibly present after the matching input")
	observed := flag.Bool("observed", false, "operator attests dedicated chat scope, idle and empty composer before dispatch; exact input/reply after completion")
	flag.Parse()
	ctx := context.Background()
	if *action == "pair" {
		if err := wakerunner.MuseDesktopPair(ctx, *state, *marker, *observed); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Println("Operator marker paired (NOT a native Muse ID).")
		return
	}
	r, err := wakerunner.MuseDesktopReview(ctx, *state, *marker, *action, *wake, *input, *reply, *observed)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err = json.NewEncoder(os.Stdout).Encode(r); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
