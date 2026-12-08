package p1

import (
	"testing"
	"time"
)

func TestRouterHardRoutesAndDedup(t *testing.T) {
	now := time.Unix(100, 0)
	r := NewRouter(RouterConfig{Now: func() time.Time { return now }, Cooldown: time.Second})
	agents := []Agent{{ID: "redmi", Capabilities: []string{"log.analyze"}, Responsibilities: []string{"r1"}}, {ID: "muse"}}
	got := r.Route(Message{ID: "1", RoomID: "r", Text: "@redmi"}, agents)
	if len(got) != 1 || got[0].AgentID != "redmi" || got[0].Reason != "mention" {
		t.Fatalf("got %#v", got)
	}
	if got := r.Route(Message{ID: "1", RoomID: "r", Text: "@redmi"}, agents); got != nil {
		t.Fatalf("duplicate wake: %#v", got)
	}
}
func TestRouterPriorityAndCooldown(t *testing.T) {
	now := time.Unix(100, 0)
	r := NewRouter(RouterConfig{Now: func() time.Time { return now }, Cooldown: 10 * time.Second})
	a := []Agent{{ID: "a", Capabilities: []string{"x"}}}
	got := r.Route(Message{ID: "1", RoomID: "r", TargetAgentID: "a", CapabilityID: "x"}, a)
	if len(got) != 1 || !got[0].Hard || got[0].Reason != "target" {
		t.Fatalf("%#v", got)
	}
	got = r.Route(Message{ID: "2", RoomID: "r", CapabilityID: "x"}, a)
	if len(got) != 0 {
		t.Fatalf("cooldown %#v", got)
	}
	now = now.Add(11 * time.Second)
	got = r.Route(Message{ID: "3", RoomID: "r", CapabilityID: "x"}, a)
	if len(got) != 1 || got[0].Reason != "capability" {
		t.Fatalf("%#v", got)
	}
}
func TestRouterJudgeAndMaxHop(t *testing.T) {
	r := NewRouter(RouterConfig{Judge: func(Message, Agent) bool { return true }})
	a := []Agent{{ID: "a"}}
	if got := r.Route(Message{ID: "1", Hop: 4}, a); len(got) != 1 || got[0].Wake {
		t.Fatalf("%#v", got)
	}
	if got := r.Route(Message{ID: "2", Hop: 1}, a); len(got) != 1 || got[0].Reason != "judge" {
		t.Fatalf("%#v", got)
	}
}
