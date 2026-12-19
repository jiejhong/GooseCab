package wakerunner

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jiejhong/GooseCab/internal/protocol"
)

type registrationRuntime struct {
	err error
}

func (rt *registrationRuntime) Ready(context.Context) error { return rt.err }

func (*registrationRuntime) Start(context.Context, string, string, func(string) error) (string, error) {
	panic("Register must not start a model turn")
}
func (*registrationRuntime) Recover(context.Context, string, string) (string, string, error) {
	panic("Register must not recover a model turn")
}

func TestRegisterRequiresReadyRuntimeAndUsesOnlyRegistrationEndpoint(t *testing.T) {
	binding := protocol.RunnerBinding{Worker: "worker", Target: "target"}
	token := strings.Repeat("x", 40)
	requests := make(chan protocol.RunnerRequest, 3)
	badRequest := make(chan string, 3)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var input protocol.RunnerRequest
		if req.Method != http.MethodPost || req.URL.Path != "/api/room-chat/runner" || req.URL.Query().Get("room_id") != "fixture" ||
			req.Header.Get("Authorization") != "GooseCabWake "+token || json.NewDecoder(req.Body).Decode(&input) != nil {
			badRequest <- "unexpected registration endpoint, credentials, or malformed body"
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		requests <- input
		if input.Action != "register" || input.Binding != binding || input.Owner != "fixture-owner" ||
			input.Agent != "fixture-agent" || input.WakeID != "" || input.Attempt != 0 || input.TurnID != "" || input.Text != "" {
			badRequest <- "unexpected action, binding, or job payload"
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client, err := NewClient(server.Client(), server.URL, "fixture", "fixture-agent", token, "fixture-owner", binding)
	if err != nil {
		t.Fatal(err)
	}
	notReady := errors.New("runtime is not ready")
	rt := &registrationRuntime{err: notReady}
	runner := Runner{Client: client, Runtime: rt}
	if err := runner.Register(context.Background()); !errors.Is(err, notReady) {
		t.Fatalf("register before readiness: got %v, want %v", err, notReady)
	}
	select {
	case req := <-requests:
		t.Fatalf("sent registration before runtime verification: %s", req.Action)
	case msg := <-badRequest:
		t.Fatal(msg)
	default:
	}
	rt.err = nil
	if err := runner.Register(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(requests) != 1 || len(badRequest) != 0 {
		t.Fatalf("registration should make exactly one valid request: requests=%d invalid=%d", len(requests), len(badRequest))
	}
}
