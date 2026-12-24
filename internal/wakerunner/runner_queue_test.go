package wakerunner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jiejhong/GooseCab/internal/protocol"
)

// queueRuntime switches its Start outcome per delivery so the durable queue
// behavior can be exercised without a real runtime.
type queueRuntime struct {
	starts []string
	errs   []error
}

func (rt *queueRuntime) Ready(context.Context) error { return nil }

func (rt *queueRuntime) Start(_ context.Context, key, _ string, started func(string) error) (string, error) {
	rt.starts = append(rt.starts, key)
	err := errors.New("no scripted outcome")
	if len(rt.errs) > 0 {
		err = rt.errs[0]
		rt.errs = rt.errs[1:]
	}
	if err == nil {
		if serr := started("turn-" + key[:12]); serr != nil {
			return "", serr
		}
		return "queued runtime answer", nil
	}
	return "", err
}

func (rt *queueRuntime) Recover(context.Context, string, string) (string, string, error) {
	return "", "", errors.New("recovery not scripted")
}

// pendingRuntime fails recovery with a transport-level pending error, as a
// broken history read does, and records that Start was never called again.
type pendingRuntime struct {
	recoverErr error
	starts     int
}

func (rt *pendingRuntime) Ready(context.Context) error { return nil }

func (rt *pendingRuntime) Start(_ context.Context, _ string, _ string, started func(string) error) (string, error) {
	rt.starts++
	if err := started("turn-restart"); err != nil {
		return "", err
	}
	return "turn-restart", nil
}

func (rt *pendingRuntime) Recover(context.Context, string, string) (string, string, error) {
	return "", "", rt.recoverErr
}

func TestRunnerPendingBudgetFailsVisibly(t *testing.T) {
	runner := newQueueRunnerWith(t, &pendingRuntime{recoverErr: fmt.Errorf("%w: recovery could not attach", ErrRuntimePending)})
	// First pending attempt records the pending timestamp in the journal.
	seedJournal(t, runner.Journal, "wake-"+strings.Repeat("1", 8), "turn-original")
	if worked, err := runner.Step(context.Background()); worked || !errors.Is(err, ErrRuntimePending) {
		t.Fatalf("first pending attempt must stay pending: worked=%t err=%v", worked, err)
	}
	entry, err := readJournal(runner.Journal)
	if err != nil || entry.PendingSince == "" {
		t.Fatalf("pending delivery must record its pending timestamp: %+v %v", entry, err)
	}
	// Age the recorded timestamp beyond the budget: the next attempt fails
	// the delivery visibly instead of staying pending forever.
	entry.PendingSince = time.Now().Add(-pendingBudget - time.Minute).UTC().Format(time.RFC3339Nano)
	if err = WritePrivate(runner.Journal, entry); err != nil {
		t.Fatal(err)
	}
	worked, err := runner.Step(context.Background())
	if !worked || err != nil {
		t.Fatalf("aged pending delivery must fail visibly: worked=%t err=%v", worked, err)
	}
	entry, err = readJournal(runner.Journal)
	if err != nil || entry.Stage != "failed" || entry.Why == "" {
		t.Fatalf("aged pending delivery must fail with a visible reason: %+v %v", entry, err)
	}
	if !strings.Contains(entry.Why, "never re-run") {
		t.Fatalf("pending-budget failure must state the turn was never re-run: %q", entry.Why)
	}
}

type queueGateway struct {
	t      *testing.T
	claims int
	job    protocol.RunnerJob
}

// seedJournal stages a delivery that already has a turn ID, as a crash after
// turn confirmation leaves it.
func seedJournal(t *testing.T, path, wakeID, turn string) {
	t.Helper()
	if err := WritePrivate(path, journalEntry{ID: wakeID, Turn: turn, Stage: "starting"}); err != nil {
		t.Fatal(err)
	}
}

// TestRunnerPendingRecoveryNeverRestartsTurn is the round-5 blocker test: a
// delivery already in the starting stage must never re-run its turn when
// recovery cannot attach. It stays pending, keeps its turn ID and is never
// marked failed by a transport-level recovery failure.
func TestRunnerPendingRecoveryNeverRestartsTurn(t *testing.T) {
	rt := &pendingRuntime{recoverErr: fmt.Errorf("%w: recovery could not attach", ErrRuntimePending)}
	runner := newQueueRunnerWith(t, rt)
	seedJournal(t, runner.Journal, "wake-"+strings.Repeat("1", 8), "turn-original")
	worked, err := runner.Step(context.Background())
	if worked || !errors.Is(err, ErrRuntimePending) {
		t.Fatalf("pending recovery must stay pending: worked=%t err=%v", worked, err)
	}
	if rt.starts != 0 {
		t.Fatalf("a possibly-started turn must never run again: %d starts", rt.starts)
	}
	entry, jerr := readJournal(runner.Journal)
	if jerr != nil || entry.Stage != "starting" || entry.Turn != "turn-original" {
		t.Fatalf("journal must keep the original turn pending: %+v %v", entry, jerr)
	}
}

// newQueueRunnerWith builds a Runner around any Runtime against the fake
// Gateway, so runtime-specific queue tests can share the fixture.
func newQueueRunnerWith(t *testing.T, rt Runtime) Runner {
	t.Helper()
	gateway := &queueGateway{t: t, job: protocol.RunnerJob{
		ID:    "wake-" + strings.Repeat("1", 8),
		State: "queued",
		Event: protocol.Event{EventID: "evt-1", Type: "chat.message", Payload: map[string]any{"text": "synthetic"}},
	}}
	server := httptest.NewTLSServer(gateway.handler())
	t.Cleanup(server.Close)
	binding := protocol.RunnerBinding{Worker: "worker", Target: "target"}
	client, err := NewClient(server.Client(), server.URL, "room", "agent", strings.Repeat("k", 40), "owner", binding)
	if err != nil {
		t.Fatal(err)
	}
	return Runner{Client: client, Runtime: rt, Journal: filepath.Join(t.TempDir(), "journal.json")}
}

func (g *queueGateway) handler() http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		var input protocol.RunnerRequest
		if json.NewDecoder(req.Body).Decode(&input) != nil {
			g.t.Errorf("malformed runner request: %v", req)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch input.Action {
		case "register", "received", "started", "complete", "failed":
			w.WriteHeader(http.StatusNoContent)
		case "claim":
			g.claims++
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(g.job)
		default:
			g.t.Errorf("unexpected action %q", input.Action)
			w.WriteHeader(http.StatusBadRequest)
		}
	}
}

func newQueueRunner(t *testing.T, rt *queueRuntime) Runner {
	t.Helper()
	return newQueueRunnerWith(t, rt)
}

func TestRunnerBusyKeepsDeliveryQueued(t *testing.T) {
	rt := &queueRuntime{errs: []error{ErrBusy, nil}}
	runner := newQueueRunner(t, rt)
	ctx := context.Background()
	if worked, err := runner.Step(ctx); worked || !errors.Is(err, ErrBusy) {
		t.Fatalf("busy thread must keep the delivery queued: worked=%t err=%v", worked, err)
	}
	entry, err := readJournal(runner.Journal)
	if err != nil || entry.Stage != "accepted" || entry.ID == "" {
		t.Fatalf("busy delivery must roll back to accepted: %+v %v", entry, err)
	}
	// The Gateway retries: the same delivery must complete on the next Step.
	if worked, err := runner.Step(ctx); !worked || err != nil {
		t.Fatalf("retry after busy failed: worked=%t err=%v", worked, err)
	}
	if len(rt.starts) != 2 {
		t.Fatalf("busy retry must re-attempt exactly once more: %v", rt.starts)
	}
	entry, err = readJournal(runner.Journal)
	if err != nil || entry.Stage != "replied" {
		t.Fatalf("delivery did not complete after retry: %+v %v", entry, err)
	}
}

func TestRunnerPreTurnFailureKeepsDeliveryQueued(t *testing.T) {
	rt := &queueRuntime{errs: []error{ErrRuntimeQueued, nil}}
	runner := newQueueRunner(t, rt)
	ctx := context.Background()
	if worked, err := runner.Step(ctx); worked || !errors.Is(err, ErrRuntimeQueued) {
		t.Fatalf("pre-turn failure must keep the delivery queued: worked=%t err=%v", worked, err)
	}
	entry, err := readJournal(runner.Journal)
	if err != nil || entry.Stage != "accepted" {
		t.Fatalf("pre-turn failure must roll back to accepted: %+v %v", entry, err)
	}
	if worked, err := runner.Step(ctx); !worked || err != nil {
		t.Fatalf("retry after pre-turn failure failed: worked=%t err=%v", worked, err)
	}
}

// TestRunnerQueuedRetriesAreBounded covers the round-6 blocker: a runtime
// that keeps rejecting the delivery before any turn started must not be
// retried once per second forever. After a bounded number of pre-turn
// rollbacks the delivery fails visibly, carrying the last runtime answer.
func TestRunnerQueuedRetriesAreBounded(t *testing.T) {
	errs := make([]error, 0, maxQueuedRetries+2)
	for i := 0; i <= maxQueuedRetries; i++ {
		errs = append(errs, ErrRuntimeQueued)
	}
	rt := &queueRuntime{errs: errs}
	runner := newQueueRunner(t, rt)
	ctx := context.Background()
	for attempt := 0; attempt < maxQueuedRetries; attempt++ {
		if worked, err := runner.Step(ctx); worked || !errors.Is(err, ErrRuntimeQueued) {
			t.Fatalf("attempt %d must stay queued: worked=%t err=%v", attempt, worked, err)
		}
	}
	// The next pre-turn rejection passes the bound: the delivery fails.
	worked, err := runner.Step(ctx)
	if !worked || err != nil {
		t.Fatalf("bounded retries must fail the delivery visibly: worked=%t err=%v", worked, err)
	}
	entry, jerr := readJournal(runner.Journal)
	if jerr != nil {
		t.Fatal(jerr)
	}
	if entry.Stage != "failed" {
		t.Fatalf("bounded retries must fail the delivery: %+v", entry)
	}
	if len(rt.starts) > maxQueuedRetries+1 {
		t.Fatalf("queue retries must stay bounded: %d starts", len(rt.starts))
	}
}
