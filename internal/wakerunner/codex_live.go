package wakerunner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os/exec"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// ErrBusy is returned when the owner's thread already has an active turn.
// The live-thread runner must never interrupt existing work: it reports the
// delivery as queued and the durable Gateway queue retries later.
var ErrBusy = errors.New("live thread has an active turn; queued")

var (
	errLiveThreadLost = errors.New("live thread is no longer readable on the bound app-server")
	codexLiveKey      = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

// errPolicyRejection marks a definite thread-policy or thread-identity
// answer from this runner's own verification (never a transport failure and
// never a transient daemon internal error). These fail a delivery closed
// instead of retrying: the thread's persisted settings will not change by
// waiting, and re-asking a race could answer differently.
var errPolicyRejection = errors.New("the bound live thread does not meet the wake policy")

// errItemsTooLarge marks a turn whose persisted items exceed what recovery
// can page through. Such a turn is never this delivery's wake turn.
var errItemsTooLarge = errors.New("turn has more items than recovery can page through")

// errTurnOutsideWindow marks a journaled wake turn that fell outside the
// bounded recovery scan. The daemon definitively answered that this turn is
// not among the recoverable turns, so the delivery can never be confirmed
// from persisted history; retrying the same scan would loop forever.
var errTurnOutsideWindow = errors.New("the journaled live wake turn is outside the recoverable window")

// CodexLiveOptions selects an already-owned Codex thread that its thread
// owner explicitly opted in for wake replies. The runner attaches to the
// same app-server daemon that owns the thread over its Unix control socket;
// it never starts a replacement thread or fabricates a reply.
type CodexLiveOptions struct {
	// Thread is the exact native Codex thread UUID confirmed by the owner.
	// It must exist and be readable before registration succeeds.
	Thread string
	// CodexBin optionally overrides the CLI executable used to query the
	// daemon status. Only `daemon version` runs; the runner never spawns a
	// second app-server or process of its own.
	CodexBin string
}

// CodexLiveEngine is the live-thread Codex adapter. It re-reads the bound
// thread before every delivery, queues while the thread is busy, and confirms
// the real turn start and matching completion inside the owner's thread.
type CodexLiveEngine struct {
	options CodexLiveOptions
	// dial attaches one short-lived client. It is replaceable in tests; the
	// production path always dials the daemon's own control socket.
	dial func(ctx context.Context) (*liveClient, error)
	// readyUntil caches a successful readiness check briefly. Idle Step
	// polling would otherwise spawn two CLI processes and resume the owner's
	// thread every second; the lease allows a much slower check. Deliveries
	// never use the cache: Start and Recover always re-verify live.
	// readyTTL bounds how stale that cached readiness can get.
	readyMu     sync.Mutex
	readyUntil  time.Time
	readyFailed bool
}

// readyTTL bounds how long a successful readiness check stays cached.
const readyTTL = 15 * time.Second

func validateCodexLiveOptions(opts CodexLiveOptions) error {
	if !codexThreadUUID(opts.Thread) {
		return errors.New("live-thread binding requires the exact native Codex thread UUID")
	}
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		return fmt.Errorf("live-thread Codex binding requires the local app-server daemon on Linux or macOS (this build runs on %s)", runtime.GOOS)
	}
	return nil
}

// StartCodexLive verifies the daemon and the bound thread before returning.
// The engine keeps no process of its own: each operation attaches a
// short-lived proxy client and detaches again.
func StartCodexLive(ctx context.Context, opts CodexLiveOptions) (*CodexLiveEngine, error) {
	if err := validateCodexLiveOptions(opts); err != nil {
		return nil, err
	}
	if _, err := daemonStatus(ctx, opts.CodexBin); err != nil {
		return nil, err
	}
	engine := &CodexLiveEngine{options: opts, dial: func(ctx context.Context) (*liveClient, error) {
		return spawnLiveClient(ctx, opts)
	}}
	if err := engine.Ready(ctx); err != nil {
		return nil, err
	}
	return engine, nil
}

func (e *CodexLiveEngine) ThreadID() string { return e.options.Thread }

func (e *CodexLiveEngine) Close() {}

// Ready proves the owner's thread is still readable on the same app-server
// daemon and that its own persisted policy already keeps wake output safe:
// a read-only sandbox without network and no pending approvals. The runner
// never overrides the owner's thread settings, so an unsafe thread cannot be
// bound at all. The policy check does not constrain MCP servers or web
// search configured inside the thread; the owner owns that boundary.
func (e *CodexLiveEngine) Ready(ctx context.Context) error {
	e.readyMu.Lock()
	cached := time.Now().Before(e.readyUntil) && !e.readyFailed
	e.readyMu.Unlock()
	if cached {
		return nil
	}
	client, err := e.dial(ctx)
	if err != nil {
		e.rememberReady(false)
		return err
	}
	defer client.Close()
	err = verifyThreadPolicy(ctx, client)
	e.rememberReady(err == nil)
	if err != nil && !errors.Is(err, errLiveThreadLost) && !isPolicyRejection(err) {
		// A transient transport failure (a daemon restart, a dropped
		// connection) is not a permanent "this binding is invalid": keep the
		// runner alive by reporting it as queued, so the next registration
		// retries instead of the main loop exiting.
		return fmt.Errorf("%w: %v", ErrRuntimeQueued, err)
	}
	return err
}

// forgetReady invalidates the cached readiness after a failed operation: a
// cached success must not keep a dead daemon invisible while the runner
// keeps claiming deliveries that all fail pre-turn.
func (e *CodexLiveEngine) forgetReady() {
	e.rememberReady(false)
}

// rememberReady records the outcome of a readiness check. Failures stay
// uncached so the next poll retries promptly.
func (e *CodexLiveEngine) rememberReady(ok bool) {
	e.readyMu.Lock()
	defer e.readyMu.Unlock()
	e.readyFailed = !ok
	if ok {
		e.readyUntil = time.Now().Add(readyTTL)
	} else {
		e.readyUntil = time.Time{}
	}
}

func verifyThreadPolicy(ctx context.Context, client *liveClient) error {
	thread, err := client.resume(ctx)
	if err != nil {
		if errors.Is(err, errLiveThreadLost) {
			return fmt.Errorf("bound live thread %s is no longer owned by this Codex account: %w", client.thread, err)
		}
		return err
	}
	if thread.Status == "systemError" {
		return fmt.Errorf("%w: bound live thread %s reported a system error", errPolicyRejection, client.thread)
	}
	if thread.Ephemeral {
		return fmt.Errorf("%w: bound live thread is ephemeral and cannot be confirmed across restarts", errPolicyRejection)
	}
	if thread.Sandbox.Type != "readOnly" || thread.Sandbox.NetworkAccess {
		return fmt.Errorf("%w: the owner's live thread is not read-only without network; wake replies could execute or exfiltrate private data", errPolicyRejection)
	}
	if thread.ApprovalPolicy != "never" {
		return fmt.Errorf("%w: the owner's live thread expects approvals; unattended wake turns are not allowed on it", errPolicyRejection)
	}
	// The app-server schema declares historyMode as a required "legacy" or
	// "paginated" field, so an empty value means the daemon did not answer
	// with a thread this adapter understands. Recovery verifies persisted
	// items only on a paginated thread; fail closed on anything else.
	if thread.HistoryMode != "paginated" {
		return fmt.Errorf("%w: the bound live thread uses history mode %q; recovery can only verify persisted items on a paginated thread", errPolicyRejection, thread.HistoryMode)
	}
	return nil
}

// Start injects the wake message into the owner's thread and confirms one
// real turn inside it. It never interrupts or steers existing work: when the
// thread is busy, Start reports ErrBusy so the durable runner queue retries
// after the lease window.
//
// The wake turn is submitted WITHOUT per-turn approval or sandbox overrides:
// turn-level overrides persist into the owner's later turns, and this runner
// must not silently change the owner's thread settings. The thread's own
// persisted policy is verified read-only, network-free and approval-free.
// Before any reply is published, the turn is read back from persisted history
// and must contain exactly one user message: this delivery's wake marker, and
// only conversation items. An owner message merged into the turn (a
// mid-turn intervention or a start race with an active turn) therefore never
// gets answered into the room, and a turn that ran tools is never published.
func (e *CodexLiveEngine) Start(ctx context.Context, key, text string, started func(string) error) (string, error) {
	if !codexLiveKey.MatchString(key) {
		return "", ErrTurnFailed
	}
	client, err := e.dial(ctx)
	if err != nil {
		// A dial failure invalidates any cached readiness: the daemon may
		// have died since the last successful check, and the runner must
		// not keep claiming deliveries against a dead daemon.
		e.forgetReady()
		return "", fmt.Errorf("%w: %v", ErrRuntimeQueued, err)
	}
	defer client.Close()
	if err = verifyThreadPolicy(ctx, client); err != nil {
		// Both failures happen before turn/start, so no turn ran: keep the
		// delivery queued instead of losing it. A definite thread-loss or
		// policy rejection stays visible; a transport failure retries.
		if errors.Is(err, errLiveThreadLost) || isPolicyRejection(err) {
			// Even a definite rejection invalidates the cached readiness:
			// the thread answer this Step saw is newer than the cache, and
			// the next poll must re-verify instead of trusting it.
			e.forgetReady()
			return "", err
		}
		e.forgetReady()
		return "", fmt.Errorf("%w: %v", ErrRuntimeQueued, err)
	}
	status, err := client.threadStatus(ctx)
	if err != nil {
		// Still before turn/start: no turn ran.
		if errors.Is(err, errLiveThreadLost) {
			e.forgetReady()
			return "", err
		}
		e.forgetReady()
		return "", fmt.Errorf("%w: %v", ErrRuntimeQueued, err)
	}
	if status != "idle" {
		// The owner may be actively working in this thread. Never interrupt,
		// steer or replace it: report the delivery as queued and let the
		// Gateway retry after the thread settles.
		return "", ErrBusy
	}
	reply, err := startLiveTurn(ctx, client, key, text, started)
	if err != nil {
		return "", err
	}
	return reply, nil
}

// isPolicyRejection reports whether an error is a definite thread-policy or
// thread-identity rejection rather than a transport failure. Only the typed
// sentinels count: matching error text could misread a transport message or
// a socket path that happens to contain words like "network".
func isPolicyRejection(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, errPolicyRejection) || errors.Is(err, errLiveThreadLost) {
		return true
	}
	var rejected *serverError
	if errors.As(err, &rejected) {
		// A daemon rejection is definite unless it is a transient internal
		// error, which must stay recoverable.
		return !rejected.Transient()
	}
	return false
}

// startLiveTurn submits the wake turn and confirms it. It is called only
// after the thread is verified idle, so everything after this point has an
// ambiguous outcome and must never be retried as if the turn never ran.
func startLiveTurn(ctx context.Context, client *liveClient, key, text string, started func(string) error) (string, error) {
	// Early notifications can race the turn/start response. Cache everything
	// until the response fixes the authoritative turn identity, then drain.
	var early []codexRPC
	var result struct {
		Turn codexTurn `json:"turn"`
	}
	err := client.call(ctx, "turn/start", map[string]any{
		"threadId": client.thread, "clientUserMessageId": key,
		"input": []map[string]any{{"type": "text", "text": wakeMarker(key) + text}},
	}, &result, func(msg codexRPC) error {
		switch msg.Method {
		case "turn/started", "turn/completed", "item/started", "item/completed":
			if len(early) >= 256 {
				return errors.New("too many live-thread notifications before the turn response")
			}
			early = append(early, msg)
		default:
		}
		return nil
	})
	if err != nil {
		// An explicit daemon rejection means no turn started; anything else
		// (a broken stream, an expired deadline) has an ambiguous outcome
		// and must never be retried as if the wake turn never ran.
		var rejected *serverError
		if errors.As(err, &rejected) {
			if rejected.Transient() || rejected.code == 0 {
				// A transient daemon internal error (-32603), or an error
				// whose payload could not be parsed (which carries code 0),
				// is not proof that no turn started: the daemon may have
				// accepted this turn before the error. The outcome is
				// ambiguous, so never roll the delivery back for
				// resubmission (that could run the wake turn twice). The
				// runner keeps the journal in "starting" and Recover
				// settles it from persisted history.
				return "", err
			}
			return "", fmt.Errorf("%w: %v", ErrRuntimeQueued, err)
		}
		return "", err
	}
	if result.Turn.ID == "" {
		return "", errors.New("the live thread did not confirm the wake turn start")
	}
	turnID := result.Turn.ID
	// The turn/start response is the daemon's authoritative turn identity:
	// report it immediately so the durable journal keeps the turn ID even if
	// the turn/started notification is missed. A turn the daemon answers with
	// an identity it never announced is still this connection's own start,
	// but ownership below additionally requires the wake item to be the
	// turn's first observed item, so a steered owner turn is never touched.
	if err = started(turnID); err != nil {
		return "", err
	}
	// liveOwned proves this turn belongs to this delivery before any interrupt
	// or reply is considered. It requires that the daemon confirmed the turn
	// start for this exact identity AND the first item this connection
	// observed for the turn is this delivery's wake user message. An owner
	// message before the wake item proves the turn is not this delivery's, so
	// ownership is never set for it.
	// It is only ever read and written by this goroutine: the deadline timer
	// cancels a context to unblock the stream and never issues an RPC itself.
	liveOwned := false
	firstItemSeen := false
	// interruptedOnce bounds interrupts to one per turn: the daemon validates
	// turnId, but the runner never risks touching any other turn.
	interruptedOnce := false
	// interrupt stops only this delivery's own, ownership-proven wake turn and
	// is bounded to one per turn. It runs on this goroutine only, so it never
	// races another RPC on the shared connection.
	interrupt := func() {
		if liveOwned && !interruptedOnce {
			interruptedOnce = true
			client.interrupt(turnID)
		}
	}
	// A turn that outlives the delivery budget can block the owner's thread
	// indefinitely, including while waiting for an ignored elicitation. The
	// timer only cancels a derived context to unblock the stream; the actual
	// interrupt then runs here, after ownership is proven from this turn's own
	// events, so a raced owner turn is never touched and no RPC races.
	workCtx, stopWork := context.WithCancel(ctx)
	defer stopWork()
	deadline := time.AfterFunc(time.Until(deadlineOf(ctx)), stopWork)
	defer deadline.Stop()
	stream := func() (codexRPC, error) {
		if len(early) > 0 {
			msg := early[0]
			early = early[1:]
			return msg, nil
		}
		return client.next(workCtx)
	}
	for {
		msg, err := stream()
		if err != nil {
			// The connection broke or the deadline expired. Stop only this
			// delivery's own, ownership-proven wake turn; the delivery itself
			// stays queued or fails visibly without ever touching another
			// turn in the owner's thread.
			interrupt()
			return "", err
		}
		switch msg.Method {
		case "turn/started", "turn/completed", "item/started", "item/completed":
		default:
			continue
		}
		var event struct {
			ThreadID string    `json:"threadId"`
			TurnID   string    `json:"turnId"`
			Turn     codexTurn `json:"turn"`
			Item     codexItem `json:"item"`
		}
		if json.Unmarshal(msg.Params, &event) != nil || event.ThreadID != client.thread {
			continue
		}
		switch {
		case msg.Method == "item/started" || msg.Method == "item/completed":
			if event.TurnID != turnID {
				continue
			}
			if event.Item.Type == "userMessage" {
				switch classifyWakeItem(event.Item, key) {
				case wakeItemClean:
					if firstItemSeen {
						// Another item came first: this wake item is not the
						// turn's own opening message, so ownership is not
						// proven and the turn is never interrupted or
						// published as this delivery's.
						return "", fmt.Errorf("%w: the live wake turn is not this delivery's own first turn item", ErrTurnFailed)
					}
					liveOwned = true
				default:
					// The owner's input merged into the turn (or an ambiguous
					// marker echo). The turn already carries an owner message:
					// never publish it, and never interrupt, because the
					// owner may be actively working in it. If the owner's
					// message arrived before this wake item, that proves the
					// turn is the owner's and liveOwned stays false anyway.
					return "", fmt.Errorf("%w: the live turn merged an owner message", ErrTurnFailed)
				}
				continue
			}
			firstItemSeen = true
			if !allowedItem(event.Item.Type) {
				// A tool, command or any non-conversation action means the
				// wake turn produced more than conversation. Stop it as soon
				// as it provably is this delivery's turn; never publish it.
				interrupt()
				return "", fmt.Errorf("%w: non-conversation action in the live turn", ErrTurnFailed)
			}
		case msg.Method == "turn/completed" && event.Turn.ID == turnID:
			if event.Turn.Status != "completed" {
				return "", ErrTurnFailed
			}
			// Stop racing the deadline against the final read: a committed
			// reply must not be lost to a boundary cancel, and the terminal
			// read uses the caller's own bounded context.
			deadline.Stop()
			items, readErr := client.items(ctx, turnID, 8)
			if readErr != nil {
				return "", readErr
			}
			// The persisted history is the authority: the live stream only
			// proved ownership for the interrupt decision above.
			owned := len(items) > 0 && classifyWakeItem(items[0], key) == wakeItemClean &&
				!turnHasOtherUser(items, key)
			reply, err := confirmFromItems(key, items)
			if err != nil || !owned {
				return "", err
			}
			return reply, nil
		}
	}
}

// deadlineOf bounds one Start call. The runner's step context already caps
// it; this keeps the wake turn from holding the owner's thread longer than
// the delivery budget even when called with a bare context.
func deadlineOf(ctx context.Context) time.Time {
	if d, ok := ctx.Deadline(); ok {
		return d
	}
	return time.Now().Add(3 * time.Minute)
}

// Recover confirms one committed delivery from the owner thread's persisted
// history without starting another turn or asking the provider again.
//
// The wake delivery is bound uniquely: every turn carrying the delivery key
// or the wake marker counts as a match (polluted matches count too), and
// exactly one match may exist. The matched turn must hold exactly one user
// message carrying this delivery's key, only conversation items, a completed
// status and one final assistant reply. Zero, multiple or polluted matches,
// a turn that ran tools, or an in-progress turn never produce a room reply,
// so later private conversation can never be published.
func (e *CodexLiveEngine) Recover(ctx context.Context, key, id string) (string, string, error) {
	if !codexLiveKey.MatchString(key) {
		return "", "", errors.New("invalid live-thread delivery key")
	}
	client, err := e.dial(ctx)
	if err != nil {
		// Recovery runs after a possibly-started turn. A failed dial says
		// nothing about that turn, so the delivery stays pending: the next
		// attempt redials and re-reads history instead of re-running the
		// prompt or marking the delivery failed.
		return "", "", fmt.Errorf("%w: recovery could not attach: %v", ErrRuntimePending, err)
	}
	defer client.Close()
	if err = verifyThreadPolicy(ctx, client); err != nil {
		// Only a definite daemon answer (thread lost, or a policy/identity
		// rejection) fails the delivery; a transport failure while
		// re-verifying the thread says nothing about a committed reply, so
		// it stays pending like every other unread history.
		if errors.Is(err, errLiveThreadLost) || isPolicyRejection(err) {
			return "", "", err
		}
		return "", "", fmt.Errorf("%w: recovery could not re-verify the bound thread: %v", ErrRuntimePending, err)
	}
	// A journaled turn ID stops the scan as soon as it is found; without one,
	// only the newest turns are scanned so recovery never walks a whole
	// history. Both scans stay bounded either way. A broken history read says
	// nothing about a committed reply, so it stays pending instead of failing.
	//
	// ambiguousStart marks the ID-less variant that follows an ambiguous
	// turn/start outcome: a wake turn the daemon may have accepted before
	// erroring may not be persisted yet, so an incomplete match there stays
	// pending instead of failing closed (round-9 finding: a transient
	// turn/start error must never lose a possibly-started turn).
	ambiguousStart := id == ""
	scan, err := client.summaryTurns(ctx, id)
	if err != nil {
		if errors.Is(err, errTurnOutsideWindow) {
			// The daemon definitively answered that the journaled turn is
			// not among the recoverable turns: re-scanning the same window
			// would loop forever. Fail the delivery visibly instead.
			return "", "", err
		}
		return "", "", recoveryTransportError(err)
	}
	var match *liveTurnSummary
	var matchItems []codexItem
	hits := 0
	// inProgress reports whether the scanned window contains a running turn.
	// A journaled wake turn whose user item is not persisted yet must stay
	// pending instead of failing the uniqueness check while it runs.
	inProgress := false
	for i, turn := range scan {
		if id != "" && turn.ID != id {
			continue
		}
		if id != "" && turn.ID == id && turn.Status == "inProgress" {
			inProgress = true
			continue
		}
		if ambiguousStart && turn.Status == "inProgress" {
			// A running turn with no persisted wake item yet may be this
			// delivery's start that raced the error answer. Stay pending
			// instead of failing a possibly-started turn permanently.
			inProgress = true
			continue
		}
		items, err := client.items(ctx, turn.ID, 10)
		if errors.Is(err, errItemsTooLarge) {
			// An oversized owner turn is never this delivery's wake turn
			// (a wake turn is one user message plus one conversation
			// reply), so it cannot contain the match. Skipping it keeps
			// recovery of the rest of the thread intact.
			continue
		}
		if err != nil {
			return "", "", recoveryTransportError(err)
		}
		var clean, polluted int
		for _, item := range items {
			switch classifyWakeItem(item, key) {
			case wakeItemClean:
				clean++
			case wakeItemPolluted:
				// A marker without the delivery key can be the owner
				// resubmitting the same text: it counts toward uniqueness
				// but never confirms a delivery.
				polluted++
			default:
			}
		}
		if clean > 0 || polluted > 0 {
			hits++
			if clean == 1 && polluted == 0 {
				match, matchItems = &scan[i], items
			}
		}
	}
	if inProgress {
		// The journaled turn is still running; its committed reply can only
		// be confirmed once it completes. Stay pending (bounded by the
		// runner's pending budget) instead of failing permanently.
		return "", "", ErrRuntimePending
	}
	if hits != 1 || match == nil {
		return "", "", errors.New("live thread history does not uniquely confirm this wake delivery")
	}
	status := match.Status
	if status != "completed" {
		if status == "inProgress" {
			return "", "", ErrRuntimePending
		}
		return "", "", errors.New("the live wake turn did not complete successfully")
	}
	reply, err := confirmFromItems(key, matchItems)
	if err != nil {
		return "", "", err
	}
	return match.ID, reply, nil
}

// recoveryTransportError maps a history-read failure that is not a definite
// answer from persisted history to ErrRuntimePending: a broken connection, a
// write error, a timeout or any transport failure must keep the delivery
// recoverable, because a committed reply may already exist. Only a real
// daemon answer (a serverError or a clean result) passes through unchanged,
// so a definite "no" or a confirmed reply is never turned into a retry.
func recoveryTransportError(err error) error {
	if err == nil {
		return nil
	}
	var rejected *serverError
	if errors.As(err, &rejected) {
		if rejected.Transient() {
			// A daemon-side internal error is not an answer about this
			// thread: the delivery stays recoverable.
			return fmt.Errorf("%w: the daemon answered with an internal error: %v", ErrRuntimePending, err)
		}
		// The daemon answered definitively about this thread; keep it.
		return err
	}
	return fmt.Errorf("%w: recovery could not read the thread history: %v", ErrRuntimePending, err)
}

// confirmFromItems validates a loaded turn's items: exactly this delivery's
// single user message plus one final assistant reply, with reasoning allowed
// and nothing else. It is shared by recovery and the live completion path.
func confirmFromItems(key string, items []codexItem) (string, error) {
	var users int
	var reply string
	var answers int
	for _, item := range items {
		switch {
		case item.Type == "userMessage":
			users++
			if classifyWakeItem(item, key) != wakeItemClean {
				return "", fmt.Errorf("%w: the live turn carries an owner message; its reply is private and must not be published", ErrTurnFailed)
			}
		case item.Type == "agentMessage":
			if item.Phase == "" || item.Phase == "final_answer" {
				answers++
				reply = item.Text
			}
		case item.Type == "reasoning":
			// Reasoning is conversation context, not an action.
		default:
			return "", fmt.Errorf("%w: non-conversation item %q in the live turn", ErrTurnFailed, item.Type)
		}
	}
	if users != 1 || answers != 1 || strings.TrimSpace(reply) == "" {
		return "", fmt.Errorf("%w: the live turn is not exactly one wake question with one committed reply", ErrTurnFailed)
	}
	return reply, nil
}

func hasWakeMarker(item codexItem, key string) bool {
	for _, text := range itemTexts(item) {
		if strings.HasPrefix(text, wakeMarker(key)) {
			return true
		}
	}
	return false
}

// wakeItemState classifies a user message against this delivery's key. Only
// the daemon-echoed clientId equal to the 64-hex key confirms a delivery.
// The wake marker text also embeds the key, but an owner resubmitting the
// same text would carry that marker too, so a marker without the echoed key
// is a polluted match: it counts toward uniqueness and blocks publishing,
// yet never confirms. A daemon that does not echo clientId therefore fails
// closed everywhere instead of guessing.
type wakeItemState int

const (
	wakeItemForeign wakeItemState = iota
	wakeItemClean
	wakeItemPolluted
)

func classifyWakeItem(item codexItem, key string) wakeItemState {
	if item.Type != "userMessage" {
		return wakeItemForeign
	}
	switch {
	case item.ClientID == key:
		return wakeItemClean
	case hasWakeMarker(item, key):
		// The marker text embeds the delivery key, but so would any copy
		// of the same text; only the echoed clientId can confirm it.
		return wakeItemPolluted
	default:
		return wakeItemForeign
	}
}

func turnHasOtherUser(items []codexItem, key string) bool {
	var users int
	for _, item := range items {
		if item.Type != "userMessage" {
			continue
		}
		users++
		if classifyWakeItem(item, key) != wakeItemClean {
			return true
		}
	}
	return users > 1
}

// CodexThreadUUID accepts the canonical UUID spelling used by Codex threads.
func CodexThreadUUID(thread string) bool {
	return codexThreadUUID(thread)
}

func codexThreadUUID(thread string) bool {
	if len(thread) != 36 {
		return false
	}
	for i, ch := range thread {
		switch {
		case ch == '-' && (i == 8 || i == 13 || i == 18 || i == 23):
		case ch >= '0' && ch <= '9' || ch >= 'a' && ch <= 'f' || ch >= 'A' && ch <= 'F':
		default:
			return false
		}
	}
	return true
}

type daemonInfo struct {
	Status string `json:"status"`
	Socket string `json:"socketPath"`
	// Version is the daemon's own app-server version string. The 0.180
	// daemon reports it as "appServerVersion" (and "cliVersion"); a
	// running daemon always carries one, so its absence means the answer
	// did not come from a real daemon.
	Version string `json:"appServerVersion"`
}

func daemonStatus(ctx context.Context, bin string) (daemonInfo, error) {
	if bin == "" {
		bin = "codex"
	}
	queryCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(queryCtx, bin, "app-server", "daemon", "version")
	out, err := cmd.Output()
	if err != nil {
		// Keep the daemon's own stderr so an operator (and the probe) can
		// see why the status query failed instead of a generic message.
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && len(exitErr.Stderr) > 0 {
			return daemonInfo{}, fmt.Errorf("could not query the local Codex app-server daemon: %s", strings.TrimSpace(string(exitErr.Stderr)))
		}
		return daemonInfo{}, fmt.Errorf("could not query the local Codex app-server daemon: %v", err)
	}
	var info daemonInfo
	if json.Unmarshal(out, &info) != nil {
		return daemonInfo{}, errors.New("local Codex app-server daemon returned invalid status")
	}
	if info.Status != "running" || info.Socket == "" || info.Version == "" {
		return daemonInfo{}, errors.New("the local Codex app-server daemon is not running; live-thread binding is unavailable")
	}
	return info, nil
}

// liveClient is a short-lived connection to the running daemon over its Unix
// control socket (JSON-RPC in RFC6455 WebSocket frames). The engine holds no
// process or listener: every operation attaches, uses and detaches one client.
type liveClient struct {
	rpcConn
	thread string
}

// liveSocketURL is the fixed loopback origin used for the WebSocket upgrade
// over the daemon's Unix control socket. The host is never resolved; the
// custom dialer below always dials the Unix socket path.
const liveSocketURL = "ws://localhost/codex-app-server"

// spawnLiveClient attaches one short-lived client to the running daemon by
// upgrading a standard HTTP request over the daemon's Unix control socket
// (RFC6455) and speaking JSON-RPC on it. This is the transport the Codex
// app-server control socket actually serves: the `codex app-server proxy`
// stdio shim of the installed CLI generation does not complete its control
// handshake and serves nothing, so this runner dials the socket directly
// instead of spawning any process of its own.
func spawnLiveClient(ctx context.Context, opts CodexLiveOptions) (*liveClient, error) {
	info, err := daemonStatus(ctx, opts.CodexBin)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrRuntimeQueued, err)
	}
	dialer := websocket.Dialer{
		NetDialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", info.Socket)
		},
		HandshakeTimeout: 15 * time.Second,
	}
	dialCtx, cancelDial := context.WithTimeout(ctx, 15*time.Second)
	conn, resp, err := dialer.DialContext(dialCtx, liveSocketURL, nil)
	cancelDial()
	if err != nil {
		status := 0
		if resp != nil {
			status = resp.StatusCode
		}
		return nil, fmt.Errorf("%w: could not attach to the local Codex app-server daemon control socket: %v (HTTP %d)", ErrRuntimeQueued, err, status)
	}
	client := &liveClient{thread: opts.Thread}
	client.messages = make(chan codexRPC, 64)
	client.stdin = wsWriteCloser{conn}
	client.encoder = json.NewEncoder(wsWriter{conn})
	client.done = make(chan struct{})
	// Owner-thread approval and elicitation requests are never this runner's
	// to answer; they are ignored, not decided.
	client.ignoreServerRequests = true
	// closeSignal unblocks the reader if it is parked on a full messages
	// channel when Close runs: closing the connection alone cannot free a
	// send that is already blocked. The reader only ever selects on this
	// signal while forwarding a frame, so it never drops a frame during a
	// normal read; the send either completes or the whole client is closing.
	closeSignal := make(chan struct{})
	var closeOnce sync.Once
	client.cancel = func() {
		closeOnce.Do(func() { close(closeSignal) })
		_ = conn.Close()
	}
	go func() {
		defer close(client.done)
		defer close(client.messages)
		readWebSocketRPC(conn, client.messages, closeSignal)
	}()
	initCtx, initCancel := context.WithTimeout(ctx, 15*time.Second)
	defer initCancel()
	if err = client.call(initCtx, "initialize", map[string]any{
		"clientInfo":   map[string]string{"name": "goosecab_wake_live", "version": "1.0.0"},
		"capabilities": map[string]bool{"experimentalApi": true},
	}, nil, nil); err != nil {
		client.Close()
		// An attach that never completed the handshake has no turn: the
		// delivery stays queued and the runner retries instead of exiting.
		return nil, fmt.Errorf("%w: %v", ErrRuntimeQueued, err)
	}
	if err = client.encoder.Encode(map[string]string{"method": "initialized"}); err != nil {
		client.Close()
		return nil, fmt.Errorf("%w: %v", ErrRuntimeQueued, err)
	}
	return client, nil
}

// wsWriter adapts the WebSocket connection to the JSON line encoder used by
// rpcConn: every Encode writes one text message, matching the JSONL framing
// the app-server protocol uses on this transport.
type wsWriter struct{ conn *websocket.Conn }

func (w wsWriter) Write(p []byte) (int, error) {
	if err := w.conn.WriteMessage(websocket.TextMessage, p); err != nil {
		return 0, err
	}
	return len(p), nil
}

// wsWriteCloser adapts the connection for rpcConn's stdin field.
type wsWriteCloser struct{ conn *websocket.Conn }

func (w wsWriteCloser) Write(p []byte) (int, error) { return wsWriter{w.conn}.Write(p) }
func (w wsWriteCloser) Close() error                { return w.conn.Close() }

// readWebSocketRPC forwards daemon messages into the shared rpc channel.
// A closed connection or a transport-level read failure ends the stream,
// which surfaces to callers as errConnClosed through the closed messages
// channel; a single frame that does not parse as JSON-RPC is skipped
// without ending the stream. While the consumer is actively reading, a full
// channel blocks the reader instead of dropping frames: losing a
// turn/completed or the wake message event would make the runner hang or
// lose the ability to interrupt its own turn, so backpressure is the safe
// behavior. The stop signal is only ever closed by the client's own Close:
// when the whole client is being torn down, a parked forward must not hold
// Close forever.
func readWebSocketRPC(conn *websocket.Conn, sink chan<- codexRPC, stop <-chan struct{}) {
	conn.SetReadLimit(4 << 20)
	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			return
		}
		var item codexRPC
		if json.Unmarshal(data, &item) != nil {
			continue
		}
		select {
		case sink <- item:
		case <-stop:
			return
		}
	}
}

type liveThreadInfo struct {
	ID        string
	Status    string
	Ephemeral bool
	// HistoryMode is the daemon's persisted item history mode. Recovery only
	// trusts "paginated" threads: an unverified mode could omit tool items
	// from the persisted history and make a tool-using turn look clean.
	HistoryMode string
	Sandbox     struct {
		Type          string
		NetworkAccess bool
	}
	ApprovalPolicy string
}

func (c *liveClient) resume(ctx context.Context) (liveThreadInfo, error) {
	var result struct {
		Thread struct {
			ID          string `json:"id"`
			Ephemeral   bool   `json:"ephemeral"`
			HistoryMode string `json:"historyMode"`
			Status      struct {
				Type string `json:"type"`
			} `json:"status"`
		} `json:"thread"`
		ApprovalPolicy string `json:"approvalPolicy"`
		Sandbox        struct {
			Type          string `json:"type"`
			NetworkAccess *bool  `json:"networkAccess"`
		} `json:"sandbox"`
	}
	info := liveThreadInfo{}
	err := c.call(ctx, "thread/resume", map[string]any{"threadId": c.thread, "excludeTurns": true}, &result, nil)
	if err != nil {
		// Only a server-level rejection means the daemon answered "no" for
		// this thread. Timeouts, closed stdio and transport failures stay
		// plain errors so a broken connection is never reported as a lost
		// thread. The daemon's own message is preserved inside the wrap so
		// the operator sees why, while errors.Is still detects the loss.
		// A transient internal error (-32603) is never an answer about this
		// thread: it stays a plain recoverable error.
		if rejected, ok := err.(*serverError); ok {
			if rejected.Transient() {
				return info, err
			}
			return info, fmt.Errorf("%w (%s rejected thread/resume: %s)", errLiveThreadLost, rejected.method, rejected.message)
		}
		return info, err
	}
	info.ID, info.Status, info.Ephemeral = result.Thread.ID, result.Thread.Status.Type, result.Thread.Ephemeral
	info.HistoryMode = result.Thread.HistoryMode
	info.ApprovalPolicy = result.ApprovalPolicy
	info.Sandbox.Type = result.Sandbox.Type
	// A missing networkAccess flag is not proof of no network: only an
	// explicit false confirms the thread is offline.
	info.Sandbox.NetworkAccess = result.Sandbox.NetworkAccess != nil && *result.Sandbox.NetworkAccess
	if result.Sandbox.NetworkAccess == nil && result.Sandbox.Type == "readOnly" {
		return info, errors.New("the bound thread did not report its network access")
	}
	if info.ID != c.thread {
		return info, errors.New("the daemon returned a different thread for the bound ID")
	}
	return info, nil
}

func (c *liveClient) threadStatus(ctx context.Context) (string, error) {
	var result struct {
		Thread struct {
			ID     string `json:"id"`
			Status struct {
				Type string `json:"type"`
			} `json:"status"`
		} `json:"thread"`
	}
	if err := c.call(ctx, "thread/read", map[string]any{"threadId": c.thread}, &result, nil); err != nil {
		// Only a server-level rejection means the daemon answered "no" for
		// this thread; timeouts and transport failures stay plain errors.
		// A transient internal error (-32603) is not an answer about this
		// thread (round-9 finding): it stays a plain recoverable error so a
		// Start that hits it keeps the delivery queued instead of stranding
		// the journal in "starting" for a failed recovery.
		if rejected, ok := err.(*serverError); ok {
			if rejected.Transient() {
				return "", err
			}
			return "", errLiveThreadLost
		}
		return "", err
	}
	if result.Thread.ID != c.thread {
		return "", errors.New("the daemon returned a different thread for the bound ID")
	}
	switch result.Thread.Status.Type {
	case "idle", "notLoaded", "active":
		return result.Thread.Status.Type, nil
	default:
		return "", fmt.Errorf("bound live thread status %q is not wakeable", result.Thread.Status.Type)
	}
}

// summaryTurn pages the owner thread's turns newest-first with summary items
// only, so recovery can prefilter without loading every historical item.
// With a journaled turn ID the scan stops as soon as that turn is found and
// stays within a bounded window; without one it stops after the newest
// window so a large history can never exhaust recovery.
type liveTurnSummary struct {
	ID     string
	Status string
}

func (c *liveClient) summaryTurns(ctx context.Context, journaled string) ([]liveTurnSummary, error) {
	// A journaled ID may live further back in the thread, so it pages up to
	// 32 pages of 50 turns. An ID-less scan is bounded to the newest 10
	// turns: a wake delivery is always recent, and an unbounded walk of an
	// old history could otherwise exhaust recovery.
	maxTurns := 32 * 50
	if journaled == "" {
		maxTurns = 10
	}
	var out []liveTurnSummary
	cursor := ""
	for page := 0; page < 32 && len(out) < maxTurns; {
		params := map[string]any{"threadId": c.thread, "limit": 50, "sortDirection": "desc", "itemsView": "summary"}
		if cursor != "" {
			params["cursor"] = cursor
		}
		var result struct {
			Data []struct {
				ID     string `json:"id"`
				Status string `json:"status"`
			} `json:"data"`
			NextCursor string `json:"nextCursor"`
		}
		if err := c.call(ctx, "thread/turns/list", params, &result, nil); err != nil {
			return nil, err
		}
		page++
		for _, turn := range result.Data {
			out = append(out, liveTurnSummary{ID: turn.ID, Status: turn.Status})
			if journaled != "" && turn.ID == journaled {
				return out, nil
			}
			if len(out) >= maxTurns {
				break
			}
		}
		if result.NextCursor == "" {
			return out, nil
		}
		cursor = result.NextCursor
	}
	if journaled != "" {
		return nil, errTurnOutsideWindow
	}
	return out, nil
}

// items reads one turn's persisted items with full detail, verbatim: callers
// apply their own conversation guard, so no filtering happens here. Every
// entry must belong to the requested turn. maxPages bounds paging; a turn
// that does not fit within the bound reports errItemsTooLarge.
func (c *liveClient) items(ctx context.Context, turnID string, maxPages int) ([]codexItem, error) {
	var items []codexItem
	cursor := ""
	for page := 0; page < maxPages; page++ {
		params := map[string]any{"threadId": c.thread, "turnId": turnID, "limit": 100}
		if cursor != "" {
			params["cursor"] = cursor
		}
		var result struct {
			Data []struct {
				TurnID string    `json:"turnId"`
				Item   codexItem `json:"item"`
			} `json:"data"`
			NextCursor string `json:"nextCursor"`
		}
		if err := c.call(ctx, "thread/items/list", params, &result, nil); err != nil {
			return nil, err
		}
		for _, entry := range result.Data {
			if entry.TurnID != "" && entry.TurnID != turnID {
				return nil, fmt.Errorf("the daemon returned an item from another turn (%s) for turn %s", entry.TurnID, turnID)
			}
			items = append(items, entry.Item)
		}
		if result.NextCursor == "" {
			return items, nil
		}
		cursor = result.NextCursor
	}
	return nil, errItemsTooLarge
}

// interrupt stops only this runner's own, ownership-proven wake turn and
// waits briefly for the response. It is never called for any other turn in
// the owner thread, and its own timeout bounds the wait.
func (c *liveClient) interrupt(turnID string) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = c.call(ctx, "turn/interrupt", map[string]any{"threadId": c.thread, "turnId": turnID}, nil, nil)
}
