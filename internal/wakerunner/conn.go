package wakerunner

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// rpcConn is the shared JSON-RPC stdio machinery for Codex app-server
// connections. Server-initiated requests are always rejected: the adapters
// never approve tool, approval or elicitation requests on behalf of a room.
type rpcConn struct {
	messages chan codexRPC
	stdin    io.WriteCloser
	encoder  *json.Encoder
	lastID   int
	cancel   context.CancelFunc
	done     chan struct{}
	// ignoreServerRequests keeps the connection from answering (or thereby
	// deciding) owner-thread approval or elicitation requests that belong to
	// turns this runner never started.
	ignoreServerRequests bool
}

// errConnClosed marks a transport-level connection loss (the peer's stdio
// ended). It is distinct from any daemon answer and from a rejected call.
var errConnClosed = errors.New("Codex app-server stdio closed")

// serverError marks a JSON-RPC level rejection from the app-server, so
// callers can tell "the daemon answered no" from a broken connection.
type serverError struct {
	method  string
	message string
	// code is the JSON-RPC error code. -32603 (internal error) marks a
	// daemon-side fault that may be transient, never a thread-policy or
	// identity answer; callers must not treat it as a definite "no".
	code int
}

// jsonRPCInternalError is the JSON-RPC standard code for an internal error.
const jsonRPCInternalError = -32603

// Transient reports whether this rejection is a daemon-side internal error
// that may resolve on a later attempt. It is never a policy or identity
// answer, so a delivery must stay recoverable instead of failing closed.
func (e *serverError) Transient() bool { return e.code == jsonRPCInternalError }

func (e *serverError) Error() string {
	if e.message == "" {
		return "Codex app-server rejected " + e.method
	}
	return "Codex app-server rejected " + e.method + ": " + e.message
}

// DaemonMessage returns the daemon's own rejection text, when it provided
// one, so the journal shows the real reason a live thread refused a turn.
func (e *serverError) DaemonMessage() string { return e.message }

func (c *rpcConn) Close() {
	c.cancel()
	_ = c.stdin.Close()
	<-c.done
}

func (c *rpcConn) next(ctx context.Context) (codexRPC, error) {
	for {
		select {
		case <-ctx.Done():
			return codexRPC{}, ctx.Err()
		case msg, ok := <-c.messages:
			if !ok {
				return msg, errConnClosed
			}
			if msg.Method != "" && len(msg.ID) != 0 {
				if c.ignoreServerRequests {
					// Never approve, deny or otherwise decide a request that is
					// not this runner's own wake turn.
					continue
				}
				// Never approve an app-server request or forward it to a room.
				if err := c.encoder.Encode(map[string]any{"id": msg.ID, "error": map[string]any{
					"code": -32601, "message": "Unavailable in the GooseCab reply-only adapter",
				}}); err != nil {
					return msg, err
				}
				continue
			}
			return msg, nil
		}
	}
}

func (c *rpcConn) call(ctx context.Context, method string, params any, dst any, notify func(codexRPC) error) error {
	c.lastID++
	id := c.lastID
	if err := c.encoder.Encode(map[string]any{"id": id, "method": method, "params": params}); err != nil {
		return err
	}
	for {
		msg, err := c.next(ctx)
		if err != nil {
			return err
		}
		if string(msg.ID) == fmt.Sprint(id) {
			if len(msg.Error) != 0 {
				var payload struct {
					Code    int    `json:"code"`
					Message string `json:"message"`
				}
				json.Unmarshal(msg.Error, &payload)
				return &serverError{method: method, message: payload.Message, code: payload.Code}
			}
			if len(msg.Result) == 0 {
				// A response with neither result nor error is not an answer:
				// treat it as a transport problem, never as a daemon rejection.
				return fmt.Errorf("Codex app-server returned an empty response for %s", method)
			}
			if dst != nil {
				return json.Unmarshal(msg.Result, dst)
			}
			return nil
		}
		if notify != nil {
			if err := notify(msg); err != nil {
				return err
			}
		}
	}
}

func scanCodexRPC(lifetime context.Context, stdout io.Reader, sink chan<- codexRPC) {
	scan := bufio.NewScanner(stdout)
	scan.Buffer(make([]byte, 64<<10), 4<<20)
	for scan.Scan() {
		var item codexRPC
		if json.Unmarshal(scan.Bytes(), &item) != nil {
			return
		}
		select {
		case sink <- item:
		case <-lifetime.Done():
			return
		}
	}
}
