package wakerunner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func codexFixture(input ...string) (*Codex, *bytes.Buffer) {
	ch := make(chan codexRPC, len(input))
	for _, data := range input {
		var msg codexRPC
		if err := json.Unmarshal([]byte(data), &msg); err != nil {
			panic(err)
		}
		ch <- msg
	}
	close(ch)
	var output bytes.Buffer
	return &Codex{rpcConn: rpcConn{messages: ch, encoder: json.NewEncoder(&output)}, thread: "bound"}, &output
}

func TestCodexStartsKnownThreadAndUsesTerminalAnswer(t *testing.T) {
	c, requests := codexFixture(
		`{"id":1,"result":{"turn":{"id":"turn-1","status":"inProgress"}}}`,
		`{"method":"turn/started","params":{"threadId":"other","turn":{"id":"turn-1"}}}`,
		`{"method":"turn/started","params":{"threadId":"bound","turn":{"id":"turn-1"}}}`,
		`{"id":90,"method":"item/commandExecution/requestApproval"}`,
		`{"method":"item/completed","params":{"threadId":"bound","turnId":"different","item":{"type":"agentMessage","phase":"final_answer","text":"wrong turn"}}}`,
		`{"method":"item/completed","params":{"threadId":"bound","turnId":"turn-1","item":{"type":"agentMessage","phase":"commentary","text":"progress"}}}`,
		`{"method":"item/completed","params":{"threadId":"bound","turnId":"turn-1","item":{"type":"agentMessage","phase":"final_answer","text":"one answer"}}}`,
		`{"method":"turn/completed","params":{"threadId":"bound","turn":{"id":"turn-1","status":"completed"}}}`,
	)
	var turns []string
	reply, err := c.Start(context.Background(), "wake-1", "synthetic reply only", func(id string) error {
		turns = append(turns, id)
		return nil
	})
	if err != nil || reply != "one answer" || len(turns) != 1 || turns[0] != "turn-1" {
		t.Fatalf("cannot verify turn: %v %q %v", turns, reply, err)
	}
	wire := requests.String()
	for _, want := range []string{`"threadId":"bound"`, `"clientUserMessageId":"wake-1"`, `"networkAccess":false`, `"code":-32601`} {
		if !strings.Contains(wire, want) {
			t.Fatalf("missing %s in stdio requests: %s", want, wire)
		}
	}
}

func TestCodexRejectsNonConversationAndRecoversTranscriptByKey(t *testing.T) {
	c, _ := codexFixture(
		`{"id":1,"result":{"turn":{"id":"turn-1","status":"inProgress"}}}`,
		`{"method":"turn/started","params":{"threadId":"bound","turn":{"id":"turn-1"}}}`,
		`{"method":"item/started","params":{"threadId":"bound","turnId":"turn-1","item":{"type":"commandExecution"}}}`,
	)
	if reply, err := c.Start(context.Background(), "wake-1", "synthetic", func(string) error { return nil }); reply != "" || !errors.Is(err, ErrTurnFailed) {
		t.Fatalf("non-conversation call accepted: %q %v", reply, err)
	}
	c, requests := codexFixture(`{"id":1,"result":{"thread":{"turns":[
		{"id":"unrelated","status":"completed","items":[{"type":"userMessage","clientId":"other"},{"type":"agentMessage","text":"wrong answer"}]},
		{"id":"original","status":"completed","items":[{"type":"userMessage","clientId":"wake-1"},{"type":"agentMessage","text":"durable answer"}]}
	]}}}`)
	id, reply, err := c.Recover(context.Background(), "wake-1", "")
	if err != nil || id != "original" || reply != "durable answer" || strings.Contains(requests.String(), "turn/start") {
		t.Fatalf("uncertain start was not reconciled read-only: %q %q %v %s", id, reply, err, requests.String())
	}
}
