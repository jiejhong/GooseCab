package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const openCodeFixtureProvider = "goosecab-local"
const openCodeFixtureModel = "fixture-reply"

type openCodeFixtureCase struct {
	eventID string
	text    string
	reply   string
}

var openCodeFixtureCases = []openCodeFixtureCase{
	{"wake-open-code:first", "@target synthetic-first", "first fixed fixture reply"},
	{"wake-open-code:second", "@target synthetic-second", "second fixed fixture reply"},
}

type openCodeFixtureRequest struct {
	input   string
	release chan struct{}
}

type openCodeProviderFixture struct {
	requests chan openCodeFixtureRequest
	success  atomic.Int32
	rejected atomic.Int32
}

func (f *openCodeProviderFixture) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet && r.URL.Path == "/healthz" {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method != http.MethodPost || r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "" {
		f.rejected.Add(1)
		http.Error(w, "fixture accepts only unauthenticated local chat completions", http.StatusBadRequest)
		return
	}
	input, err := openCodeFixtureInput(http.MaxBytesReader(w, r.Body, 128<<10))
	if err != nil {
		f.rejected.Add(1)
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var reply string
	for _, entry := range openCodeFixtureCases {
		if strings.HasSuffix(input, "\n"+entry.text) {
			reply = entry.reply
			break
		}
	}
	flusher, ok := w.(http.Flusher)
	if reply == "" || !ok || f.success.Add(1) > int32(len(openCodeFixtureCases)) {
		f.rejected.Add(1)
		http.Error(w, "fixture input is unexpected or repeated", http.StatusBadRequest)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	encode := func(choices []map[string]any, usage map[string]int) error {
		frame := map[string]any{"id": "chatcmpl-fixture", "object": "chat.completion.chunk", "created": 1,
			"model": openCodeFixtureModel, "choices": choices}
		if usage != nil {
			frame["usage"] = usage
		}
		raw, err := json.Marshal(frame)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(w, "data: %s\n\n", raw)
		return err
	}
	if encode([]map[string]any{{"index": 0, "delta": map[string]string{"role": "assistant", "content": reply}, "finish_reason": nil}}, nil) != nil {
		return
	}
	flusher.Flush()

	// Hold the terminal frame until the caller sees the Gateway's started
	// receipt. A finished completion must not masquerade as a start signal.
	request := openCodeFixtureRequest{input: input, release: make(chan struct{})}
	select {
	case f.requests <- request:
	case <-r.Context().Done():
		return
	}
	select {
	case <-request.release:
	case <-r.Context().Done():
		return
	}
	if encode([]map[string]any{{"index": 0, "delta": map[string]any{}, "finish_reason": "stop"}}, nil) != nil ||
		encode([]map[string]any{}, map[string]int{"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}) != nil {
		return
	}
	_, _ = io.WriteString(w, "data: [DONE]\n\n")
	flusher.Flush()
}

func openCodeFixtureInput(body io.Reader) (string, error) {
	var input struct {
		Model     string            `json:"model"`
		Stream    bool              `json:"stream"`
		Tools     []json.RawMessage `json:"tools"`
		Functions []json.RawMessage `json:"functions"`
		Messages  []struct {
			Role      string            `json:"role"`
			Content   json.RawMessage   `json:"content"`
			ToolCalls []json.RawMessage `json:"tool_calls"`
		} `json:"messages"`
	}
	dec := json.NewDecoder(body)
	if err := dec.Decode(&input); err != nil || dec.Decode(new(any)) != io.EOF ||
		input.Model != openCodeFixtureModel || !input.Stream || len(input.Tools) != 0 || len(input.Functions) != 0 {
		return "", errors.New("expected a streaming request for the fixed model without tools")
	}
	var lastInput string
	for _, message := range input.Messages {
		if message.Role == "tool" || message.Role == "function" || len(message.ToolCalls) != 0 {
			return "", errors.New("fixture received tool history")
		}
		if message.Role != "user" {
			continue
		}
		var text string
		if json.Unmarshal(message.Content, &text) != nil {
			var parts []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			}
			if json.Unmarshal(message.Content, &parts) != nil {
				return "", errors.New("invalid fixture user message")
			}
			var joined strings.Builder
			for _, part := range parts {
				if part.Type != "text" {
					return "", errors.New("unexpected fixture input part")
				}
				joined.WriteString(part.Text)
			}
			text = joined.String()
		}
		lastInput = text
	}
	if lastInput == "" {
		return "", errors.New("fixture requires a user message")
	}
	return lastInput, nil
}

func TestOpenCodeLoopbackProviderContract(t *testing.T) {
	const base = `{"model":"fixture-reply","stream":true,"messages":[{"role":"user","content":[{"type":"text","text":"Wake\n@target synthetic-first"}]}]`
	if text, err := openCodeFixtureInput(strings.NewReader(base + "}")); err != nil || text != "Wake\n@target synthetic-first" {
		t.Fatalf("text request was not accepted: %q (%v)", text, err)
	}
	for _, extra := range []string{
		`,"tools":[{"type":"function"}]}`,
		`,"functions":[{"name":"unexpected"}]}`,
		`} {}`,
	} {
		if _, err := openCodeFixtureInput(strings.NewReader(base + extra)); err == nil {
			t.Fatalf("invalid or tool-enabled request accepted: %s", extra)
		}
	}
}

func TestOpenCodeLoopbackProviderCompletion(t *testing.T) {
	fixture := &openCodeProviderFixture{requests: make(chan openCodeFixtureRequest)}
	server := httptest.NewServer(fixture)
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	input := `{"model":"fixture-reply","stream":true,"messages":[{"role":"user","content":"Wake\n@target synthetic-first"}]}`
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/v1/chat/completions", strings.NewReader(input))
	if err != nil {
		t.Fatal(err)
	}
	res, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	stream := bufio.NewReader(res.Body)
	chunk, err := stream.ReadString('\n')
	if err != nil || !strings.Contains(chunk, openCodeFixtureCases[0].reply) || strings.Contains(chunk, `"finish_reason":"stop"`) {
		t.Fatalf("expected a nonterminal first chunk: %q (%v)", chunk, err)
	}
	select {
	case request := <-fixture.requests:
		if !strings.HasSuffix(request.input, openCodeFixtureCases[0].text) {
			t.Fatal("unexpected fixture input")
		}
		close(request.release)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	final, err := io.ReadAll(stream)
	if err != nil || !strings.Contains(string(final), `"finish_reason":"stop"`) || !strings.Contains(string(final), "data: [DONE]") {
		t.Fatalf("fixture did not emit a terminal frame: %s (%v)", final, err)
	}
}
