//go:build linux

package wakerunner

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"regexp"
	"strings"
	"sync"
)

type claudeEgress struct {
	key      string
	model    string
	outbound *http.Client
	mu       sync.Mutex
	active   context.Context
	expected string
	used     bool
}

var claudeBetaHeader = regexp.MustCompile(`^[a-z0-9, -]{1,512}$`)

// Called only by the runner under the exclusive wake binding. Accept at most
// one API invocation for the active model input, including on HTTP retry.
func (e *claudeEgress) arm(ctx context.Context, body string) func() {
	e.mu.Lock()
	e.active, e.expected, e.used = ctx, body, false
	e.mu.Unlock()
	return func() {
		e.mu.Lock()
		e.active, e.expected, e.used = nil, "", true
		e.mu.Unlock()
	}
}

func (e *claudeEgress) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	refuse := func(status int) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, `{"type":"error","error":{"type":"invalid_request_error","message":"isolated reply-only relay refused request"}}`)
	}
	if r.Method != "POST" || r.URL.Path != "/v1/messages" || (r.URL.RawQuery != "" && r.URL.RawQuery != "beta=true") {
		refuse(http.StatusForbidden)
		return
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		refuse(http.StatusRequestEntityTooLarge)
		return
	}
	var request map[string]json.RawMessage
	if json.Unmarshal(data, &request) != nil {
		refuse(http.StatusBadRequest)
		return
	}
	e.mu.Lock()
	active := e.active
	if active == nil || active.Err() != nil || e.used || !claudeReadOnlyRequest(request, e.model, e.expected) {
		e.mu.Unlock()
		refuse(http.StatusForbidden)
		return
	}
	e.used = true
	e.mu.Unlock()
	// Re-encode instead of forwarding raw JSON: the downstream request can
	// have only one value for each field that was checked by the relay.
	var normalized map[string]any
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if decoder.Decode(&normalized) != nil {
		refuse(http.StatusBadRequest)
		return
	}
	body, err := json.Marshal(normalized)
	if err != nil {
		refuse(http.StatusBadRequest)
		return
	}
	upstreamURL := "https://api.anthropic.com/v1/messages"
	if r.URL.RawQuery != "" {
		upstreamURL += "?beta=true"
	}
	upstream, err := http.NewRequestWithContext(active, "POST", upstreamURL, bytes.NewReader(body))
	if err != nil {
		refuse(http.StatusBadGateway)
		return
	}
	upstream.Header.Set("Content-Type", "application/json")
	upstream.Header.Set("Anthropic-Version", "2023-06-01")
	upstream.Header.Set("X-API-Key", e.key)
	if betas := r.Header.Get("Anthropic-Beta"); claudeBetaHeader.MatchString(betas) {
		upstream.Header.Set("Anthropic-Beta", betas)
	}
	res, err := e.outbound.Do(upstream)
	if err != nil {
		refuse(http.StatusBadGateway)
		return
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK || !strings.HasPrefix(res.Header.Get("Content-Type"), "text/event-stream") {
		refuse(http.StatusBadGateway)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	// Preserve native streaming: first frame must be visible before the
	// endpoint ends. The child also checks every typed native receipt.
	buf := make([]byte, 8192)
	limit := io.LimitReader(res.Body, 512<<10)
	for {
		n, readErr := limit.Read(buf)
		if n > 0 {
			if _, err = w.Write(buf[:n]); err != nil {
				return
			}
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
		}
		if readErr != nil {
			return
		}
	}
}

func claudeReadOnlyRequest(req map[string]json.RawMessage, model, expected string) bool {
	var actualModel string
	var streaming bool
	if json.Unmarshal(req["model"], &actualModel) != nil || actualModel != model ||
		json.Unmarshal(req["stream"], &streaming) != nil || !streaming {
		return false
	}
	for key, raw := range req {
		switch key {
		case "tools", "mcp_servers", "tool_choice":
			var value []json.RawMessage
			if json.Unmarshal(raw, &value) != nil || len(value) != 0 {
				return false
			}
		case "model", "stream", "messages", "system", "max_tokens", "metadata", "temperature", "top_p", "top_k", "stop_sequences",
			"thinking", "output_config", "cache_control", "betas", "context_management", "speed":
		default:
			return false
		}
	}
	var messages []struct {
		Role    string
		Content json.RawMessage
	}
	if json.Unmarshal(req["messages"], &messages) != nil || len(messages) == 0 || len(messages) > 128 {
		return false
	}
	var newestUser string
	for _, m := range messages {
		if m.Role != "user" && m.Role != "assistant" && m.Role != "system" {
			return false
		}
		var body string
		if json.Unmarshal(m.Content, &body) != nil {
			var blocks []map[string]json.RawMessage
			if json.Unmarshal(m.Content, &blocks) != nil {
				return false
			}
			for _, block := range blocks {
				var kind, text string
				if json.Unmarshal(block["type"], &kind) != nil || kind != "text" ||
					json.Unmarshal(block["text"], &text) != nil {
					return false
				}
				for key := range block {
					if key != "type" && key != "text" && key != "cache_control" {
						return false
					}
				}
				body += text
			}
		}
		if m.Role == "user" {
			newestUser = body
		}
	}
	return newestUser == expected
}
