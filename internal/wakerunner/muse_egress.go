package wakerunner

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
)

const museDummy = "goosecab-muse-isolated-stdio"
const museResponseURL = "https://api.meta.ai/v1/responses"

type museEgress struct {
	model, key string
	outbound   *http.Client
	mu         sync.Mutex
	text       string
	canary     bool
	count      int
	violated   bool
	epoch      uint64
	finished   bool
}

func (g *museEgress) begin(text string, canary bool) uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.epoch++
	g.finished = false
	g.text = text
	g.canary = canary
	g.count = 0
	g.violated = false
	return g.epoch
}
func (g *museEgress) end(epoch uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.epoch == epoch {
		g.text = ""
	}
}
func (g *museEgress) one(epoch uint64) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.epoch == epoch && g.count == 1 && g.finished && !g.violated
}
func (g *museEgress) finish(epoch uint64) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.epoch != epoch || g.text == "" || g.violated || g.finished {
		return false
	}
	g.finished = true
	return true
}
func (g *museEgress) reject(w http.ResponseWriter) {
	g.mu.Lock()
	g.violated = true
	g.mu.Unlock()
	http.Error(w, "unsupported Muse reply request", http.StatusForbidden)
}

func (g *museEgress) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.RawQuery != "" || r.Header.Get("Authorization") != "Bearer "+museDummy {
		g.reject(w)
		return
	}
	if r.Method == "GET" && r.URL.Path == "/muse-code/models" {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"object": "list", "data": []map[string]any{
			{"id": g.model, "object": "model", "metadata": map[string]any{"muse-code": map[string]any{
				"release_date": "2026-01-01", "is_hidden": false, "limit": map[string]int{"context": 131072, "output": 2048}}}},
		}})
		return
	}
	if r.Method != "POST" || r.URL.Path != "/responses" {
		g.reject(w)
		return
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 512<<10))
	if err != nil {
		g.reject(w)
		return
	}
	g.mu.Lock()
	canary, text, epoch := g.canary, g.text, g.epoch
	ok := text != "" && g.count == 0 && !g.violated && museReplyRequest(data, g.model, text)
	if ok {
		g.count++
	} else {
		g.violated = true
	}
	g.mu.Unlock()
	if !ok {
		http.Error(w, "unsafe or duplicate Muse model request", http.StatusForbidden)
		return
	}
	if canary {
		if !g.finish(epoch) {
			http.Error(w, "stale Muse turn", http.StatusConflict)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write(museFixtureSSE(g.model, museFixtureReply))
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, museResponseURL, bytes.NewReader(data))
	if err != nil {
		g.reject(w)
		return
	}
	req.Header.Set("Authorization", "Bearer "+g.key)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	response, err := g.outbound.Do(req)
	if err != nil {
		http.Error(w, "Muse provider unavailable", http.StatusBadGateway)
		return
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK || !strings.HasPrefix(response.Header.Get("Content-Type"), "text/event-stream") {
		http.Error(w, "Muse provider denied or returned unknown response", http.StatusBadGateway)
		return
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, (256<<10)+1))
	if err != nil || len(raw) > 256<<10 || !museReplySSE(raw, g.model) {
		g.reject(w)
		return
	}
	if !g.finish(epoch) {
		http.Error(w, "stale Muse turn", http.StatusConflict)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	_, _ = w.Write(raw)
}

func museReplyRequest(data []byte, model, text string) bool {
	var body map[string]json.RawMessage
	if !museStrictJSON(data) || json.Unmarshal(data, &body) != nil || body == nil {
		return false
	}
	for key := range body {
		switch key {
		case "model", "input", "instructions", "max_output_tokens", "store", "reasoning", "include", "prompt_cache_key", "stream", "tools":
		default:
			return false
		}
	}
	var submitted string
	var stream bool
	var store *bool
	if json.Unmarshal(body["model"], &submitted) != nil || submitted != model ||
		json.Unmarshal(body["stream"], &stream) != nil || !stream ||
		json.Unmarshal(body["store"], &store) != nil || store == nil || *store {
		return false
	}
	if raw, ok := body["tools"]; ok && string(bytes.TrimSpace(raw)) != "[]" {
		return false
	}
	var input []map[string]json.RawMessage
	if json.Unmarshal(body["input"], &input) != nil || len(input) == 0 || len(input) > 256 {
		return false
	}
	for _, item := range input {
		var role, kind string
		if json.Unmarshal(item["type"], &kind) != nil || kind != "message" || json.Unmarshal(item["role"], &role) != nil ||
			(role != "user" && role != "assistant" && role != "developer" && role != "system") {
			return false
		}
		for key := range item {
			switch key {
			case "type", "role", "content":
			case "phase":
				if role != "assistant" || string(item[key]) != `"final_answer"` {
					return false
				}
			default:
				return false
			}
		}
		if _, ok := museText(item["content"], role); !ok {
			return false
		}
	}
	last := input[len(input)-1]
	if string(last["role"]) != `"user"` {
		return false
	}
	value, ok := museText(last["content"], "user")
	return ok && value == text
}

func museText(value json.RawMessage, role string) (string, bool) {
	var text *string
	if json.Unmarshal(value, &text) == nil && text != nil {
		return *text, true
	}
	var parts []map[string]json.RawMessage
	if json.Unmarshal(value, &parts) != nil || len(parts) != 1 || len(parts[0]) != 2 {
		return "", false
	}
	var typ string
	if json.Unmarshal(parts[0]["type"], &typ) != nil || json.Unmarshal(parts[0]["text"], &text) != nil || text == nil {
		return "", false
	}
	if role == "assistant" {
		return *text, typ == "output_text"
	}
	return *text, typ == "input_text"
}

func museStrictJSON(data []byte) bool {
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	var visit func(int) bool
	visit = func(level int) bool {
		if level > 40 {
			return false
		}
		t, e := d.Token()
		if e != nil {
			return false
		}
		switch t {
		case json.Delim('{'):
			seen := map[string]bool{}
			for d.More() {
				key, e := d.Token()
				name, ok := key.(string)
				folded := strings.ToLower(name)
				if e != nil || !ok || seen[folded] {
					return false
				}
				seen[folded] = true
				if !visit(level + 1) {
					return false
				}
			}
			end, e := d.Token()
			return e == nil && end == json.Delim('}')
		case json.Delim('['):
			for d.More() {
				if !visit(level + 1) {
					return false
				}
			}
			end, e := d.Token()
			return e == nil && end == json.Delim(']')
		default:
			return true
		}
	}
	if !visit(0) {
		return false
	}
	_, e := d.Token()
	return e == io.EOF
}

func museReplySSE(body []byte, model string) bool {
	scan := bufio.NewScanner(bytes.NewReader(body))
	scan.Buffer(make([]byte, 32<<10), 256<<10)
	seenDone := false
	event := ""
	type part struct{ Type string }
	type item struct {
		Type             string
		Content, Summary []part
	}
	safePart := func(p part) bool { return p.Type == "output_text" || p.Type == "summary_text" }
	safeItem := func(i item) bool {
		if i.Type != "message" && i.Type != "reasoning" {
			return false
		}
		for _, p := range i.Content {
			if !safePart(p) {
				return false
			}
		}
		for _, p := range i.Summary {
			if !safePart(p) {
				return false
			}
		}
		return true
	}
	for scan.Scan() {
		line := strings.TrimSuffix(scan.Text(), "\r")
		if line == "" {
			if event != "" {
				return false
			}
			continue
		}
		if strings.HasPrefix(line, "event: ") {
			if event != "" || seenDone {
				return false
			}
			event = strings.TrimPrefix(line, "event: ")
			continue
		}
		if line == "data: [DONE]" {
			if !seenDone || event != "" {
				return false
			}
			continue
		}
		if !strings.HasPrefix(line, "data: ") || seenDone {
			return false
		}
		var f struct {
			Type     string
			Item     *item
			Part     *part
			Response *struct {
				Model, Status string
				Output        []item
			}
		}
		data := []byte(strings.TrimPrefix(line, "data: "))
		if !museStrictJSON(data) || json.Unmarshal(data, &f) != nil || (event != "" && event != f.Type) {
			return false
		}
		event = ""
		switch f.Type {
		case "response.created", "response.in_progress":
			if f.Response == nil || f.Item != nil || f.Part != nil {
				return false
			}
		case "response.content_part.added", "response.content_part.done", "response.reasoning_summary_part.added", "response.reasoning_summary_part.done":
			if f.Part == nil || !safePart(*f.Part) || f.Response != nil || f.Item != nil {
				return false
			}
		case "response.output_text.delta", "response.output_text.done", "response.reasoning_summary_text.delta", "response.reasoning_summary_text.done":
			if f.Part != nil || f.Item != nil || f.Response != nil {
				return false
			}
		case "response.output_item.added", "response.output_item.done":
			if f.Item == nil || !safeItem(*f.Item) || f.Response != nil || f.Part != nil {
				return false
			}
		case "response.completed":
			if f.Response == nil || f.Response.Status != "completed" || f.Response.Model != model || f.Item != nil || f.Part != nil {
				return false
			}
			seenDone = true
		default:
			return false
		}
		if f.Response != nil {
			if f.Response.Model != "" && f.Response.Model != model {
				return false
			}
			for _, i := range f.Response.Output {
				if !safeItem(i) {
					return false
				}
			}
		}
	}
	return scan.Err() == nil && seenDone && event == ""
}
func museFixtureSSE(model, reply string) []byte {
	var b bytes.Buffer
	for _, frame := range []any{
		map[string]any{"type": "response.created", "sequence_number": 1, "response": map[string]any{"id": "resp_goosecab", "object": "response", "model": model, "status": "in_progress", "output": []string{}}},
		map[string]any{"type": "response.output_text.delta", "sequence_number": 2, "output_index": 0, "item_id": "msg_goosecab", "content_index": 0, "delta": reply},
		map[string]any{"type": "response.completed", "sequence_number": 3, "response": map[string]any{"id": "resp_goosecab", "object": "response", "model": model, "status": "completed", "output": []string{}, "usage": map[string]int{"input_tokens": 1, "output_tokens": 1, "total_tokens": 2}}},
	} {
		raw, _ := json.Marshal(frame)
		b.WriteString("data: ")
		b.Write(raw)
		b.WriteString("\n\n")
	}
	return b.Bytes()
}
