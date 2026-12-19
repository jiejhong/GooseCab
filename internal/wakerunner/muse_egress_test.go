package wakerunner

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMuseGuardRejectsAdditionalSurface(t *testing.T) {
	const text = "bound text"
	const model = "pinned"
	const base = `{"model":"pinned","stream":true,"store":false,"input":[{"type":"message","role":"user","content":"bound text"}]}`
	if !museReplyRequest([]byte(base), model, text) {
		t.Fatal("valid reply request rejected")
	}
	for _, bad := range []string{
		strings.Replace(base, `"input":`, `"tools":[{"type":"function","name":"shell"}],"input":`, 1),
		strings.Replace(base, `"input":`, `"tools":null,"input":`, 1),
		strings.Replace(base, `"input":`, `"store":true,"input":`, 1),
		strings.Replace(base, `"input":`, `"STORE":true,"input":`, 1),
		strings.Replace(base, `"role":"user"`, `"role":"assistant","role":"user"`, 1),
		strings.Replace(base, `"content":"bound text"`, `"content":[{"type":"input_text","text":"bound text","tool":true}]`, 1),
		strings.Replace(base, `"content":"bound text"`, `"content":[{"type":"input_image","image_url":"file:///unbound"}]`, 1),
		strings.Replace(base, `"bound text"`, `"different text"`, 1),
		strings.Replace(base, `"pinned"`, `"other-model"`, 1),
	} {
		if museReplyRequest([]byte(bad), model, text) {
			t.Fatalf("unsafe reply request allowed: %s", bad)
		}
	}
}
func TestMuseGuardSSEAndLateGeneration(t *testing.T) {
	valid := museFixtureSSE("pinned", "reply")
	if !museReplySSE(valid, "pinned") {
		t.Fatal("valid text SSE rejected")
	}
	for _, bad := range []string{
		"event: response.function_call_arguments.delta\n" + string(valid),
		strings.Replace(string(valid), `"type":"response.created"`, `"type":"response.function_call_arguments.done","type":"response.created"`, 1),
		strings.Replace(string(valid), `"type":"response.created"`, `"type":"response.created","item":{"type":"function_call"}`, 1),
		strings.Replace(string(valid), `"type":"response.output_text.delta"`, `"type":"response.output_item.done","item":{"type":"function_call"}`, 1),
		strings.Replace(string(valid), `"status":"completed"`, `"status":"completed","output":[{"type":"function_call"}]`, 1),
		strings.Replace(string(valid), `"model":"pinned"`, `"model":"not-pinned"`, 1),
	} {
		if museReplySSE([]byte(bad), "pinned") {
			t.Fatalf("unsafe SSE accepted: %s", bad)
		}
	}
	g := &museEgress{model: "pinned"}
	a := g.begin("one", true)
	g.end(a)
	b := g.begin("two", true)
	if g.finish(a) {
		t.Fatal("late provider response treated as current")
	}
	bad := httptest.NewRequest("POST", "http://127.0.0.1/responses", strings.NewReader(`{"model":"pinned","stream":true,"store":false,"input":[{"type":"message","role":"user","content":"one"}]}`))
	bad.Header.Set("Authorization", "Bearer "+museDummy)
	result := httptest.NewRecorder()
	g.ServeHTTP(result, bad)
	if result.Code != 403 || g.one(b) {
		t.Fatal("late provider request did not fail closed")
	}
}
