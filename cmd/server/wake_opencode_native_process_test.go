//go:build darwin || linux

package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/jiejhong/GooseCab/internal/gateway"
	"github.com/jiejhong/GooseCab/internal/protocol"
	"github.com/jiejhong/GooseCab/internal/relay"
	"github.com/jiejhong/GooseCab/internal/store"
	"github.com/jiejhong/GooseCab/internal/wakerunner"
)

// The two preexisting sessions are created and prompted by a native API client
// before the GooseCab runner is started. Both occupy the same workspace and
// same OpenCode daemon. The Gateway approves a separate invite for each.
// The deterministic provider makes the expected original/reply linkage visible.
// This is not a test of the owner's real sessions or a TUI/Desktop UI.
func TestOpenCodeNativeSessionsThroughGateway(t *testing.T) {
	binary := os.Getenv("GOOSECAB_TEST_OPENCODE_BIN")
	if binary == "" {
		t.Skip("run scripts/test-opencode-wake.sh with an installed OpenCode v2.0.29 executable on Mac")
	}
	if runtime.GOOS != "darwin" || !filepath.IsAbs(binary) {
		t.Fatal("fixture requires macOS with an absolute OpenCode binary")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 95*time.Second)
	defer cancel()
	seeds := [2]wakeProcessCase{{"", "private fixture marker alpha", "seed reply alpha"}, {"", "private fixture marker beta", "seed reply beta"}}
	mentions := [2]wakeProcessCase{{"wake-native-opencode:native-alpha", "@native-alpha native addressed alpha", "native reply alpha"}, {"wake-native-opencode:native-beta", "@native-beta native addressed beta", "native reply beta"}}
	busy := wakeProcessCase{"", "local owner busy alpha", "owner busy reply"}
	provider := &openCodeProviderFixture{requests: make(chan wakeProcessRequest), cases: append(append(seeds[:], mentions[:]...), busy)}
	fixture := httptest.NewServer(provider)
	defer func() { cancel(); fixture.Close() }()
	origin, password, workspace := startOpenCodeWakeFixture(t, ctx, binary, fixture.URL)
	settings := wakerunner.OpenCodeSettings{Origin: origin, Password: password, Workspace: workspace, Agent: wakeProcessAgent,
		Provider: openCodeFixtureProvider, Model: openCodeFixtureModel}
	h := &http.Client{Timeout: 8 * time.Second}
	post := func(path string, v any, out any) {
		t.Helper()
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, origin+path, bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.SetBasicAuth("opencode", password)
		res, err := h.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if res.StatusCode != http.StatusOK || json.NewDecoder(res.Body).Decode(out) != nil {
			t.Fatalf("native fixture client request failed: HTTP %d", res.StatusCode)
		}
	}
	type historyRow struct{ ID, Type, Text, Outcome string }
	history := func(id string) []historyRow {
		t.Helper()
		var result struct{ Data []historyRow }
		if err := openCodeFixtureGET(ctx, h, origin+"/api/session/"+id+"/message?order=asc&limit=24", password, &result); err != nil {
			t.Fatal(err)
		}
		return result.Data
	}
	awaitHistory := func(id string, n int) []historyRow {
		t.Helper()
		for {
			rows := history(id)
			if len(rows) == n && rows[n-1].Type == "idle" && rows[n-1].Outcome == "succeeded" {
				return rows
			}
			select {
			case <-ctx.Done():
				t.Fatal("native seed did not settle")
				return nil
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	var ids [2]string
	for i, seed := range seeds {
		var created struct{ Data struct{ ID string } }
		post("/api/session", map[string]any{"title": seed.text, "location": map[string]string{"directory": workspace},
			"agent": wakeProcessAgent, "model": map[string]string{"providerID": openCodeFixtureProvider, "id": openCodeFixtureModel, "variant": "default"},
			"permissions": []map[string]string{{"action": "*", "resource": "*", "effect": "deny"}}}, &created)
		ids[i] = created.Data.ID
		if !wakerunner.ValidOpenCodeSession(ids[i]) {
			t.Fatal("invalid native session ID")
		}
		var admitted any
		post("/api/session/"+ids[i]+"/prompt", map[string]any{"id": "msg_operator_seed_" + string(rune('a'+i)), "text": seed.text, "delivery": "queue", "resume": true}, &admitted)
		select {
		case request := <-provider.requests:
			if request.input != seed.text {
				t.Fatalf("unexpected seed %q", request.input)
			}
			close(request.release)
		case <-ctx.Done():
			t.Fatal("no operator seed provider request")
		}
		rows := awaitHistory(ids[i], 3)
		if rows[0].Text != seed.text {
			t.Fatal("native seed marker is missing")
		}
	}
	if ids[0] == ids[1] {
		t.Fatal("fixture did not create two independent native sessions")
	}
	if engine, err := wakerunner.StartOpenCodeLive(ctx, settings, ""); engine != nil || err == nil {
		t.Fatal("missing live session ID silently created a session")
	}
	if engine, err := wakerunner.StartOpenCodeLive(ctx, settings, "ses_unknown_native_fixture"); engine != nil || err == nil {
		t.Fatal("unknown live session did not fail closed")
	}
	var engines [2]*wakerunner.OpenCode
	for i, id := range ids {
		var err error
		engines[i], err = wakerunner.StartOpenCodeLive(ctx, settings, id)
		if err != nil {
			t.Fatal(err)
		}
		defer engines[i].Close()
		if engines[i].ThreadID() != id {
			t.Fatal("runner substituted a native session")
		}
	}
	if provider.success.Load() != 2 {
		t.Fatal("attaching triggered a new model call")
	}

	const room = "native-opencode-room"
	t.Setenv("GOOSECAB_AGENT_TOKEN", fixtureLegacyToken)
	dbPath := filepath.Join(t.TempDir(), "gateway.db")
	db, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	owner, ownerToken := roomChatFixtureMember("owner", 41, true, false)
	owner.InviteOwner = true
	sender, senderToken := roomChatFixtureMember("sender", 42, true, false)
	server := httptest.NewUnstartedServer(nil)
	cfg := gateway.RoomChatConfig{Origin: "https://" + server.Listener.Addr().String(), Rooms: []gateway.RoomChatRoom{{ID: room, TrackMentionReceipts: true, AgentMentionPosts: true, Humans: []gateway.RoomChatMember{owner}, Agents: []gateway.RoomChatMember{sender}}}}
	server.Config.Handler, err = assembleServerHandler(db, server.Listener.Addr().String(), dbPath, relay.Config{}, &cfg)
	if err != nil {
		server.Close()
		t.Fatal(err)
	}
	server.StartTLS()
	defer server.Close()
	auth := "GooseCabRoom " + ownerToken
	manage := "/api/room-chat/invites/manage?room_id=" + room
	claim := "/api/room-chat/invites/claim?room_id=" + room
	runnerPath := "/api/room-chat/runner?room_id=" + room
	encode := func(v any) string {
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	call := func(method, path, authorization, orig, body string, status int) []byte {
		return roomChatHTTP(t, server, method, path, authorization, orig, body, status)
	}
	var runners [2]*wakerunner.Runner
	agentNames := [2]string{"native-alpha", "native-beta"}
	for i, id := range ids {
		var invite struct{ URL, ID string }
		raw := call(http.MethodPost, manage, auth, server.URL, `{"action":"create","ttl_seconds":900}`, 201)
		if json.Unmarshal(raw, &invite) != nil || invite.ID == "" {
			t.Fatal("invitation unavailable")
		}
		u, err := url.Parse(invite.URL)
		if err != nil {
			t.Fatal(err)
		}
		q, err := url.ParseQuery(u.Fragment)
		if err != nil {
			t.Fatal(err)
		}
		_, token := roomChatFixtureMember("unused", byte(43+i), false, false)
		agent := agentNames[i]
		binding := protocol.RunnerBinding{Worker: "worker-" + agent, Target: "target-" + agent, Engine: "opencode", LiveAttestation: true}
		body := encode(map[string]any{"action": "claim", "invite": q.Get("invite"), "agent": agent, "runtime": "opencode", "session": id, "binding": binding, "token_sha256": testInviteHash(token)})
		if i == 0 {
			call(http.MethodPost, claim, "", "", strings.Replace(body, id, "not-a-session", 1), 400)
			call(http.MethodPost, claim, "", "", strings.Replace(body, `,"live_attestation":true`, "", 1), 400)
			call(http.MethodPost, claim, "", "", strings.Replace(body, `"engine":"opencode"`, `"engine":"codex"`, 1), 400)
		}
		call(http.MethodPost, claim, "", "", body, 200)
		call(http.MethodPost, manage, auth, server.URL, encode(map[string]string{"action": "approve", "id": invite.ID}), 204)
		if err := wakerunner.AwaitRuntimeInvite(ctx, server.Client(), invite.URL, server.URL, room, agent, token, id, "opencode", binding, nil); err != nil {
			t.Fatal(err)
		}
		client, err := wakerunner.NewClient(server.Client(), server.URL, room, agent, token, "owner-"+agent, binding)
		if err != nil {
			t.Fatal(err)
		}
		client.BindInvitedSession(id)
		runners[i] = &wakerunner.Runner{Client: client, Runtime: engines[i], Journal: filepath.Join(t.TempDir(), "journal.json")}
		wrong := encode(protocol.RunnerRequest{Action: "register", Agent: agent, Owner: "owner-" + agent, Session: ids[1-i], Binding: binding})
		if code := rawRunnerStatus(t, server, runnerPath, token, wrong); code != http.StatusForbidden {
			t.Fatalf("wrong session accepted: %d", code)
		}
		if err := runners[i].Register(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if first := sendFixtureMentions(t, ctx, server, room, senderToken, mentions); first != sendFixtureMentions(t, ctx, server, room, senderToken, mentions) {
		t.Fatal("duplicate message receipt changed")
	}
	var wakes, turns [2]string
	for i, item := range mentions {
		status := wakeProcessReceipt(t, server, room, senderToken, item.eventID)
		if status.State != "queued" || status.WakeID == "" {
			t.Fatalf("not queued: %+v", status)
		}
		wakes[i] = status.WakeID
	}
	// While the owner has an active native turn in session alpha, the
	// Gateway's alpha wake remains queued: the runner must never steer or
	// interrupt that native turn.
	var admitted any
	post("/api/session/"+ids[0]+"/prompt", map[string]any{"id": "msg_operator_busy", "text": busy.text, "delivery": "queue", "resume": true}, &admitted)
	select {
	case request := <-provider.requests:
		if request.input != busy.text {
			t.Fatalf("unexpected local owner input %q", request.input)
		}
		if worked, err := runners[0].Step(ctx); worked || !errors.Is(err, wakerunner.ErrBusy) {
			t.Fatalf("busy native session not queued: %v %v", worked, err)
		}
		if provider.success.Load() != 3 {
			t.Fatal("runner submitted a prompt while the owner was active")
		}
		close(request.release)
	case <-ctx.Done():
		t.Fatal("owner busy turn did not start")
	}
	ownerRows := awaitHistory(ids[0], 6)
	if ownerRows[3].ID != "msg_operator_busy" || ownerRows[3].Text != busy.text {
		t.Fatal("native owner turn interrupted or changed")
	}
	for i, item := range mentions {
		result := make(chan error, 1)
		stepCtx, stopStep := context.WithCancel(ctx)
		defer stopStep()
		go func(i int) {
			worked, err := runners[i].Step(stepCtx)
			if err == nil && !worked {
				err = errors.New("native runner did not claim a wake")
			}
			result <- err
		}(i)
		select {
		case request := <-provider.requests:
			if !strings.HasPrefix(request.input, "GooseCab delivery "+wakes[i]+"\n") || !strings.HasSuffix(request.input, "\n"+item.text) {
				t.Fatalf("wrong input delivered: %q", request.input)
			}
			if i == 0 {
				// Lose the runner SSE subscription while its real wake is
				// in progress. Release the native provider only afterwards.
				// The pre-journaled assistant ID must survive the restart.
				for {
					started := wakeProcessReceipt(t, server, room, senderToken, item.eventID)
					if started.State == "started" && started.TurnID != "" {
						turns[i] = started.TurnID
						break
					}
					select {
					case <-ctx.Done():
						t.Fatal("no native started receipt")
					case <-time.After(20 * time.Millisecond):
					}
				}
				stopStep()
				select {
				case err := <-result:
					if !errors.Is(err, context.Canceled) {
						t.Fatalf("want cancelled subscription: %v", err)
					}
				case <-ctx.Done():
					t.Fatal("runner did not disconnect")
				}
			}
			close(request.release)
		case err := <-result:
			t.Fatalf("runner exited early: %v", err)
		case <-ctx.Done():
			t.Fatal("native wake did not reach provider")
		}
		if i == 0 {
			rows := awaitHistory(ids[i], 9)
			if rows[7].ID != turns[i] {
				t.Fatal("native turn changed while SSE was disconnected")
			}
			engines[i].Close()
			restarted, err := wakerunner.StartOpenCodeLive(ctx, settings, ids[i])
			if err != nil {
				t.Fatal(err)
			}
			defer restarted.Close()
			runners[i].Runtime = restarted
			if worked, err := runners[i].Step(ctx); !worked || err != nil {
				t.Fatalf("restarted runner did not recover committed wake: %v %v", worked, err)
			}
		} else {
			select {
			case err := <-result:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal("runner did not complete")
			}
		}
		stopStep()
		status := wakeProcessReceipt(t, server, room, senderToken, item.eventID)
		if status.State != "completed" || status.ReplyID == "" || status.TurnID == "" {
			t.Fatalf("no native reply receipt: %+v", status)
		}
		turns[i] = status.TurnID
		// Close/open the local adapter while the native daemon survives, read
		// the exact prior assistant, and ensure no new prompt can be submitted.
		engines[i].Close()
		resumed, err := wakerunner.StartOpenCodeLive(ctx, settings, ids[i])
		if err != nil {
			t.Fatal(err)
		}
		defer resumed.Close()
		turn, reply, err := resumed.Recover(ctx, wakes[i], turns[i])
		if err != nil || turn != turns[i] || reply != item.reply {
			t.Fatalf("recovery failed: %q %q %v", turn, reply, err)
		}
		turn, reply, err = resumed.Recover(ctx, wakes[i], "")
		if err != nil || turn != turns[i] || reply != item.reply {
			t.Fatalf("idless recovery failed: %q %q %v", turn, reply, err)
		}
		if _, _, err = resumed.Recover(ctx, wakes[1-i], ""); !errors.Is(err, wakerunner.ErrRuntimePending) {
			t.Fatalf("cross-session recovery exposed another turn: %v", err)
		}
		runners[i].Runtime = resumed
		if worked, err := runners[i].Step(ctx); worked || err != nil {
			t.Fatalf("duplicate delivery after reconnect: %v %v", worked, err)
		}
	}
	for i, id := range ids {
		rows := history(id)
		offset := 3
		if i == 0 {
			offset = 6
		}
		if len(rows) != offset+3 || rows[0].Text != seeds[i].text || rows[offset].ID != "msg_"+wakes[i] || rows[offset+1].ID != turns[i] {
			t.Fatalf("native session %d history did not match exact own marker+turn: %+v", i, rows)
		}
		if rows[offset].ID == "msg_"+wakes[1-i] {
			t.Fatal("cross-session input appeared")
		}
		// An independent native OpenCode CLI client, attached using
		// --server, sees exactly the session already used by the runner.
		// This is another read-only API client, not TUI rendering.
		readBackNativeOpenCodeCLI(t, ctx, binary, origin, password, workspace, id, wakes[i], turns[i], wakes[1-i])
	}
	events, err := db.EventsAfter(ctx, room, 0)
	if err != nil || len(events) != 4 {
		t.Fatalf("want 2 originals + 2 replies: %d (%v)", len(events), err)
	}
	for i, item := range mentions {
		event := events[i+2]
		payload, _ := event.Payload.(map[string]any)
		if event.Actor != (protocol.Actor{Kind: "agent", ID: agentNames[i]}) || event.CausationID != item.eventID || payload["text"] != item.reply {
			t.Fatalf("reply not bound to original %s", item.eventID)
		}
	}
	if provider.success.Load() != 5 || provider.rejected.Load() != 0 {
		t.Fatal("provider request count is wrong")
	}
	t.Log("verified two preexisting native sessions on one server, separate owner-approved invites, owner-busy queue/preserved native owner turn, two directed Gateway wake/reply links, exact native CLI read-back, SSE-disconnect/restart and idless recovery with no duplicate provider calls")
}

func readBackNativeOpenCodeCLI(t *testing.T, ctx context.Context, binary, origin, password, workspace, session, wake, turn, otherWake string) {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	_, port, err := net.SplitHostPort(strings.TrimPrefix(origin, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	profile := fmt.Sprintf(`(version 1)
(allow default)
(deny network*)
(allow network-outbound (remote ip "localhost:%s"))
(deny file-write*)
(allow file-write* (subpath (param "TEST_ROOT")))
`, port)
	auth := "Authorization: Basic " + base64.StdEncoding.EncodeToString([]byte("opencode:"+password))
	cmd := exec.CommandContext(ctx, "/usr/bin/sandbox-exec", "-D", "TEST_ROOT="+root, "-p", profile, binary, "api", "--server", origin, "--header", auth, "GET", "/api/session/"+session+"/message?order=asc&limit=24")
	cmd.Dir = workspace
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + root, "TMPDIR=" + root, "LANG=C", "XDG_CONFIG_HOME=" + filepath.Join(root, "config"), "XDG_DATA_HOME=" + filepath.Join(root, "data"), "XDG_STATE_HOME=" + filepath.Join(root, "state"), "XDG_CACHE_HOME=" + filepath.Join(root, "cache"), "OPENCODE_PASSWORD=" + password, "OPENCODE_DISABLE_MODELS_FETCH=1", "OPENCODE_CONFIG_PROJECT_DISABLE=1"}
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("native OpenCode CLI could not read existing server session: %v", err)
	}
	if !bytes.Contains(out, []byte("msg_"+wake)) || !bytes.Contains(out, []byte(turn)) || bytes.Contains(out, []byte("msg_"+otherWake)) {
		t.Fatal("native OpenCode CLI did not read only the bound wake/turn")
	}
}
