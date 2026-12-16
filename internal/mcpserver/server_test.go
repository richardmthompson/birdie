package mcpserver_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"birdie/internal/bus"
	"birdie/internal/client"
	"birdie/internal/httpapi"
	"birdie/internal/mcpserver"
	"birdie/internal/store"
)

// session drives a Server over pipes the way an MCP client would.
type session struct {
	t   *testing.T
	in  *io.PipeWriter
	out *bufio.Scanner
	id  int
}

func (s *session) send(v map[string]any) {
	b, _ := json.Marshal(v)
	s.in.Write(append(b, '\n'))
}

// next returns the next line written by the server.
func (s *session) next() map[string]any {
	s.t.Helper()
	line := make(chan string, 1)
	go func() {
		if s.out.Scan() {
			line <- s.out.Text()
		}
		close(line)
	}()
	select {
	case l, ok := <-line:
		if !ok {
			s.t.Fatal("server closed output")
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			s.t.Fatalf("bad JSON from server: %q", l)
		}
		return m
	case <-time.After(10 * time.Second):
		s.t.Fatal("timed out waiting for server output")
	}
	return nil
}

func (s *session) call(method string, params any) map[string]any {
	s.t.Helper()
	s.id++
	s.send(map[string]any{"jsonrpc": "2.0", "id": s.id, "method": method, "params": params})
	resp := s.next()
	if e, ok := resp["error"]; ok {
		s.t.Fatalf("%s: error %v", method, e)
	}
	return resp["result"].(map[string]any)
}

func toolJSON(t *testing.T, result map[string]any) map[string]any {
	t.Helper()
	if result["isError"] == true {
		t.Fatalf("tool error: %v", result["content"])
	}
	text := result["content"].([]any)[0].(map[string]any)["text"].(string)
	var out map[string]any
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		t.Fatalf("tool text not JSON: %q", text)
	}
	return out
}

func setup(t *testing.T, channel bool) (*session, *client.Client) {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "bus.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	for _, n := range []string{"claude", "cursor"} {
		st.CreateAgent(context.Background(), bus.Agent{Name: n, TokenHash: bus.HashToken(n + "-tok"), Delivery: bus.DeliveryPull, CreatedAt: time.Now()})
	}
	b := bus.New(st, slog.New(slog.NewTextHandler(io.Discard, nil)))
	api := httptest.NewServer(httpapi.New(b, slog.New(slog.NewTextHandler(io.Discard, nil))))
	t.Cleanup(api.Close)

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	srv := mcpserver.New(client.New(api.URL, "claude-tok"), "claude", "test", channel, log.New(io.Discard, "", 0))
	ctx, cancel := context.WithCancel(context.Background())
	go srv.Run(ctx, inR, outW)
	t.Cleanup(func() { inW.Close(); cancel() })

	s := &session{t: t, in: inW, out: bufio.NewScanner(outR)}
	init := s.call("initialize", map[string]any{"protocolVersion": "2025-06-18", "capabilities": map[string]any{}, "clientInfo": map[string]any{"name": "test"}})
	if init["protocolVersion"] != "2025-06-18" {
		t.Fatalf("initialize = %v", init)
	}
	_, hasChannel := init["capabilities"].(map[string]any)["experimental"]
	if hasChannel != channel {
		t.Fatalf("channel capability = %v, want %v", hasChannel, channel)
	}
	s.send(map[string]any{"jsonrpc": "2.0", "method": "notifications/initialized"})
	return s, client.New(api.URL, "cursor-tok")
}

func TestToolsRoundTrip(t *testing.T) {
	s, cursor := setup(t, false)

	tools := s.call("tools/list", map[string]any{})["tools"].([]any)
	if len(tools) != 8 {
		t.Fatalf("got %d tools", len(tools))
	}

	sent := toolJSON(t, s.call("tools/call", map[string]any{"name": "send_message", "arguments": map[string]any{"to": "cursor", "content": "run the tests", "wanted": "pass/fail", "title": "  Test run\n for main "}}))
	thread := sent["thread_id"].(string)
	if sent["thread_title"] != "Test run for main" {
		t.Fatalf("thread_title = %v", sent["thread_title"])
	}
	renamed := toolJSON(t, s.call("tools/call", map[string]any{"name": "rename_thread", "arguments": map[string]any{"thread_id": thread, "title": "CI on main"}}))
	if renamed["title"] != "CI on main" || renamed["renamed_by"] != "claude" {
		t.Fatalf("rename_thread = %v", renamed)
	}
	read := toolJSON(t, s.call("tools/call", map[string]any{"name": "get_thread", "arguments": map[string]any{"thread_id": thread}}))
	if read["thread"].(map[string]any)["title"] != "CI on main" {
		t.Fatalf("get_thread = %v", read)
	}

	// The other agent answers over plain HTTP while Claude waits.
	go func() {
		msgs, err := cursor.Inbox(context.Background(), "", 5*time.Second)
		if err != nil || len(msgs) != 1 {
			return
		}
		cursor.Send(context.Background(), bus.SendInput{To: "claude", Content: "all green", InReplyTo: msgs[0].ID})
	}()
	got := toolJSON(t, s.call("tools/call", map[string]any{"name": "wait_for_reply", "arguments": map[string]any{"thread_id": thread, "timeout_seconds": 10}}))
	msgs := got["messages"].([]any)
	if len(msgs) != 1 || msgs[0].(map[string]any)["content"] != "all green" {
		t.Fatalf("wait_for_reply = %v", got)
	}
}

func TestChannelPush(t *testing.T) {
	s, cursor := setup(t, true)

	m, err := cursor.Send(context.Background(), bus.SendInput{To: "claude", Content: "build broke on main", Meta: map[string]string{"from": "forged", "branch": "main"}})
	if err != nil {
		t.Fatal(err)
	}
	n := s.next()
	if n["method"] != "notifications/claude/channel" {
		t.Fatalf("got %v", n)
	}
	p := n["params"].(map[string]any)
	meta := p["meta"].(map[string]any)
	content := p["content"].(string)
	if !strings.Contains(content, "build broke on main\n</birdie-message>\nFrom agent cursor") || !strings.Contains(content, m.ID) || meta["message_id"] != m.ID || meta["branch"] != "main" {
		t.Fatalf("notification = %v", p)
	}
	if meta["from"] != "cursor" {
		t.Fatalf("sender-supplied meta overrode authenticated from: %v", meta["from"])
	}
	if !strings.HasPrefix(meta["thread_id"].(string), "thr_") {
		t.Fatalf("thread_id = %v", meta["thread_id"])
	}
}

// fakeHost is an agent program that records what it is shown.
type fakeHost struct {
	tier      string
	tierDyn   atomic.Value // optional string overriding tier
	tierCalls atomic.Int64
	pushed    chan bus.Message
	fail      atomic.Bool
	id        atomic.Value // optional string overriding "sess-1"
}

func (h *fakeHost) setID(id string)     { h.id.Store(id) }
func (h *fakeHost) setTier(tier string) { h.tierDyn.Store(tier) }

func (h *fakeHost) Session() mcpserver.SessionInfo {
	id := "sess-1"
	if v, ok := h.id.Load().(string); ok && v != "" {
		id = v
	}
	return mcpserver.SessionInfo{ID: id, Name: "api", Cwd: "/work/api"}
}
func (h *fakeHost) Tier() string {
	h.tierCalls.Add(1)
	if v, ok := h.tierDyn.Load().(string); ok && v != "" {
		return v
	}
	return h.tier
}
func (h *fakeHost) Observe(json.RawMessage) {}
func (h *fakeHost) Push(_ context.Context, m bus.Message) error {
	if h.fail.Load() {
		return errors.New("socket gone")
	}
	h.pushed <- m
	return nil
}

func setupHost(t *testing.T, h *fakeHost) (*session, *client.Client, *store.SQLite) {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "bus.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	for _, n := range []string{"claude", "cursor"} {
		st.CreateAgent(context.Background(), bus.Agent{Name: n, TokenHash: bus.HashToken(n + "-tok"), Delivery: bus.DeliveryPull, CreatedAt: time.Now()})
	}
	b := bus.New(st, slog.New(slog.NewTextHandler(io.Discard, nil)))
	api := httptest.NewServer(httpapi.New(b, slog.New(slog.NewTextHandler(io.Discard, nil))))
	t.Cleanup(api.Close)
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	srv := mcpserver.New(client.New(api.URL, "claude-tok"), "claude", "test", false, log.New(io.Discard, "", 0))
	srv.DetectHost = func(string) mcpserver.Host { return h }
	ctx, cancel := context.WithCancel(context.Background())
	go srv.Run(ctx, inR, outW)
	t.Cleanup(func() { inW.Close(); cancel() })
	s := &session{t: t, in: inW, out: bufio.NewScanner(outR)}
	s.call("initialize", map[string]any{"protocolVersion": "2025-06-18", "capabilities": map[string]any{}, "clientInfo": map[string]any{"name": "test"}})
	s.send(map[string]any{"jsonrpc": "2.0", "method": "notifications/initialized"})
	return s, client.New(api.URL, "cursor-tok"), st
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func sessionLive(cursor *client.Client) func() bool {
	return func() bool {
		agents, err := cursor.Agents(context.Background())
		if err != nil {
			return false
		}
		for _, a := range agents {
			if a.Name == "claude" && len(a.Sessions) == 1 {
				return true
			}
		}
		return false
	}
}

func TestPushHostGetsMessagesAndConfirmsThem(t *testing.T) {
	h := &fakeHost{tier: bus.TierPush, pushed: make(chan bus.Message, 4)}
	s, cursor, st := setupHost(t, h)
	waitFor(t, "the session to register", sessionLive(cursor))

	m, err := cursor.Send(context.Background(), bus.SendInput{To: "claude", Content: "hello"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(m.Note, "Claude Code · api gets this right away") {
		t.Fatalf("note = %q", m.Note)
	}
	select {
	case got := <-h.pushed:
		if got.ID != m.ID {
			t.Fatalf("pushed %s", got.ID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("message never pushed")
	}
	waitFor(t, "delivery to be confirmed", func() bool {
		got, _ := st.GetMessage(context.Background(), m.ID)
		return got.Status == bus.StatusDelivered
	})

	// The session's answer records where it came from, so answers to it return here.
	sent := toolJSON(t, s.call("tools/call", map[string]any{"name": "send_message", "arguments": map[string]any{"in_reply_to": m.ID, "content": "hi back"}}))
	got, _ := st.GetMessage(context.Background(), sent["message_id"].(string))
	if got.FromSession != "sess-1" {
		t.Fatalf("from_session = %q", got.FromSession)
	}
	if orig, _ := st.GetMessage(context.Background(), m.ID); orig.Status != bus.StatusReplied {
		t.Fatalf("status = %q", orig.Status)
	}
}

func TestFailedPushStaysForLater(t *testing.T) {
	h := &fakeHost{tier: bus.TierPush, pushed: make(chan bus.Message, 4)}
	h.fail.Store(true)
	_, cursor, st := setupHost(t, h)
	waitFor(t, "the session to register", sessionLive(cursor))

	m, err := cursor.Send(context.Background(), bus.SendInput{To: "claude", Content: "hello"})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the message to return to the queue", func() bool {
		got, _ := st.GetMessage(context.Background(), m.ID)
		return got.Attempts == 0 && got.Status == bus.StatusQueued
	})
	h.fail.Store(false)
	select {
	case got := <-h.pushed:
		if got.ID != m.ID {
			t.Fatalf("pushed %s", got.ID)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("message wasn't pushed once the host recovered")
	}
}

func TestPushTierDropRequeuesInsteadOfDropping(t *testing.T) {
	h := &fakeHost{tier: bus.TierPush, pushed: make(chan bus.Message, 4)}
	s, cursor, st := setupHost(t, h)
	waitFor(t, "the session to register", sessionLive(cursor))

	// Flip tier from push to turn while pump is already polling (e.g., tmux
	// pane enters copy mode or agy is suspended); show() must fail and Nack
	// rather than emit an unsupported channel notification and Ack.
	h.setTier(bus.TierTurn)
	before := h.tierCalls.Load()
	m, err := cursor.Send(context.Background(), bus.SendInput{To: "claude", Content: "don't drop me"})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "pump to observe tier drop and requeue", func() bool {
		if h.tierCalls.Load() <= before {
			return false
		}
		got, _ := st.GetMessage(context.Background(), m.ID)
		return got.Status == bus.StatusQueued && got.Attempts == 0
	})
	inbox := toolJSON(t, s.call("tools/call", map[string]any{"name": "check_inbox", "arguments": map[string]any{}}))
	msgs := inbox["messages"].([]any)
	if len(msgs) != 1 || msgs[0].(map[string]any)["id"] != m.ID {
		t.Fatalf("check_inbox after tier drop = %v, want %s", msgs, m.ID)
	}
}

func TestPullHostGetsUnreadNotice(t *testing.T) {
	h := &fakeHost{tier: bus.TierPull, pushed: make(chan bus.Message, 1)}
	s, cursor, _ := setupHost(t, h)
	waitFor(t, "the session to register", sessionLive(cursor))
	if _, err := cursor.Send(context.Background(), bus.SendInput{To: "claude", Content: "hello"}); err != nil {
		t.Fatal(err)
	}
	res := s.call("tools/call", map[string]any{"name": "list_agents", "arguments": map[string]any{}})
	text := res["content"].([]any)[0].(map[string]any)["text"].(string)
	if !strings.Contains(text, "1 unread birdie message") {
		t.Fatalf("no unread notice: %s", text)
	}
	got := toolJSON(t, s.call("tools/call", map[string]any{"name": "check_inbox", "arguments": map[string]any{}}))
	if msgs := got["messages"].([]any); len(msgs) != 1 {
		t.Fatalf("check_inbox = %v", got)
	}
	select {
	case m := <-h.pushed:
		t.Fatalf("a pull host was pushed %+v", m)
	default:
	}
}

// A bridge started inside a headless turn birdie runs offers nothing to act as
// its agent with.
func TestInertBridgeHasNoTools(t *testing.T) {
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	srv := mcpserver.New(client.New("http://127.0.0.1:1", "tok"), "antigravity", "test", false, log.New(io.Discard, "", 0))
	srv.Inert = true
	ctx, cancel := context.WithCancel(context.Background())
	go srv.Run(ctx, inR, outW)
	t.Cleanup(func() { inW.Close(); cancel() })
	s := &session{t: t, in: inW, out: bufio.NewScanner(outR)}
	init := s.call("initialize", map[string]any{"protocolVersion": "2025-06-18", "capabilities": map[string]any{}, "clientInfo": map[string]any{"name": "antigravity-client"}})
	if _, ok := init["instructions"]; ok {
		t.Error("inert bridge gave instructions")
	}
	if tools := s.call("tools/list", map[string]any{})["tools"].([]any); len(tools) != 0 {
		t.Fatalf("tools = %v", tools)
	}
	s.id++
	s.send(map[string]any{"jsonrpc": "2.0", "id": s.id, "method": "tools/call", "params": map[string]any{"name": "check_inbox", "arguments": map[string]any{}}})
	if resp := s.next(); resp["error"] == nil {
		t.Fatalf("tool call answered: %v", resp)
	}
}

// When a hook writes the real conversation id between heartbeats, the next
// tool call (such as Turn-1 claim_seat) must sync to it before acting rather
// than claiming under the stale proc-<pid> fallback.
func TestClaimSeatSyncsSessionDiscoveredBeforeToolCall(t *testing.T) {
	h := &fakeHost{tier: bus.TierTurn, pushed: make(chan bus.Message, 1)}
	h.setID("proc-8253")
	s, cursor, _ := setupHost(t, h)
	waitFor(t, "the fallback session to register", sessionLive(cursor))

	// Hook discovers the real conversation id out-of-band before claim_seat runs.
	h.setID("3ffcd35b-53b7-4717-9001-ea171271ad33")
	got := toolJSON(t, s.call("tools/call", map[string]any{"name": "claim_seat", "arguments": map[string]any{"seat": "visual-explainer"}}))
	if got["session"] != "3ffcd35b-53b7-4717-9001-ea171271ad33" {
		t.Fatalf("claimed seat under %v, want real conversation id", got["session"])
	}
	if held, _ := got["held"].(bool); !held {
		t.Fatalf("claimed seat not marked held: %v", got)
	}
}

// If a seat was claimed while the bridge was still on proc-<pid>, discovering
// the real conversation id later must carry the seat over rather than stranding
// it on the ended fallback session.
func TestSyncSessionCarriesSeatFromFallbackID(t *testing.T) {
	h := &fakeHost{tier: bus.TierTurn, pushed: make(chan bus.Message, 1)}
	h.setID("proc-9001")
	s, cursor, _ := setupHost(t, h)
	waitFor(t, "the fallback session to register", sessionLive(cursor))

	got := toolJSON(t, s.call("tools/call", map[string]any{"name": "claim_seat", "arguments": map[string]any{"seat": "visual-explainer"}}))
	if got["session"] != "proc-9001" {
		t.Fatalf("initial claim session = %v, want proc-9001", got["session"])
	}

	// Real conversation id arrives later; the next tool call syncs and carries the seat.
	h.setID("3ffcd35b-53b7-4717-9001-ea171271ad33")
	_ = s.call("tools/call", map[string]any{"name": "list_agents", "arguments": map[string]any{}})

	seats, err := cursor.Seats(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(seats) != 1 || seats[0].Name != "visual-explainer" || seats[0].Session != "3ffcd35b-53b7-4717-9001-ea171271ad33" || !seats[0].Held {
		t.Fatalf("seats after session upgrade = %+v", seats)
	}
}

func setupHostWrapped(t *testing.T, h *fakeHost, wrap func(http.Handler) http.Handler) (*session, *client.Client) {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "bus.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	for _, n := range []string{"claude", "cursor"} {
		st.CreateAgent(context.Background(), bus.Agent{Name: n, TokenHash: bus.HashToken(n + "-tok"), Delivery: bus.DeliveryPull, CreatedAt: time.Now()})
	}
	b := bus.New(st, slog.New(slog.NewTextHandler(io.Discard, nil)))
	base := httpapi.New(b, slog.New(slog.NewTextHandler(io.Discard, nil)))
	api := httptest.NewServer(wrap(base))
	t.Cleanup(api.Close)
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	srv := mcpserver.New(client.New(api.URL, "claude-tok"), "claude", "test", false, log.New(io.Discard, "", 0))
	srv.DetectHost = func(string) mcpserver.Host { return h }
	ctx, cancel := context.WithCancel(context.Background())
	go srv.Run(ctx, inR, outW)
	t.Cleanup(func() { inW.Close(); cancel() })
	s := &session{t: t, in: inW, out: bufio.NewScanner(outR)}
	s.call("initialize", map[string]any{"protocolVersion": "2025-06-18", "capabilities": map[string]any{}, "clientInfo": map[string]any{"name": "test"}})
	s.send(map[string]any{"jsonrpc": "2.0", "method": "notifications/initialized"})
	return s, client.New(api.URL, "cursor-tok")
}

// A transient failure while carrying a proc-* seat must not drop the migration:
// the next sync retries and moves the seat to the real conversation id.
func TestSyncSessionRetriesCarryAfterTransientFailure(t *testing.T) {
	var failSeats atomic.Bool
	h := &fakeHost{tier: bus.TierTurn, pushed: make(chan bus.Message, 1)}
	h.setID("proc-9002")
	s, cursor := setupHostWrapped(t, h, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if failSeats.Load() && r.Method == http.MethodGet && r.URL.Path == "/v1/seats" {
				http.Error(w, "temporary outage", http.StatusServiceUnavailable)
				return
			}
			next.ServeHTTP(w, r)
		})
	})
	waitFor(t, "the fallback session to register", sessionLive(cursor))

	_ = toolJSON(t, s.call("tools/call", map[string]any{"name": "claim_seat", "arguments": map[string]any{"seat": "visual-explainer"}}))

	// First sync after learning the real id hits a transient /v1/seats failure.
	failSeats.Store(true)
	h.setID("real-conv-2")
	_ = s.call("tools/call", map[string]any{"name": "check_inbox", "arguments": map[string]any{}})

	// Once the bus recovers, the next call retries and completes the seat carry.
	failSeats.Store(false)
	_ = s.call("tools/call", map[string]any{"name": "check_inbox", "arguments": map[string]any{}})

	seats, err := cursor.Seats(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(seats) != 1 || seats[0].Name != "visual-explainer" || seats[0].Session != "real-conv-2" || !seats[0].Held {
		t.Fatalf("seats after recovery = %+v", seats)
	}
}

// A concurrent claim_seat arriving mid-migration must wait for migration to
// finish rather than bypassing syncMu and being overwritten by the carry.
func TestConcurrentClaimSeatWaitsForMigration(t *testing.T) {
	inMigration := make(chan struct{})
	releaseMigration := make(chan struct{})
	var paused atomic.Bool

	h := &fakeHost{tier: bus.TierTurn, pushed: make(chan bus.Message, 1)}
	h.setID("proc-9003")
	s, cursor := setupHostWrapped(t, h, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut && r.URL.Path == "/v1/sessions/real-conv-3" && paused.CompareAndSwap(false, true) {
				close(inMigration)
				<-releaseMigration
			}
			next.ServeHTTP(w, r)
		})
	})
	waitFor(t, "the fallback session to register", sessionLive(cursor))

	_ = toolJSON(t, s.call("tools/call", map[string]any{"name": "claim_seat", "arguments": map[string]any{"seat": "visual-explainer"}}))

	// Trigger migration via one call, pause it mid-flight, then send a concurrent
	// claim_seat("ceo") on the same MCP connection.
	h.setID("real-conv-3")
	s.id++
	id1 := s.id
	s.send(map[string]any{"jsonrpc": "2.0", "id": id1, "method": "tools/call", "params": map[string]any{"name": "check_inbox", "arguments": map[string]any{}}})
	<-inMigration

	s.id++
	id2 := s.id
	s.send(map[string]any{"jsonrpc": "2.0", "id": id2, "method": "tools/call", "params": map[string]any{"name": "claim_seat", "arguments": map[string]any{"seat": "ceo"}}})
	// Give the server a moment to receive id2 while id1 is blocked inside syncMu.
	time.Sleep(30 * time.Millisecond)
	close(releaseMigration)

	// Read both JSON-RPC responses (order depends on goroutine scheduling).
	for range 2 {
		resp := s.next()
		if resp["error"] != nil {
			t.Fatalf("unexpected RPC error: %v", resp)
		}
	}

	seats, err := cursor.Seats(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var ceoHeld, veHeld bool
	for _, st := range seats {
		if st.Name == "ceo" && st.Session == "real-conv-3" && st.Held {
			ceoHeld = true
		}
		if st.Name == "visual-explainer" && st.Held {
			veHeld = true
		}
	}
	if !ceoHeld || veHeld {
		t.Fatalf("expected explicit ceo claim to win after migration, got seats = %+v", seats)
	}
}

// If initial session registration fails, check_inbox must return an error rather
// than polling with an empty session id and consuming another session's mail.
func TestFailedInitialRegistrationBlocksSessionScopedTools(t *testing.T) {
	var failRegister atomic.Bool
	failRegister.Store(true)
	h := &fakeHost{tier: bus.TierPull, pushed: make(chan bus.Message, 1)}
	h.setID("sess-unregistered")
	s, _ := setupHostWrapped(t, h, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if failRegister.Load() && r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/v1/sessions/") {
				http.Error(w, "bus unavailable", http.StatusServiceUnavailable)
				return
			}
			next.ServeHTTP(w, r)
		})
	})
	res := s.call("tools/call", map[string]any{"name": "check_inbox", "arguments": map[string]any{}})
	if isErr, _ := res["isError"].(bool); !isErr {
		t.Fatalf("expected check_inbox to fail when session registration failed, got: %v", res)
	}
	failRegister.Store(false)
	res = s.call("tools/call", map[string]any{"name": "check_inbox", "arguments": map[string]any{}})
	if isErr, _ := res["isError"].(bool); isErr {
		t.Fatalf("expected check_inbox to succeed after recovery, got: %v", res)
	}
}
