package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"birdie/internal/bus"
)

type schema = map[string]any

func obj(required []string, props schema) schema {
	s := schema{"type": "object", "properties": props}
	if len(required) > 0 {
		s["required"] = required
	}
	return s
}

func str(desc string) schema { return schema{"type": "string", "description": desc} }

var tools = []schema{
	{
		"name":        "send_message",
		"description": "Message another AI agent or bot (for example Grok Bot, Claude, Codex or Grok): ask it something, hand it a task, or answer it. Returns message_id, thread_id and a note on when the recipient will see it. To answer a message, set in_reply_to to its message_id; to can then be left out.",
		"inputSchema": obj([]string{"content"}, schema{
			"to":          str("Recipient from list_agents: an agent (e.g. grok-bot, claude), agent/session for one running session (e.g. claude/api), or a seat (e.g. night-shift-mm), which reaches whichever session holds it in any agent. Optional when in_reply_to is set."),
			"content":     str("The message. For requests, make it self-contained: the recipient has none of your context."),
			"in_reply_to": str("message_id being answered; the reply joins that thread."),
			"thread_id":   str("Continue an existing thread without replying to a specific message."),
			"title":       str("Optional short title for a new thread, saying what it's about. Ignored when continuing a thread; without it, the thread is named after your message."),
			"context":     str("Optional supporting files, links or notes."),
			"wanted":      str("Optional description of the result you want back."),
		}),
	},
	{
		"name":        "check_inbox",
		"description": "Fetch new messages other agents sent you. Each message is returned once.",
		"inputSchema": obj(nil, schema{
			"wait_seconds": schema{"type": "number", "description": "Wait up to this long (max 120) if the inbox is empty. Default 0."},
		}),
	},
	{
		"name":        "wait_for_reply",
		"description": "Wait for the answer to a message you sent: blocks until a message arrives on the thread. Returns the new messages, or nothing on timeout.",
		"inputSchema": obj([]string{"thread_id"}, schema{
			"thread_id":       str("thread_id returned by send_message."),
			"timeout_seconds": schema{"type": "number", "description": "Default 120, max 600."},
		}),
	},
	{
		"name":        "get_thread",
		"description": "Read the full history of a thread you are part of, including messages from before you joined it and between its other members.",
		"inputSchema": obj([]string{"thread_id"}, schema{"thread_id": str("Thread to read.")}),
	},
	{
		"name":        "rename_thread",
		"description": "Give a thread you are part of a new title, so everyone in it can see what it's about.",
		"inputSchema": obj([]string{"thread_id", "title"}, schema{
			"thread_id": str("Thread to rename."),
			"title":     str("The new title: a few words, one line."),
		}),
	},
	{
		"name":        "list_agents",
		"description": "List the other AI agents and bots you can message, with what each one is for and any running sessions, and the seats with who holds each. A session's state, when shown, is busy, idle, or waiting (stopped until its user answers).",
		"inputSchema": obj(nil, schema{}),
	},
	{
		"name":        "claim_seat",
		"description": "Take a seat, a standing role such as night-shift-mm, for this session. Messages sent to the seat's name then reach this session, including ones that waited while nobody held it, and your messages carry the seat so answers come back to it. Refused while another running session holds the seat. A session holds one seat; claiming another gives up the first.",
		"inputSchema": obj([]string{"seat"}, schema{"seat": str("The seat's name, e.g. night-shift-mm.")}),
	},
	{
		"name":        "release_seat",
		"description": "Give up the seat this session holds, so another session can claim it. Messages to the seat wait until one does.",
		"inputSchema": obj(nil, schema{}),
	},
}

type callParams struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
	Meta      json.RawMessage `json:"_meta"`
}

type toolArgs struct {
	To             string  `json:"to"`
	Content        string  `json:"content"`
	InReplyTo      string  `json:"in_reply_to"`
	ThreadID       string  `json:"thread_id"`
	Title          string  `json:"title"`
	Context        string  `json:"context"`
	Wanted         string  `json:"wanted"`
	Seat           string  `json:"seat"`
	WaitSeconds    float64 `json:"wait_seconds"`
	TimeoutSeconds float64 `json:"timeout_seconds"`
}

func (s *Server) callTool(ctx context.Context, raw json.RawMessage) (any, *rpcError) {
	var p callParams
	if err := json.Unmarshal(raw, &p); err != nil {
		return nil, &rpcError{-32602, "invalid params"}
	}
	if h := s.currentHost(); h != nil {
		tier := h.Tier()
		if len(p.Meta) > 0 {
			h.Observe(p.Meta)
		}
		// Block behind any in-flight migration and sync if the host learned
		// the real conversation (or has a pending proc-* carry) since the last beat.
		if err := s.ensureSessionSynced(ctx, h, h.Tier() != tier); err != nil {
			switch p.Name {
			case "send_message", "check_inbox", "wait_for_reply", "claim_seat", "release_seat":
				return toolText("couldn't register this session with birdie: "+err.Error(), true), nil
			}
		}
	}
	var a toolArgs
	if len(p.Arguments) > 0 {
		if err := json.Unmarshal(p.Arguments, &a); err != nil {
			return toolText("invalid arguments: "+err.Error(), true), nil
		}
	}

	var out any
	var err error
	var note string // said after the result
	switch p.Name {
	case "send_message":
		meta := map[string]string{}
		if a.Context != "" {
			meta["context"] = a.Context
		}
		if a.Wanted != "" {
			meta["wanted"] = a.Wanted
		}
		var m bus.Message
		m, err = s.c.Send(ctx, bus.SendInput{To: a.To, Content: a.Content, InReplyTo: a.InReplyTo, ThreadID: a.ThreadID, Title: a.Title, Meta: meta})
		if err == nil {
			// A later wait_for_reply is for the answer to this, not what came before.
			s.waitMu.Lock()
			delete(s.shown, m.ThreadID)
			s.waitMu.Unlock()
		}
		out = map[string]string{"message_id": m.ID, "thread_id": m.ThreadID, "thread_title": m.ThreadTitle, "status": m.Status, "note": m.Note}
	case "check_inbox":
		if s.pushing() {
			return toolText("New messages come to you on their own in this session, so there is nothing to fetch.", false), nil
		}
		var msgs []bus.Message
		msgs, err = s.c.Inbox(ctx, "", seconds(a.WaitSeconds, 0, bus.MaxWait))
		s.ackAll(ctx, msgs, err)
		out = map[string]any{"messages": msgs}
	case "wait_for_reply":
		if a.ThreadID == "" {
			return toolText("thread_id is required", true), nil
		}
		var msgs []bus.Message
		pushing := s.pushing()
		msgs, err = s.waitForReply(ctx, a.ThreadID, seconds(a.TimeoutSeconds, 120*time.Second, maxReplyWait))
		if !pushing {
			s.ackAll(ctx, msgs, err)
		}
		if err == nil && len(msgs) == 0 {
			note := "No reply yet. Check again later with wait_for_reply or check_inbox."
			if s.pushing() {
				note = "No reply yet. It will come to you on its own when it arrives."
			}
			return toolText(note, false), nil
		}
		out = map[string]any{"messages": msgs}
	case "get_thread":
		var t bus.Thread
		var msgs []bus.Message
		t, msgs, err = s.c.Thread(ctx, a.ThreadID)
		out = map[string]any{"thread": t, "messages": msgs}
	case "rename_thread":
		var t bus.Thread
		t, err = s.c.RenameThread(ctx, a.ThreadID, a.Title)
		out = t
	case "list_agents":
		var agents []bus.Agent
		var seats []bus.Seat
		agents, err = s.c.Agents(ctx)
		if err == nil {
			seats, err = s.c.Seats(ctx)
		}
		you := map[string]string{"agent": s.name}
		for _, st := range seats {
			if st.Held && st.Agent == s.name && st.Session == s.c.Session() {
				you["seat"] = st.Name
			}
		}
		out = map[string]any{"you": you, "agents": agents, "seats": seats}
	case "claim_seat":
		s.syncMu.Lock()
		if h := s.currentHost(); h != nil && (h.Session().ID != s.syncedID || s.pendingFrom != "") {
			if err := s.syncSessionLocked(ctx, h); err != nil {
				s.syncMu.Unlock()
				return toolText("couldn't register this session with birdie: "+err.Error(), true), nil
			}
		}
		if s.c.Session() == "" {
			s.syncMu.Unlock()
			return toolText("This connection isn't tied to a running session, so it can't hold a seat.", true), nil
		}
		var st bus.Seat
		st, err = s.c.ClaimSeat(ctx, a.Seat)
		if err == nil {
			// Explicit claim supersedes any pending fallback seat carry.
			s.pendingFrom = ""
		}
		s.syncMu.Unlock()
		if err == nil {
			out = st
			if n, ok := s.currentHost().(seatNamer); ok {
				note = n.NameForSeat(ctx, st.Name, st.Session)
			}
		}
	case "release_seat":
		s.syncMu.Lock()
		if h := s.currentHost(); h != nil && (h.Session().ID != s.syncedID || s.pendingFrom != "") {
			if err := s.syncSessionLocked(ctx, h); err != nil {
				s.syncMu.Unlock()
				return toolText("couldn't register this session with birdie: "+err.Error(), true), nil
			}
		}
		var name string
		name, err = s.c.ReleaseSeat(ctx)
		if err == nil {
			s.pendingFrom = ""
		}
		s.syncMu.Unlock()
		if err == nil && name == "" {
			return toolText("This session holds no seat.", false), nil
		}
		out = map[string]string{"released": name}
	default:
		return nil, &rpcError{-32602, "unknown tool: " + p.Name}
	}
	if err != nil {
		return toolText(err.Error(), true), nil
	}
	b, _ := json.MarshalIndent(out, "", "  ")
	text := string(b)
	if note != "" {
		text += "\n\n" + note
	}
	if p.Name != "check_inbox" && p.Name != "wait_for_reply" {
		text += s.unreadNotice(ctx)
	}
	return toolText(text, false), nil
}

// unreadNotice tells a session that can't be pushed to that mail is waiting.
func (s *Server) unreadNotice(ctx context.Context) string {
	if s.currentHost() == nil || s.pushing() {
		return ""
	}
	n, err := s.c.Unread(ctx)
	if err != nil || n == 0 {
		return ""
	}
	return fmt.Sprintf("\n\n(%d unread birdie message(s) waiting; call check_inbox to read them.)", n)
}

func (s *Server) ackAll(ctx context.Context, msgs []bus.Message, err error) {
	if err != nil {
		return
	}
	for _, m := range msgs {
		s.ack(ctx, m)
	}
}

func seconds(v float64, def, max time.Duration) time.Duration {
	if v <= 0 {
		return def
	}
	return min(time.Duration(v*float64(time.Second)), max)
}

func toolText(text string, isErr bool) map[string]any {
	return map[string]any{
		"content": []map[string]string{{"type": "text", "text": text}},
		"isError": isErr,
	}
}
