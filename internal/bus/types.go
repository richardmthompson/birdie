// Package bus is the protocol-neutral core of birdie: agents, messages,
// threads, inboxes and outbound delivery. Every transport (HTTP, MCP, A2A,
// ACP, webhooks) is a thin adapter over this package.
package bus

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"time"
)

var (
	ErrNotFound     = errors.New("not found")
	ErrUnauthorized = errors.New("unauthorized")
	ErrForbidden    = errors.New("forbidden")
	ErrInvalid      = errors.New("invalid request")
	// ErrConflict means someone else holds what was asked for.
	ErrConflict = errors.New("conflict")
	// ErrLoop refuses a message because two agents look stuck in a loop.
	ErrLoop = errors.New("too many messages")
	// ErrAccepted is returned by a Deliverer that has taken the message and
	// will finish later, by calling Bus.Complete. It isn't a failure.
	ErrAccepted = errors.New("accepted")
)

const (
	StatusQueued = "queued"
	// StatusClaimed means a receiver has the message but hasn't confirmed the
	// agent got it. If it never confirms, the message is delivered again.
	StatusClaimed   = "claimed"
	StatusDelivered = "delivered"
	StatusReplied   = "replied"
	StatusFailed    = "failed"

	// DeliveryPull agents fetch their own inbox (MCP, HTTP long-poll).
	// Any other delivery kind is pushed by the Deliverer registered for it.
	DeliveryPull = "pull"

	// SystemSender is the sender of notices the bus itself writes. It is not
	// an agent, can't be registered, and can't be answered.
	SystemSender = "birdie"
	// LegacySystemSender signed notices sent under the project's old name.
	LegacySystemSender = "agent-bus"

	// How soon a session sees a message.
	TierPush = "push" // at once, even if idle
	TierTurn = "turn" // at its next tool call or end of turn
	TierPull = "pull" // only when it checks

	// What a session is doing, when its agent says. Most agents don't, and
	// their sessions have no state.
	StateBusy    = "busy"    // working on a turn
	StateIdle    = "idle"    // finished, until its user types again
	StateWaiting = "waiting" // stopped mid-turn until its user answers, as at a permission prompt
)

var namePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)

// ValidName reports whether name is usable as an agent name. Names double as
// token file names, so the pattern is deliberately strict.
// JoinsThread reports whether m is posted into a thread that was already
// going, other than as a reply, so its recipient may not have seen the
// earlier messages. A message that starts a thread shares its id.
func JoinsThread(m Message) bool {
	return m.InReplyTo == "" && !IsSystemSender(m.From) && strings.TrimPrefix(m.ThreadID, "thr_") != strings.TrimPrefix(m.ID, "msg_")
}

// IsSystemSender says whether a sender name means the bus itself.
func IsSystemSender(name string) bool { return name == SystemSender || name == LegacySystemSender }

func ValidName(name string) bool { return namePattern.MatchString(name) && !IsSystemSender(name) }

type Agent struct {
	Name string `json:"name"`
	// Description tells other agents what this agent is for. It is kept in
	// Config["description"].
	Description string `json:"description,omitempty"`
	// Label is the agent's name for people, such as "Claude Code" for claude.
	// It is kept in Config["label"]; see LabelOf.
	Label     string            `json:"label,omitempty"`
	TokenHash string            `json:"-"`
	Delivery  string            `json:"delivery"`
	Config    map[string]string `json:"-"`
	CreatedAt time.Time         `json:"created_at"`
	// Sessions lists the agent's running sessions, when it has any.
	Sessions []Session `json:"sessions,omitempty"`
}

// defaultLabels names the agents birdie adds by default, for agents added
// before birdie saved labels.
var defaultLabels = map[string]string{
	"claude":          "Claude Code",
	"codex":           "Codex",
	"grok-tui":        "Grok CLI",
	"grok":            "Grok CLI (headless)",
	"hermes":          "Hermes",
	"hermes-headless": "Hermes (headless)",
	"grok-bot":        "Grok Bot",
	"me":              "You",
}

// LabelOf is an agent's name for people: the label saved with it, the label
// of its default name, or else the name itself.
func LabelOf(name string, config map[string]string) string {
	if l := strings.TrimSpace(config["label"]); l != "" {
		return l
	}
	if l, ok := defaultLabels[name]; ok {
		return l
	}
	return name
}

// DisplayName is the agent's label, worked out from its name and config when
// it wasn't loaded from the store.
func (a Agent) DisplayName() string {
	if a.Label != "" {
		return a.Label
	}
	return LabelOf(a.Name, a.Config)
}

// Session is one running conversation of an agent, such as one open Claude
// Code window. All sessions of an agent share its name and token.
type Session struct {
	ID    string `json:"id"`
	Agent string `json:"agent"`
	// Name is how other agents address it: agent/name.
	Name string `json:"name,omitempty"`
	Cwd  string `json:"cwd,omitempty"`
	// Branch is the git branch checked out in Cwd, or the commit when no
	// branch is.
	Branch string `json:"branch,omitempty"`
	Tier   string `json:"tier"`
	// State is StateBusy, StateIdle or StateWaiting, or empty when its agent
	// doesn't say.
	State string `json:"state,omitempty"`
	// Default marks the session that takes new conversations.
	Default bool `json:"default,omitempty"`
	// ActiveAt is when its user or model last did something. While it is idle
	// or waiting, that is when it stopped.
	ActiveAt time.Time `json:"active_at"`
	LastSeen time.Time `json:"last_seen"`
	// EndedAt is when it said it was closing.
	EndedAt time.Time `json:"ended_at,omitzero"`
}

// Live reports whether the session counts as running at now.
func (s Session) Live(now time.Time) bool {
	return s.EndedAt.IsZero() && !s.LastSeen.Before(now.Add(-SessionTTL))
}

// StoppedAt is when a session that isn't running stopped: when it closed, or
// when it last reported.
func (s Session) StoppedAt() time.Time {
	if !s.EndedAt.IsZero() {
		return s.EndedAt
	}
	return s.LastSeen
}

// Seat is a standing role, such as night-shift-mm, that one session at a time
// holds. Messages sent to the seat's name reach whichever session holds it, in
// whatever agent, so senders never need to know which harness that is.
type Seat struct {
	Name string `json:"name"`
	// Agent and Session are the holder, or the last holder once it stopped.
	Agent   string `json:"agent,omitempty"`
	Session string `json:"session,omitempty"`
	// SessionName is the holder's session name, for people.
	SessionName string    `json:"session_name,omitempty"`
	ClaimedAt   time.Time `json:"claimed_at"`
	// Held reports whether a running session holds the seat now.
	Held bool `json:"held"`
	// Waiting counts messages for the seat that no session has taken yet.
	Waiting int `json:"waiting,omitempty"`
}

// SessionInput is what a session reports about itself.
type SessionInput struct {
	Name     string    `json:"name,omitempty"`
	Cwd      string    `json:"cwd,omitempty"`
	Branch   string    `json:"branch,omitempty"`
	Tier     string    `json:"tier,omitempty"`
	State    string    `json:"state,omitempty"`
	ActiveAt time.Time `json:"active_at,omitzero"`
}

type Message struct {
	ID       string `json:"id"`
	ThreadID string `json:"thread_id"`
	// ThreadTitle is the thread's title, as it was when the message was read.
	ThreadTitle string `json:"thread_title,omitempty"`
	InReplyTo   string `json:"in_reply_to,omitempty"`
	From        string `json:"from"`
	To          string `json:"to"`
	// FromSession and ToSession pin the message to sessions of those agents.
	// An empty ToSession means whichever session takes new conversations.
	FromSession string `json:"from_session,omitempty"`
	ToSession   string `json:"to_session,omitempty"`
	// FromSeat is the seat the sending session held when it sent. ToSeat is
	// the seat the message was sent to: whichever session holds that seat
	// takes it, and while none does it waits. Answers go back by seat.
	FromSeat  string            `json:"from_seat,omitempty"`
	ToSeat    string            `json:"to_seat,omitempty"`
	Content   string            `json:"content"`
	Meta      map[string]string `json:"meta,omitempty"`
	Status    string            `json:"status"`
	CreatedAt time.Time         `json:"created_at"`
	// Note says when the recipient will see the message. Only set on the
	// result of a send.
	Note string `json:"note,omitempty"`

	Attempts int `json:"-"`
}

type SendInput struct {
	To       string `json:"to"`
	Content  string `json:"content"`
	ThreadID string `json:"thread_id,omitempty"`
	// Title names a thread this message starts; it's ignored in one already
	// going. Without it, the thread is named after the message.
	Title     string            `json:"title,omitempty"`
	InReplyTo string            `json:"in_reply_to,omitempty"`
	Meta      map[string]string `json:"meta,omitempty"`
	// FromSession is the sending session, so an answer can come back to it.
	FromSession string `json:"from_session,omitempty"`
}

// ReceiveInput selects which messages a receiver takes.
type ReceiveInput struct {
	Agent  string
	Thread string
	Wait   time.Duration
	// Session scopes the inbox to one session: messages pinned to it, plus new
	// conversations if it is the agent's default session. Empty takes all.
	Session string
	// Lease, when set, keeps claimed messages for the receiver only this long
	// unless it confirms them with Ack. Without it they count as delivered at once.
	Lease time.Duration
}

// ClaimFilter is ReceiveInput as the store needs it.
type ClaimFilter struct {
	Agent, Thread, Session string
	// Unpinned also takes messages not pinned to a live session.
	Unpinned  bool
	LiveSince time.Time
	Limit     int
	// LeaseUntil, when set, claims rather than delivers.
	LeaseUntil time.Time
}

// Outbound is a queued message for a push-delivered agent.
type Outbound struct {
	Message Message
	Agent   Agent
}

type Store interface {
	CreateAgent(ctx context.Context, a Agent) error
	DeleteAgent(ctx context.Context, name string) error
	GetAgent(ctx context.Context, name string) (Agent, error)
	AgentByTokenHash(ctx context.Context, hash string) (Agent, error)
	ListAgents(ctx context.Context) ([]Agent, error)

	InsertMessage(ctx context.Context, m Message) error
	GetMessage(ctx context.Context, id string) (Message, error)
	// ThreadAccess reports whether the thread has any messages and whether
	// agent sent or received one of them.
	// A non-empty seat counts as a member wherever a message went to or came
	// from that seat.
	ThreadAccess(ctx context.Context, threadID, agent, seat string) (exists, member bool, err error)
	// Thread returns every message in the thread once agent is in it, and
	// none before.
	Thread(ctx context.Context, threadID, agent, seat string) ([]Message, error)
	// SendMessage stores m, and t if m's thread has no record yet, together:
	// both or neither.
	SendMessage(ctx context.Context, m Message, t Thread) error
	// GetThread returns a thread's record.
	GetThread(ctx context.Context, id string) (Thread, error)
	// RenameThread sets a thread's title, saying who did and when.
	RenameThread(ctx context.Context, id, title, by string, at time.Time) error
	// ThreadTitles maps the given thread ids to their titles.
	ThreadTitles(ctx context.Context, ids []string) (map[string]string, error)
	// TakenBy is the session that took message id, or "" if none has.
	TakenBy(ctx context.Context, id string) (string, error)
	// ThreadSessions are the sessions of agent that took part in the thread,
	// by sending a message there or taking one, most recent first.
	ThreadSessions(ctx context.Context, threadID, agent string) ([]string, error)
	// ClaimInbox takes up to f.Limit messages for f.Agent, oldest first:
	// queued ones and claimed ones whose lease ran out.
	ClaimInbox(ctx context.Context, f ClaimFilter, now time.Time) ([]Message, error)
	// CountInbox counts what ClaimInbox would take.
	CountInbox(ctx context.Context, f ClaimFilter, now time.Time) (int, error)
	// CountSent counts messages from one agent to another since a time.
	CountSent(ctx context.Context, from, to string, since time.Time) (int, error)
	// CountSentToSeat counts messages from one session of an agent to a seat
	// since a time.
	CountSentToSeat(ctx context.Context, from, fromSession, seat string, since time.Time) (int, error)

	DueOutbound(ctx context.Context, now time.Time, limit int) ([]Outbound, error)
	MarkDelivered(ctx context.Context, id string, at time.Time) error
	RecordFailure(ctx context.Context, id, errMsg string, next time.Time, failed bool) error
	// MarkClaimed records that a Deliverer is working on the message.
	MarkClaimed(ctx context.Context, id string) error
	// Settle moves a claimed message addressed to agent to delivered (ok) or
	// back to queued. It reports whether anything changed.
	Settle(ctx context.Context, id, agent string, ok bool, at time.Time) (bool, error)
	// MarkReplied records that agent answered the message: as its
	// recipient, or, with seat set, as the holder of the seat it went to. It
	// reports whether anything changed.
	MarkReplied(ctx context.Context, id, agent, seat string) (bool, error)
	// ReleaseOutbound requeues work Deliverers had in progress when the bus
	// stopped.
	ReleaseOutbound(ctx context.Context) error

	// UpsertSession records a report from a running session.
	UpsertSession(ctx context.Context, s Session) error
	// EndSession records that a session closed. Until it reports again, it no
	// longer counts as running.
	EndSession(ctx context.Context, agent, id string, at time.Time) error
	// LiveSessions returns the agent's running sessions: seen since a time,
	// and not closed.
	LiveSessions(ctx context.Context, agent string, since time.Time) ([]Session, error)
	// RecentSessions returns the agent's sessions seen since a time, running
	// or not.
	RecentSessions(ctx context.Context, agent string, since time.Time) ([]Session, error)

	// ClaimSeat makes session of agent the seat's holder, unless another
	// session that has reported since liveSince holds it (ErrConflict) or an
	// agent has the name (ErrInvalid). The session gives up any other seat
	// it held.
	ClaimSeat(ctx context.Context, name, agent, session string, liveSince, now time.Time) error
	// ReleaseSeat frees the seat if session of agent holds it; with agent
	// empty it frees it whoever holds it. It reports whether it did.
	ReleaseSeat(ctx context.Context, name, agent, session string) (bool, error)
	// GetSeat returns the seat with its holder's state, or ErrNotFound.
	GetSeat(ctx context.Context, name string, liveSince time.Time) (Seat, error)
	// SeatOf is the seat session of agent holds, or "".
	SeatOf(ctx context.Context, agent, session string) (string, error)
	// AddSeat records a seat nobody holds yet, so messages to it wait for its
	// first holder. It reports whether the seat is new; an agent's name is
	// refused (ErrInvalid).
	AddSeat(ctx context.Context, name string) (bool, error)
	// RemoveSeat forgets a seat. It refuses while a running session holds it
	// or messages wait for it (ErrConflict).
	RemoveSeat(ctx context.Context, name string, liveSince time.Time) error
	// ListSeats returns every seat by name.
	ListSeats(ctx context.Context, liveSince time.Time) ([]Seat, error)

	Close() error
}

// Deliverer pushes messages to agents whose Delivery equals Kind(). This is
// the outbound glue point for webhooks, A2A clients, ACP clients and so on.
type Deliverer interface {
	Kind() string
	Deliver(ctx context.Context, to Agent, m Message) error
}
