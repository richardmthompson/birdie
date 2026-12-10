package bus_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"birdie/internal/bus"
)

func claim(t *testing.T, b *bus.Bus, agent, session, seat string) {
	t.Helper()
	if _, err := b.ClaimSeat(context.Background(), agent, session, seat); err != nil {
		t.Fatal(err)
	}
}

func send(t *testing.T, b *bus.Bus, from string, in bus.SendInput) bus.Message {
	t.Helper()
	m, err := b.Send(context.Background(), from, in)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func contents(msgs []bus.Message) []string {
	var out []string
	for _, m := range msgs {
		out = append(out, m.Content)
	}
	return out
}

// A seat reaches its holder in whatever agent, and the sender never names it.
func TestSeatReachesItsHolderInAnyAgent(t *testing.T) {
	b, st := newBus(t)
	addAgent(t, st, "claude", nil)
	addAgent(t, st, "agy", nil)
	now := time.Now()
	report(t, b, "claude", "c1", "vox-prime", bus.TierPush, now)
	report(t, b, "agy", "a1", "vox", bus.TierTurn, now)
	report(t, b, "agy", "a2", "vox", bus.TierTurn, now.Add(time.Second)) // the agy default
	claim(t, b, "agy", "a1", "night-shift-mm")

	m := send(t, b, "claude", bus.SendInput{To: "night-shift-mm", Content: "brief", FromSession: "c1"})
	if m.ToSeat != "night-shift-mm" || !strings.Contains(m.Note, "seat night-shift-mm") {
		t.Fatalf("seat %q, note %q", m.ToSeat, m.Note)
	}
	if got := take(t, b, "agy", "a2"); len(got) != 0 {
		t.Fatalf("the agy default took seat mail: %v", contents(got))
	}
	if got := take(t, b, "claude", "c1"); len(got) != 0 {
		t.Fatalf("another agent took seat mail: %v", contents(got))
	}
	got := take(t, b, "agy", "a1")
	if len(got) != 1 || got[0].Content != "brief" || got[0].To != "agy" || got[0].ToSession != "a1" {
		t.Fatalf("holder got %+v", got)
	}
}

// With nobody holding the seat, mail waits, and the next holder gets it even
// in another agent than the last one.
func TestSeatMailWaitsForTheNextHolder(t *testing.T) {
	b, st := newBus(t)
	addAgent(t, st, "claude", nil)
	addAgent(t, st, "agy", nil)
	now := time.Now()
	report(t, b, "claude", "c1", "vox-prime", bus.TierPush, now)
	report(t, b, "claude", "c2", "other", bus.TierPush, now)
	report(t, b, "agy", "a1", "vox", bus.TierTurn, now)
	claim(t, b, "claude", "c2", "night-shift-mm")
	if _, err := b.ReleaseSeat(context.Background(), "claude", "c2", ""); err != nil {
		t.Fatal(err)
	}

	m := send(t, b, "claude", bus.SendInput{To: "night-shift-mm", Content: "held one", FromSession: "c1"})
	if m.To != "" || !strings.HasPrefix(m.Note, "held:") {
		t.Fatalf("to %q, note %q", m.To, m.Note)
	}
	for _, s := range []string{"c1", "c2"} {
		if got := take(t, b, "claude", s); len(got) != 0 {
			t.Fatalf("%s took held mail: %v", s, contents(got))
		}
	}
	seats, _ := b.Seats(context.Background())
	if len(seats) != 1 || seats[0].Held || seats[0].Waiting != 1 {
		t.Fatalf("seats = %+v", seats)
	}

	claim(t, b, "agy", "a1", "night-shift-mm")
	if got := take(t, b, "agy", "a1"); len(got) != 1 || got[0].Content != "held one" {
		t.Fatalf("new holder got %v", contents(got))
	}
}

// When the holder stops, mail pinned to it waits for the seat instead of
// falling to its agent's default session.
func TestSeatMailOutlivesItsHolder(t *testing.T) {
	ctx := context.Background()
	b, st := newBus(t)
	addAgent(t, st, "claude", nil)
	now := time.Now()
	report(t, b, "claude", "c1", "sender", bus.TierPush, now)
	report(t, b, "claude", "c2", "holder", bus.TierPush, now)
	report(t, b, "claude", "c3", "bystander", bus.TierPush, now.Add(time.Second))
	claim(t, b, "claude", "c2", "arlabs")
	send(t, b, "claude", bus.SendInput{To: "arlabs", Content: "for arlabs", FromSession: "c1"})
	if err := b.EndSession(ctx, "claude", "c2"); err != nil {
		t.Fatal(err)
	}
	if got := take(t, b, "claude", "c3"); len(got) != 0 {
		t.Fatalf("default took a stopped holder's seat mail: %v", contents(got))
	}
	report(t, b, "claude", "c4", "arlabs", bus.TierPush, time.Now())
	claim(t, b, "claude", "c4", "arlabs")
	if got := take(t, b, "claude", "c4"); len(got) != 1 {
		t.Fatalf("new holder got %v", contents(got))
	}
}

func TestOneRunningHolderPerSeat(t *testing.T) {
	ctx := context.Background()
	b, st := newBus(t)
	addAgent(t, st, "claude", nil)
	addAgent(t, st, "agy", nil)
	now := time.Now()
	report(t, b, "claude", "c1", "x", bus.TierPush, now)
	report(t, b, "agy", "a1", "vox", bus.TierTurn, now)
	claim(t, b, "claude", "c1", "ceo")
	if _, err := b.ClaimSeat(ctx, "agy", "a1", "ceo"); !errors.Is(err, bus.ErrConflict) {
		t.Fatalf("second claim: err = %v, want ErrConflict", err)
	}
	claim(t, b, "claude", "c1", "ceo") // claiming again is fine
	if err := b.EndSession(ctx, "claude", "c1"); err != nil {
		t.Fatal(err)
	}
	claim(t, b, "agy", "a1", "ceo") // a stopped holder doesn't block
}

func TestASessionHoldsOneSeat(t *testing.T) {
	ctx := context.Background()
	b, st := newBus(t)
	addAgent(t, st, "claude", nil)
	report(t, b, "claude", "c1", "x", bus.TierPush, time.Now())
	claim(t, b, "claude", "c1", "first")
	claim(t, b, "claude", "c1", "second")
	if seat, _ := b.SeatOf(ctx, "claude", "c1"); seat != "second" {
		t.Fatalf("holds %q", seat)
	}
	seats, _ := b.Seats(ctx)
	for _, s := range seats {
		if s.Name == "first" && s.Session != "" {
			t.Fatalf("first still held: %+v", s)
		}
	}
}

func TestSeatNamesCantBeAgentNames(t *testing.T) {
	b, st := newBus(t)
	addAgent(t, st, "claude", nil)
	addAgent(t, st, "agy", nil)
	report(t, b, "claude", "c1", "x", bus.TierPush, time.Now())
	for _, name := range []string{"agy", "Bad Name", ""} {
		if _, err := b.ClaimSeat(context.Background(), "claude", "c1", name); !errors.Is(err, bus.ErrInvalid) {
			t.Errorf("claim %q: err = %v, want ErrInvalid", name, err)
		}
	}
}

func TestUnknownNameIsRefused(t *testing.T) {
	b, st := newBus(t)
	addAgent(t, st, "claude", nil)
	_, err := b.Send(context.Background(), "claude", bus.SendInput{To: "nobody", Content: "hi"})
	if !errors.Is(err, bus.ErrNotFound) || !strings.Contains(err.Error(), "agent or seat") {
		t.Fatalf("err = %v", err)
	}
}

// Answers go seat to seat both ways, so a conversation survives either side
// changing sessions, and two sessions of one agent tell their ends apart.
func TestAnswersGoBackBySeat(t *testing.T) {
	b, st := newBus(t)
	addAgent(t, st, "claude", nil)
	addAgent(t, st, "agy", nil)
	now := time.Now()
	report(t, b, "claude", "c1", "vox-prime", bus.TierPush, now)
	report(t, b, "claude", "c2", "arlabs", bus.TierPush, now)
	report(t, b, "agy", "a1", "vox", bus.TierTurn, now)
	claim(t, b, "claude", "c1", "vox-prime")
	claim(t, b, "claude", "c2", "arlabs")
	claim(t, b, "agy", "a1", "ceo")

	// Claude to Claude: the answer from arlabs goes back to vox-prime.
	q := send(t, b, "claude", bus.SendInput{To: "arlabs", Content: "q", FromSession: "c1"})
	if q.FromSeat != "vox-prime" || q.ToSeat != "arlabs" {
		t.Fatalf("q = %+v", q)
	}
	take(t, b, "claude", "c2")
	a := send(t, b, "claude", bus.SendInput{InReplyTo: q.ID, Content: "a", FromSession: "c2"})
	if a.ToSeat != "vox-prime" || a.FromSeat != "arlabs" {
		t.Fatalf("answer = %+v", a)
	}
	if got := take(t, b, "claude", "c1"); len(got) != 1 || got[0].Content != "a" {
		t.Fatalf("vox-prime got %v", contents(got))
	}
	// vox-prime following up on its own message goes to arlabs again.
	f := send(t, b, "claude", bus.SendInput{InReplyTo: q.ID, Content: "more", FromSession: "c1"})
	if f.ToSeat != "arlabs" {
		t.Fatalf("follow-up = %+v", f)
	}
	take(t, b, "claude", "c2")

	// A new session takes the vox-prime seat over and follows up on the
	// seat's earlier question: it goes to arlabs, not back to itself.
	report(t, b, "claude", "c9", "vox-prime-2", bus.TierPush, time.Now())
	if err := b.EndSession(context.Background(), "claude", "c1"); err != nil {
		t.Fatal(err)
	}
	claim(t, b, "claude", "c9", "vox-prime")
	f2 := send(t, b, "claude", bus.SendInput{InReplyTo: q.ID, Content: "from the new vox-prime", FromSession: "c9"})
	if f2.ToSeat != "arlabs" || f2.FromSeat != "vox-prime" {
		t.Fatalf("takeover follow-up = %+v", f2)
	}

	// The ceo seat moves to a new agy session; an answer to its old message
	// reaches the new holder.
	q2 := send(t, b, "agy", bus.SendInput{To: "arlabs", Content: "from ceo", FromSession: "a1"})
	report(t, b, "agy", "a9", "vox", bus.TierTurn, time.Now())
	if err := b.EndSession(context.Background(), "agy", "a1"); err != nil {
		t.Fatal(err)
	}
	claim(t, b, "agy", "a9", "ceo")
	a2 := send(t, b, "claude", bus.SendInput{InReplyTo: q2.ID, Content: "to ceo", FromSession: "c2"})
	if a2.ToSeat != "ceo" {
		t.Fatalf("answer to moved seat = %+v", a2)
	}
	if got := take(t, b, "agy", "a9"); len(got) != 1 || got[0].Content != "to ceo" {
		t.Fatalf("new ceo got %v", contents(got))
	}
}

// A seat moving to another agent carries its conversations: the new holder
// may answer the seat's messages and read their threads.
func TestNewHolderInAnotherAgentSpeaksForTheSeat(t *testing.T) {
	ctx := context.Background()
	b, st := newBus(t)
	addAgent(t, st, "claude", nil)
	addAgent(t, st, "agy", nil)
	addAgent(t, st, "codex", nil)
	now := time.Now()
	report(t, b, "codex", "x1", "x", bus.TierPull, now)
	report(t, b, "claude", "c1", "a", bus.TierPush, now)
	report(t, b, "agy", "a1", "vox", bus.TierTurn, now)
	claim(t, b, "codex", "x1", "builder")
	claim(t, b, "claude", "c1", "arlabs")
	q := send(t, b, "codex", bus.SendInput{To: "arlabs", Content: "q", FromSession: "x1"})
	take(t, b, "claude", "c1")
	if err := b.EndSession(ctx, "claude", "c1"); err != nil {
		t.Fatal(err)
	}
	claim(t, b, "agy", "a1", "arlabs")
	if _, err := b.ThreadFor(ctx, q.ThreadID, "agy", "a2"); !errors.Is(err, bus.ErrNotFound) {
		t.Fatalf("a session without the seat read the thread: %v", err)
	}
	if msgs, err := b.ThreadFor(ctx, q.ThreadID, "agy", "a1"); err != nil || len(msgs) != 1 {
		t.Fatalf("new holder reads thread: %v, %v", contents(msgs), err)
	}
	a := send(t, b, "agy", bus.SendInput{InReplyTo: q.ID, Content: "answered by agy", FromSession: "a1"})
	if a.ToSeat != "builder" {
		t.Fatalf("answer = %+v", a)
	}
}

// A message a stopped holder claimed and never confirmed goes to the next
// holder once its lease runs out, even if the seat changed hands first.
func TestUnconfirmedSeatMailPassesToTheNextHolder(t *testing.T) {
	ctx := context.Background()
	b, st := newBus(t)
	addAgent(t, st, "claude", nil)
	now := time.Now()
	report(t, b, "claude", "c1", "sender", bus.TierPush, now)
	report(t, b, "claude", "c2", "old", bus.TierPush, now)
	report(t, b, "claude", "c3", "new", bus.TierPush, now)
	claim(t, b, "claude", "c2", "arlabs")
	send(t, b, "claude", bus.SendInput{To: "arlabs", Content: "x", FromSession: "c1"})
	got, err := b.ReceiveFor(ctx, bus.ReceiveInput{Agent: "claude", Session: "c2", Lease: 50 * time.Millisecond})
	if err != nil || len(got) != 1 {
		t.Fatalf("old holder: %v, %v", contents(got), err)
	}
	if err := b.EndSession(ctx, "claude", "c2"); err != nil {
		t.Fatal(err)
	}
	claim(t, b, "claude", "c3", "arlabs")
	time.Sleep(100 * time.Millisecond)
	if got := take(t, b, "claude", "c3"); len(got) != 1 {
		t.Fatalf("new holder got %v", contents(got))
	}
}

// Only the holder takes seat mail: not a former holder, and not a receiver
// that names no session.
func TestOnlyTheHolderTakesSeatMail(t *testing.T) {
	ctx := context.Background()
	b, st := newBus(t)
	addAgent(t, st, "claude", nil)
	now := time.Now()
	report(t, b, "claude", "c1", "sender", bus.TierPush, now)
	report(t, b, "claude", "c2", "holder", bus.TierPush, now)
	claim(t, b, "claude", "c2", "arlabs")
	send(t, b, "claude", bus.SendInput{To: "arlabs", Content: "x", FromSession: "c1"})
	if got, _ := b.ReceiveFor(ctx, bus.ReceiveInput{Agent: "claude"}); len(got) != 0 {
		t.Fatalf("a receiver with no session took seat mail: %v", contents(got))
	}
	if _, err := b.ReleaseSeat(ctx, "claude", "c2", ""); err != nil {
		t.Fatal(err)
	}
	if got := take(t, b, "claude", "c2"); len(got) != 0 {
		t.Fatalf("former holder took seat mail: %v", contents(got))
	}
}

// A holder that stops reporting and comes back still gets what was sent
// meanwhile, without claiming again.
func TestHolderThatComesBackGetsWhatWaited(t *testing.T) {
	ctx := context.Background()
	b, st := newBus(t)
	addAgent(t, st, "claude", nil)
	addAgent(t, st, "agy", nil)
	now := time.Now()
	report(t, b, "claude", "c1", "sender", bus.TierPush, now)
	report(t, b, "agy", "a1", "vox", bus.TierTurn, now)
	claim(t, b, "agy", "a1", "ceo")
	if err := b.EndSession(ctx, "agy", "a1"); err != nil {
		t.Fatal(err)
	}
	m := send(t, b, "claude", bus.SendInput{To: "ceo", Content: "while away", FromSession: "c1"})
	if !strings.HasPrefix(m.Note, "held:") {
		t.Fatalf("note = %q", m.Note)
	}
	report(t, b, "agy", "a1", "vox", bus.TierTurn, time.Now())
	if got := take(t, b, "agy", "a1"); len(got) != 1 {
		t.Fatalf("returning holder got %v", contents(got))
	}
}

func TestClaimNeedsARunningSessionOfTheAgent(t *testing.T) {
	ctx := context.Background()
	b, st := newBus(t)
	addAgent(t, st, "claude", nil)
	addAgent(t, st, "agy", nil)
	report(t, b, "claude", "c1", "night-shift-mm", bus.TierPush, time.Now())
	report(t, b, "agy", "a1", "vox", bus.TierTurn, time.Now())
	if _, err := b.ClaimSeat(ctx, "claude", "typo", "x"); !errors.Is(err, bus.ErrNotFound) {
		t.Errorf("unknown session: err = %v", err)
	}
	if _, err := b.ClaimSeat(ctx, "claude", "a1", "x"); !errors.Is(err, bus.ErrNotFound) {
		t.Errorf("another agent's session: err = %v", err)
	}
	seat, err := b.ClaimSeat(ctx, "claude", "night-shift-mm", "night-shift-mm") // by session name
	if err != nil || seat.Session != "c1" {
		t.Fatalf("claim by name: %+v, %v", seat, err)
	}
}

func TestAgentsCantTakeSeatNames(t *testing.T) {
	b, st := newBus(t)
	addAgent(t, st, "claude", nil)
	report(t, b, "claude", "c1", "x", bus.TierPush, time.Now())
	claim(t, b, "claude", "c1", "ceo")
	a := bus.Agent{Name: "ceo", TokenHash: bus.HashToken("t"), Delivery: bus.DeliveryPull, CreatedAt: time.Now()}
	if err := st.CreateAgent(context.Background(), a); !errors.Is(err, bus.ErrInvalid) {
		t.Fatalf("err = %v, want ErrInvalid", err)
	}
}

// Loop limits count per sending session and seat, not across all sessions
// of an agent.
func TestSeatLoopLimitIsPerSessionAndSeat(t *testing.T) {
	b, st := newBus(t)
	b.LoopLimit = 2
	addAgent(t, st, "claude", nil)
	now := time.Now()
	for _, s := range []string{"c1", "c2", "c3", "c4"} {
		report(t, b, "claude", s, s, bus.TierPush, now)
	}
	claim(t, b, "claude", "c3", "one")
	claim(t, b, "claude", "c4", "two")
	send(t, b, "claude", bus.SendInput{To: "one", Content: "1", FromSession: "c1"})
	send(t, b, "claude", bus.SendInput{To: "one", Content: "2", FromSession: "c1"})
	send(t, b, "claude", bus.SendInput{To: "two", Content: "3", FromSession: "c1"})
	send(t, b, "claude", bus.SendInput{To: "one", Content: "4", FromSession: "c2"})
	if _, err := b.Send(context.Background(), "claude", bus.SendInput{To: "one", Content: "5", FromSession: "c1"}); !errors.Is(err, bus.ErrLoop) {
		t.Fatalf("third to one from c1: err = %v, want ErrLoop", err)
	}
}

// Addressing still works as before when no seats exist.
func TestAgentAddressesWinOverSeats(t *testing.T) {
	b, st := newBus(t)
	addAgent(t, st, "claude", nil)
	addAgent(t, st, "agy", nil)
	report(t, b, "agy", "a1", "vox", bus.TierTurn, time.Now())
	m := send(t, b, "claude", bus.SendInput{To: "agy", Content: "hi"})
	if m.ToSeat != "" || m.To != "agy" {
		t.Fatalf("m = %+v", m)
	}
}

// A new holder answering a seat message it never took marks it answered, so
// it isn't delivered again.
func TestSuccessorsAnswerSettlesTheSeatMessage(t *testing.T) {
	ctx := context.Background()
	b, st := newBus(t)
	addAgent(t, st, "claude", nil)
	addAgent(t, st, "agy", nil)
	now := time.Now()
	report(t, b, "claude", "c1", "sender", bus.TierPush, now)
	report(t, b, "agy", "a1", "vox", bus.TierTurn, now)
	claim(t, b, "agy", "a1", "ceo")
	q := send(t, b, "claude", bus.SendInput{To: "ceo", Content: "q", FromSession: "c1"})
	send(t, b, "agy", bus.SendInput{InReplyTo: q.ID, Content: "a", FromSession: "a1"})
	got, err := st.GetMessage(ctx, q.ID)
	if err != nil || got.Status != bus.StatusReplied || got.To != "agy" {
		t.Fatalf("question = %+v, %v", got, err)
	}
	if again := take(t, b, "agy", "a1"); len(again) != 0 {
		t.Fatalf("answered message delivered again: %v", contents(again))
	}
}

// A seat added before anyone claims it holds messages for its first holder,
// while a name that is neither agent nor seat is still refused.
func TestAddedSeatHoldsMailForItsFirstHolder(t *testing.T) {
	ctx := context.Background()
	b, st := newBus(t)
	addAgent(t, st, "claude", nil)
	addAgent(t, st, "agy", nil)
	report(t, b, "claude", "c1", "sender", bus.TierPush, time.Now())
	if added, err := b.AddSeat(ctx, "vox-canvas"); err != nil || !added {
		t.Fatalf("add: %v, %v", added, err)
	}
	if added, err := b.AddSeat(ctx, "vox-canvas"); err != nil || added {
		t.Fatalf("add again: %v, %v", added, err)
	}
	if _, err := b.AddSeat(ctx, "agy"); !errors.Is(err, bus.ErrInvalid) {
		t.Fatalf("add an agent's name: err = %v", err)
	}
	m := send(t, b, "claude", bus.SendInput{To: "vox-canvas", Content: "first", FromSession: "c1"})
	if !strings.HasPrefix(m.Note, "held:") {
		t.Fatalf("note = %q", m.Note)
	}
	if _, err := b.Send(ctx, "claude", bus.SendInput{To: "vox-canvsa", Content: "typo"}); !errors.Is(err, bus.ErrNotFound) {
		t.Fatalf("typo: err = %v", err)
	}
	if err := b.RemoveSeat(ctx, "vox-canvas"); !errors.Is(err, bus.ErrConflict) {
		t.Fatalf("remove with mail waiting: err = %v", err)
	}
	report(t, b, "agy", "a1", "vox", bus.TierTurn, time.Now())
	claim(t, b, "agy", "a1", "vox-canvas")
	got := take(t, b, "agy", "a1")
	if len(got) != 1 {
		t.Fatalf("first holder got %v", contents(got))
	}
	if err := b.Ack(ctx, "agy", got[0].ID); err != nil {
		t.Fatal(err)
	}
	if err := b.RemoveSeat(ctx, "vox-canvas"); !errors.Is(err, bus.ErrConflict) {
		t.Fatalf("remove while held: err = %v", err)
	}
	if _, err := b.ReleaseSeat(ctx, "agy", "a1", ""); err != nil {
		t.Fatal(err)
	}
	if err := b.RemoveSeat(ctx, "vox-canvas"); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if _, err := b.Send(ctx, "claude", bus.SendInput{To: "vox-canvas", Content: "gone"}); !errors.Is(err, bus.ErrNotFound) {
		t.Fatalf("send to removed seat: err = %v", err)
	}
}

// A seat whose mail a session took and never confirmed can't be removed,
// even after that session gave the seat up.
func TestUnconfirmedMailKeepsASeat(t *testing.T) {
	ctx := context.Background()
	b, st := newBus(t)
	addAgent(t, st, "claude", nil)
	now := time.Now()
	report(t, b, "claude", "c1", "sender", bus.TierPush, now)
	report(t, b, "claude", "c2", "holder", bus.TierPush, now)
	claim(t, b, "claude", "c2", "arlabs")
	send(t, b, "claude", bus.SendInput{To: "arlabs", Content: "x", FromSession: "c1"})
	if got := take(t, b, "claude", "c2"); len(got) != 1 { // leased, not confirmed
		t.Fatalf("holder got %v", contents(got))
	}
	if _, err := b.ReleaseSeat(ctx, "claude", "c2", ""); err != nil {
		t.Fatal(err)
	}
	if err := b.RemoveSeat(ctx, "arlabs"); !errors.Is(err, bus.ErrConflict) {
		t.Fatalf("remove with unconfirmed mail: err = %v", err)
	}
}

// Mail can't be stored for a seat that no longer exists.
func TestNoMailForARemovedSeat(t *testing.T) {
	ctx := context.Background()
	b, st := newBus(t)
	addAgent(t, st, "claude", nil)
	if _, err := b.AddSeat(ctx, "gone"); err != nil {
		t.Fatal(err)
	}
	err := st.InsertMessage(ctx, bus.Message{ID: "m1", ThreadID: "t1", From: "claude", ToSeat: "gone", Content: "x", Status: bus.StatusQueued, CreatedAt: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	err = st.InsertMessage(ctx, bus.Message{ID: "m2", ThreadID: "t1", From: "claude", ToSeat: "never", Content: "x", Status: bus.StatusQueued, CreatedAt: time.Now()})
	if !errors.Is(err, bus.ErrNotFound) {
		t.Fatalf("insert for a missing seat: err = %v", err)
	}
}
