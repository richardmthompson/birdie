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
	if m.To != "agy" || m.ToSession != "a1" || m.ToSeat != "night-shift-mm" {
		t.Fatalf("routed to %s/%s seat %q", m.To, m.ToSession, m.ToSeat)
	}
	if !strings.Contains(m.Note, "seat night-shift-mm") {
		t.Errorf("note = %q", m.Note)
	}
	if got := take(t, b, "agy", "a2"); len(got) != 0 {
		t.Fatalf("the agy default took seat mail: %v", contents(got))
	}
	if got := take(t, b, "agy", "a1"); len(got) != 1 || got[0].Content != "brief" {
		t.Fatalf("holder got %v", contents(got))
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
	if q.FromSeat != "vox-prime" || q.ToSession != "c2" {
		t.Fatalf("q = %+v", q)
	}
	a := send(t, b, "claude", bus.SendInput{InReplyTo: q.ID, Content: "a", FromSession: "c2"})
	if a.ToSeat != "vox-prime" || a.ToSession != "c1" || a.FromSeat != "arlabs" {
		t.Fatalf("answer = %+v", a)
	}
	// vox-prime following up on its own message goes to arlabs again.
	f := send(t, b, "claude", bus.SendInput{InReplyTo: q.ID, Content: "more", FromSession: "c1"})
	if f.ToSeat != "arlabs" || f.ToSession != "c2" {
		t.Fatalf("follow-up = %+v", f)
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
	if a2.To != "agy" || a2.ToSession != "a9" {
		t.Fatalf("answer to moved seat = %+v", a2)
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
