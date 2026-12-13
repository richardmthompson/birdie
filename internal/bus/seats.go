package bus

import (
	"context"
	"fmt"
	"time"
)

// ClaimSeat makes the session the seat's holder. It fails with ErrConflict
// while another running session holds it. A seat can't share a name with an
// agent, so an address is never both. Messages waiting for the seat are the
// session's from then on.
func (b *Bus) ClaimSeat(ctx context.Context, agent, session, name string) (Seat, error) {
	if !ValidName(name) {
		return Seat{}, fmt.Errorf("%w: bad seat name %q (lowercase letters, digits, '.', '_' and '-')", ErrInvalid, name)
	}
	if session == "" {
		return Seat{}, fmt.Errorf("%w: only a running session can hold a seat", ErrInvalid)
	}
	// The session must be one of the agent's running ones, named by id or
	// by a name only one of them has.
	s, err := b.findSession(ctx, Agent{Name: agent}, session)
	if err != nil {
		return Seat{}, err
	}
	session = s.ID
	now := time.Now()
	if err := b.store.ClaimSeat(ctx, name, agent, session, now.Add(-SessionTTL), now.UTC()); err != nil {
		return Seat{}, err
	}
	b.notify(agent)
	b.emit(Event{Kind: "seat", Type: "claimed", Agent: agent, Session: session, Name: name})
	return b.store.GetSeat(ctx, name, now.Add(-SessionTTL))
}

// ReleaseSeat gives up the seat the session holds. With name empty it gives up
// whichever seat that is. It returns the seat given up, or "" if none.
func (b *Bus) ReleaseSeat(ctx context.Context, agent, session, name string) (string, error) {
	if name == "" {
		var err error
		if name, err = b.store.SeatOf(ctx, agent, session); err != nil || name == "" {
			return "", err
		}
	}
	ok, err := b.store.ReleaseSeat(ctx, name, agent, session)
	if err != nil || !ok {
		return "", err
	}
	b.emit(Event{Kind: "seat", Type: "released", Agent: agent, Session: session, Name: name})
	return name, nil
}

// AddSeat records a seat before anyone claims it, so messages to it wait for
// its first holder instead of being refused as an unknown name.
func (b *Bus) AddSeat(ctx context.Context, name string) (bool, error) {
	if !ValidName(name) {
		return false, fmt.Errorf("%w: bad seat name %q (lowercase letters, digits, '.', '_' and '-')", ErrInvalid, name)
	}
	added, err := b.store.AddSeat(ctx, name)
	if added {
		b.emit(Event{Kind: "seat", Type: "added", Name: name})
	}
	return added, err
}

// RemoveSeat forgets a seat that nobody holds and nothing waits for.
func (b *Bus) RemoveSeat(ctx context.Context, name string) error {
	if err := b.store.RemoveSeat(ctx, name, time.Now().Add(-SessionTTL)); err != nil {
		return err
	}
	b.emit(Event{Kind: "seat", Type: "removed", Name: name})
	return nil
}

// FreeSeat frees a seat whoever holds it, for people clearing a stuck one.
func (b *Bus) FreeSeat(ctx context.Context, name string) (bool, error) {
	ok, err := b.store.ReleaseSeat(ctx, name, "", "")
	if ok {
		b.emit(Event{Kind: "seat", Type: "released", Name: name})
	}
	return ok, err
}

// Seats lists every seat with its holder.
func (b *Bus) Seats(ctx context.Context) ([]Seat, error) {
	return b.store.ListSeats(ctx, time.Now().Add(-SessionTTL))
}

// SeatOf is the seat the session holds, or "".
func (b *Bus) SeatOf(ctx context.Context, agent, session string) (string, error) {
	return b.store.SeatOf(ctx, agent, session)
}

// senderSide reports whether the sender of an answer to p stands at p's
// sending end. Its seat decides first, so a session that took a seat over
// speaks for it; then the agent; and when both ends are one agent, as between
// two Claude Code sessions, the session.
func senderSide(p Message, from, fromSession, fromSeat string) bool {
	if fromSeat != "" && p.FromSeat != p.ToSeat {
		switch fromSeat {
		case p.FromSeat:
			return true
		case p.ToSeat:
			return false
		}
	}
	if p.From != p.To {
		return p.From == from
	}
	if fromSession != "" && p.FromSession != "" {
		return p.FromSession == fromSession
	}
	return false
}

// seatNote says when a message to the seat will be seen.
func (b *Bus) seatNote(ctx context.Context, seat Seat) string {
	if !seat.Held {
		return fmt.Sprintf("held: no running session holds seat %s; whichever session holds it next gets this", seat.Name)
	}
	to, err := b.store.GetAgent(ctx, seat.Agent)
	if err != nil {
		return "queued for seat " + seat.Name
	}
	return "seat " + seat.Name + ", " + b.deliveryNote(ctx, to, Message{ToSession: seat.Session})
}
