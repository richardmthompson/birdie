package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"birdie/internal/bus"
)

// seatHeld is true when the seat's session has reported since ? and not closed.
const seatHeld = `EXISTS (SELECT 1 FROM sessions s WHERE s.agent = st.agent AND s.id = st.session AND s.last_seen >= ? AND s.ended_at = 0)`

// seatCols reads a seat row aliased st, with its holder's state.
const seatCols = `st.name, st.agent, st.session, st.claimed_at,
	COALESCE((SELECT s.name FROM sessions s WHERE s.agent = st.agent AND s.id = st.session), ''),
	` + seatHeld + `,
	(SELECT COUNT(*) FROM messages m WHERE m.to_seat = st.name AND m.status = 'queued')`

func scanSeat(r scanner) (bus.Seat, error) {
	var st bus.Seat
	var claimed int64
	if err := r.Scan(&st.Name, &st.Agent, &st.Session, &claimed, &st.SessionName, &st.Held, &st.Waiting); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return st, bus.ErrNotFound
		}
		return st, err
	}
	if claimed > 0 {
		st.ClaimedAt = time.UnixMilli(claimed).UTC()
	}
	return st, nil
}

func (s *SQLite) ClaimSeat(ctx context.Context, name, agent, session string, liveSince, now time.Time) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var holder, holderSession string
	var held bool
	err = tx.QueryRowContext(ctx, `SELECT st.agent, st.session, `+seatHeld+` FROM seats st WHERE st.name = ?`, liveSince.UnixMilli(), name).
		Scan(&holder, &holderSession, &held)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if held && (holder != agent || holderSession != session) {
		return fmt.Errorf("%w: seat %q is held by %s/%s, which is still running", bus.ErrConflict, name, holder, holderSession)
	}
	// Agents and seats share one set of names, so an address is never both.
	var isAgent bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM agents WHERE name = ?)`, name).Scan(&isAgent); err != nil {
		return err
	}
	if isAgent {
		return fmt.Errorf("%w: %q is an agent's name, so it can't be a seat", bus.ErrInvalid, name)
	}
	// A session holds one seat: taking this one gives up any other.
	if _, err := tx.ExecContext(ctx, `UPDATE seats SET agent = '', session = '' WHERE agent = ? AND session = ? AND name != ?`, agent, session, name); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO seats (name, agent, session, claimed_at) VALUES (?, ?, ?, ?)
		 ON CONFLICT(name) DO UPDATE SET agent = excluded.agent, session = excluded.session, claimed_at = excluded.claimed_at`,
		name, agent, session, now.UnixMilli()); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *SQLite) ReleaseSeat(ctx context.Context, name, agent, session string) (bool, error) {
	q, args := `UPDATE seats SET agent = '', session = '' WHERE name = ? AND session != ''`, []any{name}
	if agent != "" {
		q += ` AND agent = ? AND session = ?`
		args = append(args, agent, session)
	}
	res, err := s.db.ExecContext(ctx, q, args...)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

func (s *SQLite) GetSeat(ctx context.Context, name string, liveSince time.Time) (bus.Seat, error) {
	since := liveSince.UnixMilli()
	return scanSeat(s.db.QueryRowContext(ctx, `SELECT `+seatCols+` FROM seats st WHERE st.name = ?`, since, name))
}

func (s *SQLite) SeatOf(ctx context.Context, agent, session string) (string, error) {
	if session == "" {
		return "", nil
	}
	var name string
	err := s.db.QueryRowContext(ctx, `SELECT name FROM seats WHERE agent = ? AND session = ?`, agent, session).Scan(&name)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return name, err
}

func (s *SQLite) ListSeats(ctx context.Context, liveSince time.Time) ([]bus.Seat, error) {
	since := liveSince.UnixMilli()
	rows, err := s.db.QueryContext(ctx, `SELECT `+seatCols+` FROM seats st ORDER BY st.name`, since)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []bus.Seat{}
	for rows.Next() {
		st, err := scanSeat(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, st)
	}
	return out, rows.Err()
}

func (s *SQLite) CountSentToSeat(ctx context.Context, from, fromSession, seat string, since time.Time) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM messages WHERE sender = ? AND from_session = ? AND to_seat = ? AND created_at >= ?`,
		from, fromSession, seat, since.UnixMilli()).Scan(&n)
	return n, err
}

func (s *SQLite) AddSeat(ctx context.Context, name string) (bool, error) {
	// Agents and seats share one set of names, so an address is never both.
	res, err := s.db.ExecContext(ctx,
		`INSERT INTO seats (name) SELECT ? WHERE NOT EXISTS (SELECT 1 FROM agents WHERE name = ?)
		 ON CONFLICT(name) DO NOTHING`, name, name)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil || n > 0 {
		return n > 0, err
	}
	var isAgent bool
	if err := s.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM agents WHERE name = ?)`, name).Scan(&isAgent); err != nil {
		return false, err
	}
	if isAgent {
		return false, fmt.Errorf("%w: %q is an agent's name, so it can't be a seat", bus.ErrInvalid, name)
	}
	return false, nil
}

func (s *SQLite) RemoveSeat(ctx context.Context, name string, liveSince time.Time) error {
	// One statement, so a claim or a send can't slip in between the checks
	// and the delete. Mail a session took and hasn't confirmed counts as
	// waiting: it comes back to the seat if never confirmed.
	res, err := s.db.ExecContext(ctx, `DELETE FROM seats AS st WHERE st.name = ? AND NOT `+seatHeld+`
		AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.to_seat = st.name AND m.status IN ('queued', 'claimed'))`,
		name, liveSince.UnixMilli())
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n > 0 {
		return err
	}
	st, err := s.GetSeat(ctx, name, liveSince)
	if err != nil {
		return err
	}
	if st.Held {
		return fmt.Errorf("%w: seat %q is held by %s/%s, which is still running", bus.ErrConflict, name, st.Agent, st.Session)
	}
	return fmt.Errorf("%w: seat %q has messages waiting or not yet confirmed", bus.ErrConflict, name)
}
