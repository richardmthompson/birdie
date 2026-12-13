package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"text/tabwriter"
	"time"

	"birdie/internal/bus"
)

const seatUsage = "usage: birdie seat list | add SEAT... | rm SEAT | claim SEAT --as AGENT --session ID | free SEAT"

// seatCmd lists seats or frees a stuck one.
func seatCmd(ctx context.Context, b *bus.Bus, w io.Writer, args []string) error {
	if len(args) == 0 {
		return errors.New(seatUsage)
	}
	switch args[0] {
	case "list":
		seats, err := b.Seats(ctx)
		if err != nil {
			return err
		}
		return printSeats(w, seats, time.Now())
	case "add":
		if len(args) < 2 {
			return errors.New("usage: birdie seat add SEAT...")
		}
		for _, name := range args[1:] {
			added, err := b.AddSeat(ctx, name)
			if err != nil {
				return err
			}
			if added {
				fmt.Fprintf(w, "%s: added; messages to it wait until a session claims it\n", name)
			} else {
				fmt.Fprintf(w, "%s: already a seat\n", name)
			}
		}
		return nil
	case "rm":
		if len(args) != 2 {
			return errors.New("usage: birdie seat rm SEAT")
		}
		if err := b.RemoveSeat(ctx, args[1]); err != nil {
			return err
		}
		fmt.Fprintf(w, "%s: removed\n", args[1])
		return nil
	case "free":
		if len(args) != 2 {
			return errors.New("usage: birdie seat free SEAT")
		}
		ok, err := b.FreeSeat(ctx, args[1])
		if err != nil {
			return err
		}
		if !ok {
			fmt.Fprintf(w, "%s: nobody holds it\n", args[1])
			return nil
		}
		fmt.Fprintf(w, "%s: freed; messages to it wait until a session claims it\n", args[1])
		return nil
	}
	return fmt.Errorf("unknown seat subcommand %q (%s)", args[0], seatUsage)
}

// seatClaim claims a seat for a session through the daemon, so a session
// waiting for messages hears about the ones that move to it.
func seatClaim(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("seat claim", flag.ContinueOnError)
	session := fs.String("session", "", "id or name of the session that takes the seat")
	c, _, pos, err := agentClient(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 || *session == "" {
		return errors.New("usage: birdie seat claim SEAT --as AGENT --session ID")
	}
	c.SetSession(*session)
	st, err := c.ClaimSeat(ctx, pos[0])
	if err != nil {
		return err
	}
	fmt.Printf("%s: held by %s/%s\n", st.Name, st.Agent, st.Session)
	return nil
}

// printSeats lists seats with who holds each and how many messages wait.
func printSeats(w io.Writer, seats []bus.Seat, now time.Time) error {
	if len(seats) == 0 {
		_, err := fmt.Fprintln(w, "No seats yet. A session takes one with the claim_seat tool.")
		return err
	}
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "SEAT\tHOLDER\tSTATE\tWAITING\tSINCE")
	for _, st := range seats {
		holder, state := "-", "free"
		if st.Session != "" {
			holder = st.Agent + "/" + st.Session
			if st.SessionName != "" && st.SessionName != st.Session {
				holder += " (" + st.SessionName + ")"
			}
			state = "held"
			if !st.Held {
				state = "holder stopped"
			}
		}
		since := "-"
		if !st.ClaimedAt.IsZero() {
			since = ago(now, st.ClaimedAt)
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%s\n", st.Name, holder, state, st.Waiting, since)
	}
	return tw.Flush()
}
