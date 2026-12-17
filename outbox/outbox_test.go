package outbox

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func ev(id string) Event { return Event{ID: id, Type: "payment.captured", CreatedAt: t0} }

func TestDeliversQueuedEvents(t *testing.T) {
	o := New(DefaultPolicy, 1)
	o.Add(ev("e1"))
	o.Add(ev("e2"))
	r := NewReceiver()
	if n := o.Dispatch(t0, r.Handle); n != 2 {
		t.Fatalf("delivered %d, want 2", n)
	}
	if s := o.Stats(); s.Queued != 0 || s.Delivered != 2 || s.Retries != 0 {
		t.Fatalf("stats = %+v", s)
	}
}

func TestFailedEventIsRetriedLaterNotNow(t *testing.T) {
	o := New(Policy{BaseDelay: time.Minute, MaxDelay: time.Hour, MaxAttempts: 5}, 1)
	o.Add(ev("e1"))
	fail := func(Event) error { return errors.New("503") }
	o.Dispatch(t0, fail)
	if o.Dispatch(t0, fail) != 0 || o.Stats().Attempts != 1 {
		t.Fatal("event retried before its backoff elapsed")
	}
	due, ok := o.NextDue()
	if !ok || !due.After(t0) || due.After(t0.Add(time.Minute)) {
		t.Fatalf("first retry due at %v, want within (t0, t0+1m]", due)
	}
	if o.Dispatch(due, NewReceiver().Handle) != 1 {
		t.Fatal("event not delivered once due")
	}
	if s := o.Stats(); s.Retries != 1 || s.Delivered != 1 || s.Attempts != 2 {
		t.Fatalf("stats = %+v", s)
	}
}

func TestDeadLetterAfterMaxAttempts(t *testing.T) {
	o := New(Policy{BaseDelay: time.Second, MaxDelay: time.Minute, MaxAttempts: 3}, 1)
	o.Add(ev("e1"))
	now := t0
	for i := 0; i < 10; i++ {
		o.Dispatch(now, func(Event) error { return errors.New("down") })
		now = now.Add(time.Hour)
	}
	s := o.Stats()
	if s.DeadLetter != 1 || s.Attempts != 3 || s.Queued != 0 {
		t.Fatalf("stats = %+v", s)
	}
	if d := o.DeadLetters(); len(d) != 1 || d[0].ID != "e1" {
		t.Fatalf("dead letters = %v", d)
	}
}

func TestBackoffGrowsAndIsCapped(t *testing.T) {
	p := Policy{BaseDelay: time.Second, MaxDelay: 10 * time.Second, MaxAttempts: 100}
	o := New(p, 7)
	for n := 1; n <= 80; n++ {
		ceiling := p.MaxDelay
		if n < 5 {
			ceiling = p.BaseDelay << (n - 1)
		}
		for i := 0; i < 50; i++ {
			d := o.Backoff(n)
			if d <= 0 || d > ceiling {
				t.Fatalf("Backoff(%d) = %v, want in (0, %v]", n, d, ceiling)
			}
		}
	}
}

func TestBackoffIsReproducibleBySeed(t *testing.T) {
	a, b := New(DefaultPolicy, 42), New(DefaultPolicy, 42)
	for n := 1; n < 10; n++ {
		if a.Backoff(n) != b.Backoff(n) {
			t.Fatal("same seed gave different jitter")
		}
	}
}

// The receiver acknowledges but the ack is lost, so the event is sent again.
// It must still be processed exactly once.
func TestLostAckProcessesOnce(t *testing.T) {
	o := New(Policy{BaseDelay: time.Second, MaxDelay: time.Second, MaxAttempts: 5}, 1)
	r := NewReceiver()
	for i := 0; i < 20; i++ {
		o.Add(ev(fmt.Sprintf("e%d", i)))
	}
	calls := 0
	lossy := func(e Event) error {
		calls++
		err := r.Handle(e)
		if errors.Is(err, ErrDuplicate) {
			return nil // already have it: acknowledge
		}
		if calls%3 == 0 {
			return errors.New("ack lost") // processed, but the sender never hears
		}
		return err
	}
	now := t0
	for i := 0; i < 20; i++ {
		o.Dispatch(now, lossy)
		now = now.Add(2 * time.Second)
	}
	if got := len(r.Processed()); got != 20 {
		t.Fatalf("processed %d events, want 20", got)
	}
	if r.Duplicates() == 0 {
		t.Fatal("expected some duplicate deliveries to be ignored")
	}
	if s := o.Stats(); s.Delivered != 20 || s.Queued != 0 {
		t.Fatalf("stats = %+v", s)
	}
}
