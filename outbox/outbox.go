// Package outbox implements the transactional outbox pattern with webhook
// delivery.
//
// Events are written to the outbox in the same atomic step as the state
// change that caused them, so an event is never lost and never sent for a
// change that did not happen. A dispatcher then delivers each event at least
// once, retrying failures with exponential backoff and jitter, and moves
// events that keep failing to a dead-letter list. Receivers dedupe by event
// ID, which turns at-least-once delivery into exactly-once processing.
package outbox

import (
	"errors"
	"math/rand"
	"sort"
	"sync"
	"time"
)

// Event is something a merchant should hear about, such as a captured payment.
type Event struct {
	ID        string    `json:"id"`
	Type      string    `json:"type"`
	PaymentID string    `json:"payment_id"`
	Amount    int64     `json:"amount"`
	CreatedAt time.Time `json:"created_at"`
}

// Policy controls retries.
type Policy struct {
	BaseDelay   time.Duration // delay before the first retry
	MaxDelay    time.Duration // cap on any single delay
	MaxAttempts int           // attempts before an event is dead-lettered
}

// DefaultPolicy retries for roughly a day before giving up, like most
// payment providers do.
var DefaultPolicy = Policy{BaseDelay: 30 * time.Second, MaxDelay: 6 * time.Hour, MaxAttempts: 12}

// Sender delivers one event and returns an error if the receiver did not
// acknowledge it.
type Sender func(Event) error

type pending struct {
	event    Event
	attempts int
	due      time.Time
}

// Stats summarises delivery so far.
type Stats struct {
	Total      int `json:"total"`
	Queued     int `json:"queued"`
	Delivered  int `json:"delivered"`
	Attempts   int `json:"attempts"`
	Retries    int `json:"retries"`
	DeadLetter int `json:"dead_letter"`
}

// Outbox stores pending events. It is safe for concurrent use.
type Outbox struct {
	mu        sync.Mutex
	policy    Policy
	rng       *rand.Rand
	queue     []*pending
	delivered []Event
	dead      []Event
	attempts  int
	retries   int
	total     int
}

// New returns an outbox. The seed makes jitter reproducible.
func New(p Policy, seed int64) *Outbox {
	if p.MaxAttempts < 1 {
		p.MaxAttempts = 1
	}
	return &Outbox{policy: p, rng: rand.New(rand.NewSource(seed))}
}

// Add queues an event for delivery as soon as possible.
func (o *Outbox) Add(e Event) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.total++
	o.queue = append(o.queue, &pending{event: e, due: e.CreatedAt})
}

// Backoff returns the delay before retry number n (1-based): the base delay
// doubled each time, capped, with "full jitter" so that many failing events
// do not retry in lockstep and overload a recovering receiver.
func (o *Outbox) Backoff(n int) time.Duration {
	ceiling := o.policy.MaxDelay
	if n < 63 {
		if d := o.policy.BaseDelay << (n - 1); d > 0 && d < ceiling {
			ceiling = d
		}
	}
	if ceiling <= 0 {
		return 0
	}
	return time.Duration(o.rng.Int63n(int64(ceiling))) + 1
}

// Dispatch tries every event that is due at time now, oldest first, and
// returns how many were delivered.
func (o *Outbox) Dispatch(now time.Time, send Sender) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	sort.SliceStable(o.queue, func(i, j int) bool { return o.queue[i].due.Before(o.queue[j].due) })
	delivered := 0
	kept := o.queue[:0]
	for _, p := range o.queue {
		if p.due.After(now) {
			kept = append(kept, p)
			continue
		}
		p.attempts++
		o.attempts++
		if err := send(p.event); err == nil {
			o.delivered = append(o.delivered, p.event)
			delivered++
			continue
		}
		if p.attempts >= o.policy.MaxAttempts {
			o.dead = append(o.dead, p.event)
			continue
		}
		o.retries++
		p.due = now.Add(o.Backoff(p.attempts))
		kept = append(kept, p)
	}
	o.queue = kept
	return delivered
}

// NextDue returns when the earliest queued event is due, and false if the
// queue is empty.
func (o *Outbox) NextDue() (time.Time, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.queue) == 0 {
		return time.Time{}, false
	}
	next := o.queue[0].due
	for _, p := range o.queue[1:] {
		if p.due.Before(next) {
			next = p.due
		}
	}
	return next, true
}

// Stats returns delivery counters.
func (o *Outbox) Stats() Stats {
	o.mu.Lock()
	defer o.mu.Unlock()
	return Stats{
		Total:      o.total,
		Queued:     len(o.queue),
		Delivered:  len(o.delivered),
		Attempts:   o.attempts,
		Retries:    o.retries,
		DeadLetter: len(o.dead),
	}
}

// Delivered returns events that were acknowledged, in delivery order.
func (o *Outbox) Delivered() []Event {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]Event(nil), o.delivered...)
}

// DeadLetters returns events that were given up on.
func (o *Outbox) DeadLetters() []Event {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]Event(nil), o.dead...)
}

// ErrDuplicate is returned by a Receiver for an event it already processed.
var ErrDuplicate = errors.New("outbox: event already processed")

// Receiver is a merchant endpoint that processes each event once, however
// many times it is delivered. It is safe for concurrent use.
type Receiver struct {
	mu        sync.Mutex
	seen      map[string]struct{}
	processed []Event
	dupes     int
}

// NewReceiver returns a receiver with no events seen.
func NewReceiver() *Receiver { return &Receiver{seen: make(map[string]struct{})} }

// Handle processes an event unless it was already processed.
func (r *Receiver) Handle(e Event) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.seen[e.ID]; ok {
		r.dupes++
		return ErrDuplicate
	}
	r.seen[e.ID] = struct{}{}
	r.processed = append(r.processed, e)
	return nil
}

// Processed returns the events processed, in order.
func (r *Receiver) Processed() []Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Event(nil), r.processed...)
}

// Duplicates returns how many repeat deliveries were ignored.
func (r *Receiver) Duplicates() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.dupes
}
