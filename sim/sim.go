// Package sim runs a deterministic simulation of merchants making payment
// requests over an unreliable network, and checks that money and events stay
// correct.
//
// The same seed always gives the same run, so any failure can be replayed
// exactly. Faults injected:
//   - lost responses: the server applies a request but the client never hears
//     back, so it retries with the same idempotency key;
//   - webhook failures: the merchant endpoint errors, or is down for a while;
//   - lost acks: the merchant processes a webhook but the ack never arrives,
//     so the event is delivered again.
package sim

import (
	"errors"
	"fmt"
	"math/rand"
	"time"

	"github.com/muin-s/paylane/ledger"
	"github.com/muin-s/paylane/outbox"
	"github.com/muin-s/paylane/payment"
)

// Config describes one simulation run.
type Config struct {
	Seed            int64   `json:"seed"`
	Merchants       int     `json:"merchants"`          // 1..50
	Operations      int     `json:"operations"`         // 1..20000 logical client operations
	LostResponse    float64 `json:"lost_response"`      // chance a response is lost, 0..0.9
	WebhookFailure  float64 `json:"webhook_failure"`    // chance a delivery errors, 0..1
	LostAck         float64 `json:"lost_ack"`           // chance a processed webhook's ack is lost, 0..0.9
	OutageMinutes   int     `json:"outage_minutes"`     // receiver fully down for this long, 0..1440
	FeeBPS          int64   `json:"fee_bps"`            // 0..1000
	MaxClientRetry  int     `json:"max_client_retries"` // 1..10
	TimelineEntries int     `json:"timeline_entries"`   // how many log lines to keep, 0..1000
}

// Defaults is a run that exercises every fault.
var Defaults = Config{
	Seed: 1, Merchants: 3, Operations: 400, LostResponse: 0.2, WebhookFailure: 0.15,
	LostAck: 0.1, OutageMinutes: 20, FeeBPS: 200, MaxClientRetry: 5, TimelineEntries: 200,
}

// Normalize clamps every field into its allowed range, so input from a web
// page can never make the simulation misbehave.
func (c Config) Normalize() Config {
	c.Merchants = clampInt(c.Merchants, 1, 50)
	c.Operations = clampInt(c.Operations, 1, 20000)
	c.LostResponse = clampF(c.LostResponse, 0, 0.9)
	c.WebhookFailure = clampF(c.WebhookFailure, 0, 1)
	c.LostAck = clampF(c.LostAck, 0, 0.9)
	c.OutageMinutes = clampInt(c.OutageMinutes, 0, 1440)
	c.FeeBPS = int64(clampInt(int(c.FeeBPS), 0, 1000))
	c.MaxClientRetry = clampInt(c.MaxClientRetry, 1, 10)
	c.TimelineEntries = clampInt(c.TimelineEntries, 0, 1000)
	return c
}

// Report is the outcome of a run.
type Report struct {
	Config Config `json:"config"`

	Operations    int `json:"operations"`     // logical operations attempted
	Requests      int `json:"requests"`       // HTTP-style requests sent, retries included
	LostResponses int `json:"lost_responses"` // responses the client never saw
	Replays       int `json:"replays"`        // retries answered from the idempotency store
	GaveUp        int `json:"gave_up"`        // operations whose outcome the client never learned
	Rejected      int `json:"rejected"`       // business rule rejections (e.g. over-refund)

	Statuses map[payment.Status]int `json:"statuses"`
	Balances []ledger.Entry         `json:"balances"`
	Volume   int64                  `json:"volume"` // total captured
	Refunds  int64                  `json:"refunds"`
	Fees     int64                  `json:"fees"`

	Webhooks          outbox.Stats `json:"webhooks"`
	EventsProcessed   int          `json:"events_processed"`
	DuplicatesIgnored int          `json:"duplicates_ignored"`

	Checks   []Check  `json:"checks"`
	Passed   bool     `json:"passed"`
	Timeline []string `json:"timeline"`
	SimTime  string   `json:"sim_time"`
}

// Check is one invariant and whether it held.
type Check struct {
	Name   string `json:"name"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail"`
}

type tracked struct {
	id       string
	merchant string
	status   payment.Status
	amount   int64
	captured int64
	refunded int64
}

type runner struct {
	cfg      Config
	rng      *rand.Rand
	now      time.Time
	start    time.Time
	engine   *payment.Engine
	ledger   *ledger.Ledger
	outbox   *outbox.Outbox
	receiver *outbox.Receiver
	rep      *Report
	// model is the client's own view, built only from responses it received
	// or, for operations it gave up on, from the server's final state.
	payments []*tracked
	keySeq   int
	expected map[ledger.AccountID]int64
}

// Run executes a simulation.
func Run(c Config) Report {
	c = c.Normalize()
	start := time.Date(2026, 1, 1, 9, 0, 0, 0, time.UTC)
	r := &runner{
		cfg: c, rng: rand.New(rand.NewSource(c.Seed)), now: start, start: start,
		ledger: ledger.New(), outbox: outbox.New(outbox.Policy{
			BaseDelay: 10 * time.Second, MaxDelay: 30 * time.Minute, MaxAttempts: 15,
		}, c.Seed), receiver: outbox.NewReceiver(),
		rep:      &Report{Config: c, Statuses: map[payment.Status]int{}},
		expected: map[ledger.AccountID]int64{},
	}
	r.engine = payment.NewEngine(r.ledger, r.outbox, payment.Config{FeeBPS: c.FeeBPS, Now: func() time.Time { return r.now }})

	for i := 0; i < c.Operations; i++ {
		r.now = r.now.Add(time.Duration(1+r.rng.Intn(5)) * time.Second)
		r.step()
		if i%10 == 0 {
			r.dispatch()
		}
	}
	r.drain()
	r.finish()
	return *r.rep
}

func (r *runner) logf(format string, a ...any) {
	if len(r.rep.Timeline) >= r.cfg.TimelineEntries {
		return
	}
	offset := r.now.Sub(r.start).Round(time.Second)
	r.rep.Timeline = append(r.rep.Timeline, fmt.Sprintf("+%s  %s", offset, fmt.Sprintf(format, a...)))
}

// step picks and performs one logical client operation.
func (r *runner) step() {
	r.rep.Operations++
	var open, captured []*tracked
	for _, p := range r.payments {
		switch p.status {
		case payment.Authorized:
			open = append(open, p)
		case payment.Captured, payment.PartiallyRefunded:
			captured = append(captured, p)
		}
	}
	roll := r.rng.Intn(100)
	switch {
	case roll < 40 || (len(open) == 0 && len(captured) == 0):
		r.authorize()
	case roll < 75 && len(open) > 0:
		r.capture(open[r.rng.Intn(len(open))])
	case roll < 85 && len(open) > 0:
		r.void(open[r.rng.Intn(len(open))])
	case len(captured) > 0:
		r.refund(captured[r.rng.Intn(len(captured))])
	default:
		r.authorize()
	}
}

// send performs a request with retries, losing responses at random.
// It returns the response the client finally saw, or ok=false if every
// attempt's response was lost.
func (r *runner) send(desc string, do func() (payment.Result, error)) (payment.Result, error, bool) {
	for attempt := 1; attempt <= r.cfg.MaxClientRetry; attempt++ {
		r.rep.Requests++
		res, err := do()
		if res.Replayed {
			r.rep.Replays++
		}
		if r.rng.Float64() < r.cfg.LostResponse {
			r.rep.LostResponses++
			r.logf("%s: response lost (attempt %d), retrying with same key", desc, attempt)
			r.now = r.now.Add(time.Duration(attempt) * 2 * time.Second)
			continue
		}
		if res.Replayed {
			r.logf("%s: retry answered from idempotency store, no double charge", desc)
		}
		return res, err, true
	}
	r.rep.GaveUp++
	r.logf("%s: gave up after %d attempts, will reconcile", desc, r.cfg.MaxClientRetry)
	return payment.Result{}, nil, false
}

func (r *runner) key() string {
	r.keySeq++
	return fmt.Sprintf("idem_%06d", r.keySeq)
}

func (r *runner) merchant() string {
	return fmt.Sprintf("m%02d", 1+r.rng.Intn(r.cfg.Merchants))
}

func (r *runner) authorize() {
	m, k := r.merchant(), r.key()
	amount := int64(100 * (1 + r.rng.Intn(5000))) // ₹1 to ₹5000 in paise
	res, err, ok := r.send(fmt.Sprintf("authorize %s %d", m, amount), func() (payment.Result, error) {
		return r.engine.Authorize(k, m, "INR", amount)
	})
	if !ok {
		// The client does not know the payment ID. Reconcile by asking the
		// engine with the same key, as a real client would on restart.
		res, err = r.engine.Authorize(k, m, "INR", amount)
	}
	if err != nil {
		r.reject(err)
		return
	}
	r.payments = append(r.payments, &tracked{id: res.Payment.ID, merchant: m, status: payment.Authorized, amount: amount})
}

func (r *runner) capture(p *tracked) {
	k := r.key()
	amount := p.amount
	if r.rng.Intn(4) == 0 {
		amount = p.amount / 2
		if amount == 0 {
			amount = p.amount
		}
	}
	res, err, ok := r.send(fmt.Sprintf("capture %s %d", p.id, amount), func() (payment.Result, error) {
		return r.engine.Capture(k, p.merchant, p.id, amount)
	})
	if !ok {
		res, err = r.engine.Capture(k, p.merchant, p.id, amount)
	}
	if err != nil {
		r.reject(err)
		return
	}
	// The client computes the fee itself, independently of the engine.
	fee := (amount*r.cfg.FeeBPS + 5_000) / 10_000
	if res.Payment.Fee != fee {
		r.logf("fee mismatch on %s: engine %d, expected %d", p.id, res.Payment.Fee, fee)
	}
	p.status, p.captured = payment.Captured, amount
	r.expected[payment.AccountReceivable] += amount
	r.expected[payment.MerchantAccount(p.merchant)] -= amount - fee
	r.expected[payment.AccountFees] -= fee
}

func (r *runner) refund(p *tracked) {
	k := r.key()
	left := p.captured - p.refunded
	amount := left
	if r.rng.Intn(3) == 0 {
		amount = left/2 + 1
	}
	if r.rng.Intn(20) == 0 {
		amount = left + 1 // deliberately too much: must be rejected
	}
	res, err, ok := r.send(fmt.Sprintf("refund %s %d", p.id, amount), func() (payment.Result, error) {
		return r.engine.Refund(k, p.merchant, p.id, amount)
	})
	if !ok {
		res, err = r.engine.Refund(k, p.merchant, p.id, amount)
	}
	if err != nil {
		r.reject(err)
		return
	}
	p.refunded += amount
	p.status = res.Payment.Status
	r.expected[payment.AccountReceivable] -= amount
	r.expected[payment.MerchantAccount(p.merchant)] += amount
}

func (r *runner) void(p *tracked) {
	k := r.key()
	_, err, ok := r.send("void "+p.id, func() (payment.Result, error) {
		return r.engine.Void(k, p.merchant, p.id)
	})
	if !ok {
		_, err = r.engine.Void(k, p.merchant, p.id)
	}
	if err != nil {
		r.reject(err)
		return
	}
	p.status = payment.Voided
}

func (r *runner) reject(err error) {
	r.rep.Rejected++
	r.logf("rejected: %v", err)
}

// deliver is the merchant's webhook endpoint as seen over the network.
func (r *runner) deliver(e outbox.Event) error {
	outageEnd := r.start.Add(time.Duration(r.cfg.OutageMinutes) * time.Minute)
	outageStart := r.start.Add(2 * time.Minute)
	if r.cfg.OutageMinutes > 0 && !r.now.Before(outageStart) && r.now.Before(outageEnd) {
		return errors.New("receiver down")
	}
	if r.rng.Float64() < r.cfg.WebhookFailure {
		return errors.New("receiver returned 500")
	}
	if err := r.receiver.Handle(e); err != nil && !errors.Is(err, outbox.ErrDuplicate) {
		return err
	}
	if r.rng.Float64() < r.cfg.LostAck {
		return errors.New("ack lost")
	}
	return nil
}

func (r *runner) dispatch() { r.outbox.Dispatch(r.now, r.deliver) }

// drain keeps delivering after traffic stops, jumping the clock to each
// retry, until every event is delivered or dead-lettered.
func (r *runner) drain() {
	for i := 0; i < 100_000; i++ {
		next, ok := r.outbox.NextDue()
		if !ok {
			return
		}
		if next.After(r.now) {
			r.now = next
		}
		r.dispatch()
	}
}

func (r *runner) finish() {
	rep := r.rep
	payments := r.engine.Payments()
	for _, p := range payments {
		rep.Statuses[p.Status]++
		rep.Volume += p.Captured
		rep.Refunds += p.Refunded
		rep.Fees += p.Fee
	}
	rep.Balances = r.ledger.Balances()
	rep.Webhooks = r.outbox.Stats()
	processed := r.receiver.Processed()
	rep.EventsProcessed = len(processed)
	rep.DuplicatesIgnored = r.receiver.Duplicates()
	rep.SimTime = r.now.Sub(r.start).Round(time.Second).String()

	add := func(name string, ok bool, detail string) {
		rep.Checks = append(rep.Checks, Check{Name: name, OK: ok, Detail: detail})
	}
	add("Ledger balances to zero", r.ledger.Sum() == 0, fmt.Sprintf("sum of all accounts = %d", r.ledger.Sum()))
	add("Journal replays to the same balances", r.ledger.Replay(), fmt.Sprintf("%d transactions replayed", len(r.ledger.Journal())))

	mismatch := ""
	for _, b := range rep.Balances {
		if r.expected[b.Account] != b.Amount {
			mismatch = fmt.Sprintf("%s: ledger %d, client expected %d", b.Account, b.Amount, r.expected[b.Account])
			break
		}
	}
	for a, v := range r.expected {
		if v != 0 && r.ledger.Balance(a) != v && mismatch == "" {
			mismatch = fmt.Sprintf("%s: ledger %d, client expected %d", a, r.ledger.Balance(a), v)
		}
	}
	add("No double charge despite retries", mismatch == "",
		orDefault(mismatch, fmt.Sprintf("%d retries, %d answered from the idempotency store", rep.Requests-rep.Operations, rep.Replays)))

	overRefund := 0
	for _, p := range payments {
		if p.Refunded > p.Captured || p.Captured > p.Amount {
			overRefund++
		}
	}
	add("No payment refunded or captured beyond its amount", overRefund == 0, fmt.Sprintf("%d payments checked", len(payments)))

	seen := map[string]bool{}
	dup := false
	for _, e := range processed {
		if seen[e.ID] {
			dup = true
		}
		seen[e.ID] = true
	}
	add("Every webhook processed at most once", !dup,
		fmt.Sprintf("%d duplicate deliveries ignored by event ID", rep.DuplicatesIgnored))
	w := rep.Webhooks
	add("Every event delivered or dead-lettered", w.Queued == 0 && w.Delivered+w.DeadLetter == w.Total,
		fmt.Sprintf("%d events: %d delivered, %d dead-lettered", w.Total, w.Delivered, w.DeadLetter))
	missing := 0
	for _, e := range r.outbox.Delivered() {
		if !seen[e.ID] {
			missing++
		}
	}
	add("Every acknowledged event was really processed", missing == 0,
		fmt.Sprintf("%d acknowledged events checked against the receiver", w.Delivered))

	rep.Passed = true
	for _, c := range rep.Checks {
		rep.Passed = rep.Passed && c.OK
	}
}

func orDefault(s, d string) string {
	if s != "" {
		return s
	}
	return d
}

func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func clampF(v, lo, hi float64) float64 {
	if v != v || v < lo { // v != v catches NaN
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}
