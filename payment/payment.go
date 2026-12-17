// Package payment is the payment engine: a state machine for authorize,
// capture, refund and void, with idempotency keys so a retried request never
// moves money twice.
//
// Each operation commits its ledger transaction, its outbox event and its
// idempotency record in one critical section, the in-memory equivalent of a
// single database transaction.
package payment

import (
	"errors"
	"fmt"
	"regexp"
	"sync"
	"time"

	"github.com/muin-s/paylane/ledger"
	"github.com/muin-s/paylane/outbox"
)

// Status is where a payment is in its life cycle.
type Status string

const (
	Authorized        Status = "authorized"
	Captured          Status = "captured"
	PartiallyRefunded Status = "partially_refunded"
	Refunded          Status = "refunded"
	Voided            Status = "voided"
)

// Payment is a snapshot of one payment.
type Payment struct {
	ID       string    `json:"id"`
	Merchant string    `json:"merchant"`
	Currency string    `json:"currency"`
	Amount   int64     `json:"amount"`   // authorized amount, in minor units
	Captured int64     `json:"captured"` // amount actually charged
	Refunded int64     `json:"refunded"`
	Fee      int64     `json:"fee"`
	Status   Status    `json:"status"`
	Created  time.Time `json:"created"`
}

// Result is what an operation returns. Replayed is true when the result came
// from an earlier request with the same idempotency key.
type Result struct {
	Payment  Payment `json:"payment"`
	Replayed bool    `json:"replayed"`
}

// Errors returned by the engine.
var (
	ErrInvalid          = errors.New("payment: invalid request")
	ErrNotFound         = errors.New("payment: not found")
	ErrBadState         = errors.New("payment: not allowed in current state")
	ErrExceeds          = errors.New("payment: amount exceeds what is available")
	ErrKeyReused        = errors.New("payment: idempotency key reused with different parameters")
	ErrMissingKey       = errors.New("payment: idempotency key required")
	ErrCurrencyMismatch = errors.New("payment: currency mismatch")
)

// MaxAmount bounds a single payment so fee arithmetic can never overflow.
const MaxAmount int64 = 1_000_000_000_000

var currencyRE = regexp.MustCompile(`^[A-Z]{3}$`)

// Ledger account names.
const (
	AccountReceivable ledger.AccountID = "processor:receivable"
	AccountFees       ledger.AccountID = "revenue:fees"
)

// MerchantAccount is the ledger account holding what a merchant is owed.
func MerchantAccount(m string) ledger.AccountID { return ledger.AccountID("merchant:" + m) }

type idemRecord struct {
	fingerprint string
	payment     Payment
	err         error
}

// Engine processes payments. It is safe for concurrent use.
type Engine struct {
	mu       sync.Mutex
	ledger   *ledger.Ledger
	outbox   *outbox.Outbox
	payments map[string]*Payment
	order    []string
	idem     map[string]idemRecord
	feeBPS   int64
	now      func() time.Time
	seq      int
}

// Config configures an engine.
type Config struct {
	FeeBPS int64            // processing fee in basis points, e.g. 200 = 2%
	Now    func() time.Time // clock, so tests and simulations are reproducible
}

// NewEngine returns an engine writing to the given ledger and outbox.
func NewEngine(l *ledger.Ledger, o *outbox.Outbox, c Config) *Engine {
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.FeeBPS < 0 || c.FeeBPS > 10_000 {
		panic(fmt.Sprintf("payment: FeeBPS %d out of range [0, 10000]", c.FeeBPS))
	}
	return &Engine{
		ledger:   l,
		outbox:   o,
		payments: make(map[string]*Payment),
		idem:     make(map[string]idemRecord),
		feeBPS:   c.FeeBPS,
		now:      c.Now,
	}
}

// Fee returns the fee for a captured amount, rounded half up.
func (e *Engine) Fee(amount int64) int64 {
	return (amount*e.feeBPS + 5_000) / 10_000
}

// Authorize places a hold for amount. Nothing moves in the ledger yet.
func (e *Engine) Authorize(key, merchant, currency string, amount int64) (Result, error) {
	fp := fmt.Sprintf("authorize|%s|%d", currency, amount)
	return e.idempotent(merchant, key, fp, func() (*Payment, error) {
		if merchant == "" || !currencyRE.MatchString(currency) || amount <= 0 || amount > MaxAmount {
			return nil, fmt.Errorf("%w: need a merchant, a 3-letter currency and 0 < amount <= %d", ErrInvalid, MaxAmount)
		}
		e.seq++
		p := &Payment{
			ID: fmt.Sprintf("pay_%06d", e.seq), Merchant: merchant, Currency: currency,
			Amount: amount, Status: Authorized, Created: e.now(),
		}
		e.payments[p.ID] = p
		e.order = append(e.order, p.ID)
		e.emit("payment.authorized", p.ID, amount)
		return p, nil
	})
}

// Capture charges up to the authorized amount. A payment is captured once;
// capturing less than authorized releases the rest.
func (e *Engine) Capture(key, merchant, id string, amount int64) (Result, error) {
	fp := fmt.Sprintf("capture|%s|%d", id, amount)
	return e.idempotent(merchant, key, fp, func() (*Payment, error) {
		p, err := e.find(merchant, id)
		if err != nil {
			return nil, err
		}
		if p.Status != Authorized {
			return p, fmt.Errorf("%w: cannot capture a %s payment", ErrBadState, p.Status)
		}
		if amount <= 0 {
			return p, fmt.Errorf("%w: capture amount must be positive", ErrInvalid)
		}
		if amount > p.Amount {
			return p, fmt.Errorf("%w: capture %d > authorized %d", ErrExceeds, amount, p.Amount)
		}
		fee := e.Fee(amount)
		entries := []ledger.Entry{
			{Account: AccountReceivable, Amount: amount},
			{Account: MerchantAccount(merchant), Amount: -(amount - fee)},
		}
		if fee > 0 {
			entries = append(entries, ledger.Entry{Account: AccountFees, Amount: -fee})
		}
		if err := e.post("capture "+p.ID, entries); err != nil {
			return p, err
		}
		p.Captured, p.Fee, p.Status = amount, fee, Captured
		e.emit("payment.captured", p.ID, amount)
		return p, nil
	})
}

// Refund returns part or all of the captured amount. The fee is not
// returned, as with most processors.
func (e *Engine) Refund(key, merchant, id string, amount int64) (Result, error) {
	fp := fmt.Sprintf("refund|%s|%d", id, amount)
	return e.idempotent(merchant, key, fp, func() (*Payment, error) {
		p, err := e.find(merchant, id)
		if err != nil {
			return nil, err
		}
		if p.Status != Captured && p.Status != PartiallyRefunded {
			return p, fmt.Errorf("%w: cannot refund a %s payment", ErrBadState, p.Status)
		}
		if amount <= 0 {
			return p, fmt.Errorf("%w: refund amount must be positive", ErrInvalid)
		}
		if left := p.Captured - p.Refunded; amount > left {
			return p, fmt.Errorf("%w: refund %d > refundable %d", ErrExceeds, amount, left)
		}
		entries := []ledger.Entry{
			{Account: AccountReceivable, Amount: -amount},
			{Account: MerchantAccount(merchant), Amount: amount},
		}
		if err := e.post("refund "+p.ID, entries); err != nil {
			return p, err
		}
		p.Refunded += amount
		p.Status = PartiallyRefunded
		if p.Refunded == p.Captured {
			p.Status = Refunded
		}
		e.emit("payment.refunded", p.ID, amount)
		return p, nil
	})
}

// Void cancels an authorization that was never captured.
func (e *Engine) Void(key, merchant, id string) (Result, error) {
	fp := "void|" + id
	return e.idempotent(merchant, key, fp, func() (*Payment, error) {
		p, err := e.find(merchant, id)
		if err != nil {
			return nil, err
		}
		if p.Status != Authorized {
			return p, fmt.Errorf("%w: cannot void a %s payment", ErrBadState, p.Status)
		}
		p.Status = Voided
		e.emit("payment.voided", p.ID, 0)
		return p, nil
	})
}

// Get returns a payment owned by merchant.
func (e *Engine) Get(merchant, id string) (Payment, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	p, err := e.find(merchant, id)
	if err != nil {
		return Payment{}, err
	}
	return *p, nil
}

// Payments returns every payment, in creation order.
func (e *Engine) Payments() []Payment {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]Payment, 0, len(e.order))
	for _, id := range e.order {
		out = append(out, *e.payments[id])
	}
	return out
}

// idempotent runs op once per (merchant, key). A repeat with the same
// parameters returns the stored outcome, success or failure, without running
// op again. A repeat with different parameters is rejected.
func (e *Engine) idempotent(merchant, key, fingerprint string, op func() (*Payment, error)) (Result, error) {
	if key == "" || len(key) > 255 {
		return Result{}, ErrMissingKey
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	scoped := merchant + "\x00" + key
	if rec, ok := e.idem[scoped]; ok {
		if rec.fingerprint != fingerprint {
			return Result{}, ErrKeyReused
		}
		return Result{Payment: rec.payment, Replayed: true}, rec.err
	}
	p, err := op()
	var snap Payment
	if p != nil {
		snap = *p
	}
	// Errors about a payment that does not exist are not stored, so the
	// same key can be used once the caller fixes the request.
	if !errors.Is(err, ErrNotFound) {
		e.idem[scoped] = idemRecord{fingerprint: fingerprint, payment: snap, err: err}
	}
	return Result{Payment: snap}, err
}

// find must be called with e.mu held. Payments of other merchants are
// reported as not found so IDs cannot be probed across merchants.
func (e *Engine) find(merchant, id string) (*Payment, error) {
	p, ok := e.payments[id]
	if !ok || p.Merchant != merchant {
		return nil, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	return p, nil
}

// post must be called with e.mu held.
func (e *Engine) post(memo string, entries []ledger.Entry) error {
	e.seq++
	return e.ledger.Post(ledger.Txn{ID: fmt.Sprintf("txn_%06d", e.seq), Memo: memo, Entries: entries})
}

// emit must be called with e.mu held.
func (e *Engine) emit(kind, paymentID string, amount int64) {
	e.seq++
	e.outbox.Add(outbox.Event{
		ID: fmt.Sprintf("evt_%06d", e.seq), Type: kind, PaymentID: paymentID,
		Amount: amount, CreatedAt: e.now(),
	})
}
