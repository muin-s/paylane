package payment

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/muin-s/paylane/ledger"
	"github.com/muin-s/paylane/outbox"
)

func newEngine(t *testing.T, feeBPS int64) (*Engine, *ledger.Ledger, *outbox.Outbox) {
	t.Helper()
	l := ledger.New()
	o := outbox.New(outbox.DefaultPolicy, 1)
	clock := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	return NewEngine(l, o, Config{FeeBPS: feeBPS, Now: func() time.Time { return clock }}), l, o
}

func mustAuth(t *testing.T, e *Engine, key string, amount int64) Payment {
	t.Helper()
	r, err := e.Authorize(key, "acme", "INR", amount)
	if err != nil {
		t.Fatal(err)
	}
	return r.Payment
}

func checkLedger(t *testing.T, l *ledger.Ledger) {
	t.Helper()
	if l.Sum() != 0 {
		t.Fatalf("ledger sum = %d, want 0", l.Sum())
	}
	if !l.Replay() {
		t.Fatal("ledger replay does not match balances")
	}
}

func TestHappyPath(t *testing.T) {
	e, l, o := newEngine(t, 200) // 2%
	p := mustAuth(t, e, "k1", 10_000)
	if p.Status != Authorized || l.Balance(AccountReceivable) != 0 {
		t.Fatalf("after authorize: %+v, receivable %d", p, l.Balance(AccountReceivable))
	}
	r, err := e.Capture("k2", "acme", p.ID, 10_000)
	if err != nil {
		t.Fatal(err)
	}
	if r.Payment.Status != Captured || r.Payment.Fee != 200 {
		t.Fatalf("after capture: %+v", r.Payment)
	}
	if got := l.Balance(MerchantAccount("acme")); got != -9_800 {
		t.Errorf("merchant balance = %d, want -9800", got)
	}
	if got := l.Balance(AccountFees); got != -200 {
		t.Errorf("fees = %d, want -200", got)
	}
	r, err = e.Refund("k3", "acme", p.ID, 4_000)
	if err != nil || r.Payment.Status != PartiallyRefunded {
		t.Fatalf("partial refund: %+v %v", r.Payment, err)
	}
	r, err = e.Refund("k4", "acme", p.ID, 6_000)
	if err != nil || r.Payment.Status != Refunded || r.Payment.Refunded != 10_000 {
		t.Fatalf("full refund: %+v %v", r.Payment, err)
	}
	// After a full refund the merchant has paid the fee and nothing else.
	if got := l.Balance(MerchantAccount("acme")); got != 200 {
		t.Errorf("merchant balance = %d, want 200 (the kept fee)", got)
	}
	checkLedger(t, l)
	if s := o.Stats(); s.Queued != 4 {
		t.Errorf("events queued = %d, want 4 (authorized, captured, refunded x2)", s.Queued)
	}
}

func TestPartialCaptureReleasesTheRest(t *testing.T) {
	e, l, _ := newEngine(t, 0)
	p := mustAuth(t, e, "k1", 5_000)
	r, err := e.Capture("k2", "acme", p.ID, 3_000)
	if err != nil || r.Payment.Captured != 3_000 {
		t.Fatal(r, err)
	}
	if _, err := e.Capture("k3", "acme", p.ID, 2_000); !errors.Is(err, ErrBadState) {
		t.Fatalf("second capture: got %v, want ErrBadState", err)
	}
	if _, err := e.Refund("k4", "acme", p.ID, 3_001); !errors.Is(err, ErrExceeds) {
		t.Fatalf("refund above captured: got %v, want ErrExceeds", err)
	}
	if l.Balance(AccountFees) != 0 {
		t.Fatal("zero fee rate still posted a fee")
	}
	checkLedger(t, l)
}

func TestStateMachineRejectsInvalidTransitions(t *testing.T) {
	e, l, _ := newEngine(t, 100)
	p := mustAuth(t, e, "a", 1_000)
	cases := []struct {
		name string
		do   func() error
		want error
	}{
		{"refund before capture", func() error { _, err := e.Refund("r1", "acme", p.ID, 10); return err }, ErrBadState},
		{"capture zero", func() error { _, err := e.Capture("c0", "acme", p.ID, 0); return err }, ErrInvalid},
		{"capture negative", func() error { _, err := e.Capture("c-", "acme", p.ID, -5); return err }, ErrInvalid},
		{"capture over auth", func() error { _, err := e.Capture("c+", "acme", p.ID, 1_001); return err }, ErrExceeds},
		{"void", func() error { _, err := e.Void("v1", "acme", p.ID); return err }, nil},
		{"capture after void", func() error { _, err := e.Capture("c1", "acme", p.ID, 10); return err }, ErrBadState},
		{"void twice", func() error { _, err := e.Void("v2", "acme", p.ID); return err }, ErrBadState},
		{"refund after void", func() error { _, err := e.Refund("r2", "acme", p.ID, 10); return err }, ErrBadState},
		{"unknown payment", func() error { _, err := e.Capture("c2", "acme", "pay_nope", 10); return err }, ErrNotFound},
	}
	for _, c := range cases {
		if err := c.do(); !errors.Is(err, c.want) {
			t.Errorf("%s: got %v, want %v", c.name, err, c.want)
		}
	}
	checkLedger(t, l)
	if len(l.Journal()) != 0 {
		t.Fatal("rejected operations moved money")
	}
}

func TestAuthorizeValidation(t *testing.T) {
	e, _, _ := newEngine(t, 0)
	cases := []struct {
		merchant, currency string
		amount             int64
	}{
		{"", "INR", 100}, {"acme", "inr", 100}, {"acme", "RUPEE", 100},
		{"acme", "INR", 0}, {"acme", "INR", -1}, {"acme", "INR", MaxAmount + 1},
	}
	for i, c := range cases {
		if _, err := e.Authorize(fmt.Sprint("k", i), c.merchant, c.currency, c.amount); !errors.Is(err, ErrInvalid) {
			t.Errorf("%+v: got %v, want ErrInvalid", c, err)
		}
	}
	if _, err := e.Authorize("big", "acme", "INR", MaxAmount); err != nil {
		t.Fatalf("MaxAmount rejected: %v", err)
	}
}

func TestIdempotentReplayDoesNotMoveMoneyTwice(t *testing.T) {
	e, l, o := newEngine(t, 290)
	p := mustAuth(t, e, "auth-1", 1_000)
	first, err := e.Capture("cap-1", "acme", p.ID, 1_000)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		again, err := e.Capture("cap-1", "acme", p.ID, 1_000)
		if err != nil || !again.Replayed || again.Payment != first.Payment {
			t.Fatalf("replay %d: %+v %v", i, again, err)
		}
	}
	if got := len(l.Journal()); got != 1 {
		t.Fatalf("journal has %d transactions, want 1", got)
	}
	if got := o.Stats().Queued; got != 2 {
		t.Fatalf("events = %d, want 2", got)
	}
	again, err := e.Authorize("auth-1", "acme", "INR", 1_000)
	if err != nil || !again.Replayed || again.Payment.ID != p.ID {
		t.Fatalf("authorize replay made a new payment: %+v %v", again, err)
	}
	checkLedger(t, l)
}

func TestReplayReturnsTheOriginalSnapshot(t *testing.T) {
	e, _, _ := newEngine(t, 0)
	p := mustAuth(t, e, "a", 1_000)
	if _, err := e.Capture("c", "acme", p.ID, 1_000); err != nil {
		t.Fatal(err)
	}
	r, _ := e.Authorize("a", "acme", "INR", 1_000)
	if r.Payment.Status != Authorized {
		t.Fatalf("replayed authorize shows %s, want the stored authorized snapshot", r.Payment.Status)
	}
}

func TestKeyReusedWithDifferentParameters(t *testing.T) {
	e, _, _ := newEngine(t, 0)
	p := mustAuth(t, e, "a", 1_000)
	if _, err := e.Capture("c", "acme", p.ID, 500); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Capture("c", "acme", p.ID, 600); !errors.Is(err, ErrKeyReused) {
		t.Fatalf("got %v, want ErrKeyReused", err)
	}
	if _, err := e.Authorize("a", "acme", "INR", 2_000); !errors.Is(err, ErrKeyReused) {
		t.Fatalf("got %v, want ErrKeyReused", err)
	}
}

func TestFailuresAreReplayedToo(t *testing.T) {
	e, l, _ := newEngine(t, 0)
	p := mustAuth(t, e, "a", 1_000)
	_, err1 := e.Capture("c", "acme", p.ID, 5_000)
	if !errors.Is(err1, ErrExceeds) {
		t.Fatalf("got %v", err1)
	}
	// Retrying the same failed request returns the same failure.
	r, err2 := e.Capture("c", "acme", p.ID, 5_000)
	if !errors.Is(err2, ErrExceeds) || !r.Replayed {
		t.Fatalf("got %+v %v, want replayed ErrExceeds", r, err2)
	}
	if len(l.Journal()) != 0 {
		t.Fatal("failed capture moved money")
	}
}

func TestNotFoundIsNotStored(t *testing.T) {
	e, _, _ := newEngine(t, 0)
	if _, err := e.Void("v", "acme", "pay_000001"); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	p := mustAuth(t, e, "a", 100)
	if p.ID != "pay_000001" {
		t.Skipf("payment ID %s, test assumes pay_000001", p.ID)
	}
	if r, err := e.Void("v", "acme", p.ID); err != nil || r.Replayed {
		t.Fatalf("key stayed bound to the not-found error: %+v %v", r, err)
	}
}

func TestKeysAndPaymentsAreScopedPerMerchant(t *testing.T) {
	e, _, _ := newEngine(t, 0)
	a, err := e.Authorize("same-key", "acme", "INR", 100)
	if err != nil {
		t.Fatal(err)
	}
	b, err := e.Authorize("same-key", "globex", "INR", 100)
	if err != nil || b.Replayed || b.Payment.ID == a.Payment.ID {
		t.Fatalf("keys collided across merchants: %+v %v", b, err)
	}
	if _, err := e.Capture("x", "globex", a.Payment.ID, 100); !errors.Is(err, ErrNotFound) {
		t.Fatalf("globex captured acme's payment: %v", err)
	}
	if _, err := e.Get("globex", a.Payment.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("globex read acme's payment: %v", err)
	}
}

func TestMissingOrHugeKey(t *testing.T) {
	e, _, _ := newEngine(t, 0)
	if _, err := e.Authorize("", "acme", "INR", 100); !errors.Is(err, ErrMissingKey) {
		t.Fatal(err)
	}
	long := string(make([]byte, 256))
	if _, err := e.Authorize(long, "acme", "INR", 100); !errors.Is(err, ErrMissingKey) {
		t.Fatal(err)
	}
}

func TestFeeRounding(t *testing.T) {
	e, _, _ := newEngine(t, 290) // 2.9%
	cases := map[int64]int64{1: 0, 17: 0, 18: 1, 100: 3, 1_000: 29, 9_999: 290, MaxAmount: 29_000_000_000}
	for amount, want := range cases {
		if got := e.Fee(amount); got != want {
			t.Errorf("Fee(%d) = %d, want %d", amount, got, want)
		}
	}
}

func TestFeeConfigOutOfRangePanics(t *testing.T) {
	for _, bps := range []int64{-1, 10_001} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("FeeBPS %d did not panic", bps)
				}
			}()
			NewEngine(ledger.New(), outbox.New(outbox.DefaultPolicy, 1), Config{FeeBPS: bps})
		}()
	}
}

// Many goroutines retry the same capture at once. Exactly one must run;
// all the others must see the replayed result.
func TestConcurrentRetriesCaptureOnce(t *testing.T) {
	e, l, _ := newEngine(t, 200)
	p := mustAuth(t, e, "a", 50_000)
	var wg sync.WaitGroup
	var mu sync.Mutex
	replays := 0
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := e.Capture("cap", "acme", p.ID, 50_000)
			if err != nil {
				t.Error(err)
				return
			}
			if r.Replayed {
				mu.Lock()
				replays++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if replays != 63 {
		t.Fatalf("replays = %d, want 63", replays)
	}
	if got := len(l.Journal()); got != 1 {
		t.Fatalf("journal = %d transactions, want 1", got)
	}
	checkLedger(t, l)
}

func TestPaymentsListsInOrder(t *testing.T) {
	e, _, _ := newEngine(t, 0)
	for i := 0; i < 3; i++ {
		mustAuth(t, e, fmt.Sprint("k", i), int64(100+i))
	}
	ps := e.Payments()
	if len(ps) != 3 || ps[0].Amount != 100 || ps[2].Amount != 102 {
		t.Fatalf("payments = %+v", ps)
	}
}
