// Package ledger is an in-memory double-entry ledger.
//
// Every transaction is a set of entries whose amounts sum to zero, so money
// is never created or destroyed: it only moves between accounts. Amounts are
// integers in the currency's minor unit (paise, cents), never floats.
// Debits are positive and credits are negative.
package ledger

import (
	"errors"
	"fmt"
	"sort"
	"sync"
)

// AccountID names an account, such as "merchant:acme" or "fees".
type AccountID string

// Entry moves Amount into (positive) or out of (negative) one account.
type Entry struct {
	Account AccountID `json:"account"`
	Amount  int64     `json:"amount"`
}

// Txn is a balanced group of entries that is applied all at once or not at all.
type Txn struct {
	ID      string  `json:"id"`
	Memo    string  `json:"memo"`
	Entries []Entry `json:"entries"`
}

var (
	// ErrUnbalanced means the entries of a transaction do not sum to zero.
	ErrUnbalanced = errors.New("ledger: entries do not sum to zero")
	// ErrTooFewEntries means a transaction has fewer than two entries.
	ErrTooFewEntries = errors.New("ledger: a transaction needs at least two entries")
	// ErrZeroAmount means an entry moves no money.
	ErrZeroAmount = errors.New("ledger: entry amount must not be zero")
	// ErrDuplicate means a transaction with this ID was already posted.
	ErrDuplicate = errors.New("ledger: transaction already posted")
	// ErrMissingID means a transaction has no ID.
	ErrMissingID = errors.New("ledger: transaction needs an ID")
)

// Ledger holds balances and the append-only journal of posted transactions.
// It is safe for concurrent use.
type Ledger struct {
	mu       sync.RWMutex
	balances map[AccountID]int64
	journal  []Txn
	posted   map[string]struct{}
}

// New returns an empty ledger.
func New() *Ledger {
	return &Ledger{
		balances: make(map[AccountID]int64),
		posted:   make(map[string]struct{}),
	}
}

// Validate checks a transaction without posting it.
func Validate(t Txn) error {
	if t.ID == "" {
		return ErrMissingID
	}
	if len(t.Entries) < 2 {
		return ErrTooFewEntries
	}
	var sum int64
	for _, e := range t.Entries {
		if e.Amount == 0 {
			return fmt.Errorf("%w: account %q", ErrZeroAmount, e.Account)
		}
		next := sum + e.Amount
		// Detect int64 overflow, which would make an unbalanced set look balanced.
		if (e.Amount > 0 && next < sum) || (e.Amount < 0 && next > sum) {
			return fmt.Errorf("%w: amounts overflow", ErrUnbalanced)
		}
		sum = next
	}
	if sum != 0 {
		return fmt.Errorf("%w: off by %d", ErrUnbalanced, sum)
	}
	return nil
}

// Post validates and applies a transaction atomically.
func (l *Ledger) Post(t Txn) error {
	if err := Validate(t); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, ok := l.posted[t.ID]; ok {
		return fmt.Errorf("%w: %s", ErrDuplicate, t.ID)
	}
	for _, e := range t.Entries {
		l.balances[e.Account] += e.Amount
	}
	l.posted[t.ID] = struct{}{}
	// Store a copy so later changes by the caller cannot alter the journal.
	l.journal = append(l.journal, cloneTxn(t))
	return nil
}

// Balance returns the balance of one account.
func (l *Ledger) Balance(a AccountID) int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.balances[a]
}

// Balances returns every account balance, sorted by account.
func (l *Ledger) Balances() []Entry {
	l.mu.RLock()
	defer l.mu.RUnlock()
	out := make([]Entry, 0, len(l.balances))
	for a, b := range l.balances {
		out = append(out, Entry{Account: a, Amount: b})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Account < out[j].Account })
	return out
}

// Sum returns the sum of all balances. It is always zero for a healthy ledger.
func (l *Ledger) Sum() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var s int64
	for _, b := range l.balances {
		s += b
	}
	return s
}

// Journal returns a copy of every posted transaction, oldest first.
func (l *Ledger) Journal() []Txn {
	l.mu.RLock()
	defer l.mu.RUnlock()
	out := make([]Txn, len(l.journal))
	for i, t := range l.journal {
		out[i] = cloneTxn(t)
	}
	return out
}

// Replay rebuilds balances from the journal and reports whether they match
// the live balances. It is how an auditor would check the ledger.
func (l *Ledger) Replay() bool {
	l.mu.RLock()
	defer l.mu.RUnlock()
	rebuilt := make(map[AccountID]int64, len(l.balances))
	for _, t := range l.journal {
		for _, e := range t.Entries {
			rebuilt[e.Account] += e.Amount
		}
	}
	for a, b := range l.balances {
		if rebuilt[a] != b {
			return false
		}
	}
	return len(rebuilt) == len(l.balances)
}

func cloneTxn(t Txn) Txn {
	t.Entries = append([]Entry(nil), t.Entries...)
	return t
}
