package ledger

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sync"
	"testing"
)

func txn(id string, entries ...Entry) Txn { return Txn{ID: id, Entries: entries} }

func TestPostMovesMoney(t *testing.T) {
	l := New()
	err := l.Post(txn("t1", Entry{"cash", 1000}, Entry{"merchant", -970}, Entry{"fees", -30}))
	if err != nil {
		t.Fatal(err)
	}
	if got := l.Balance("cash"); got != 1000 {
		t.Errorf("cash = %d, want 1000", got)
	}
	if got := l.Balance("merchant"); got != -970 {
		t.Errorf("merchant = %d, want -970", got)
	}
	if l.Sum() != 0 {
		t.Errorf("sum = %d, want 0", l.Sum())
	}
}

func TestValidateRejects(t *testing.T) {
	cases := []struct {
		name string
		t    Txn
		want error
	}{
		{"missing id", txn("", Entry{"a", 1}, Entry{"b", -1}), ErrMissingID},
		{"one entry", txn("x", Entry{"a", 0}), ErrTooFewEntries},
		{"no entries", txn("x"), ErrTooFewEntries},
		{"unbalanced", txn("x", Entry{"a", 5}, Entry{"b", -4}), ErrUnbalanced},
		{"zero amount", txn("x", Entry{"a", 0}, Entry{"b", 0}), ErrZeroAmount},
		{"overflow", txn("x", Entry{"a", math.MaxInt64}, Entry{"b", 1}, Entry{"c", math.MinInt64}), ErrUnbalanced},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if err := Validate(c.t); !errors.Is(err, c.want) {
				t.Fatalf("got %v, want %v", err, c.want)
			}
		})
	}
}

func TestRejectedTxnChangesNothing(t *testing.T) {
	l := New()
	_ = l.Post(txn("x", Entry{"a", 5}, Entry{"b", -4}))
	if len(l.Balances()) != 0 || len(l.Journal()) != 0 {
		t.Fatal("rejected transaction left a trace")
	}
}

func TestDuplicateIDIsRejected(t *testing.T) {
	l := New()
	tx := txn("t1", Entry{"a", 10}, Entry{"b", -10})
	if err := l.Post(tx); err != nil {
		t.Fatal(err)
	}
	if err := l.Post(tx); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("got %v, want ErrDuplicate", err)
	}
	if l.Balance("a") != 10 {
		t.Fatalf("duplicate post changed balance to %d", l.Balance("a"))
	}
}

func TestJournalIsACopy(t *testing.T) {
	l := New()
	entries := []Entry{{"a", 10}, {"b", -10}}
	_ = l.Post(Txn{ID: "t1", Entries: entries})
	entries[0].Amount = 999
	j := l.Journal()
	j[0].Entries[0].Amount = 777
	if got := l.Journal()[0].Entries[0].Amount; got != 10 {
		t.Fatalf("journal was changed from outside: %d", got)
	}
	if !l.Replay() {
		t.Fatal("replay does not match balances")
	}
}

// Random balanced transactions, posted from many goroutines, must keep the
// ledger summing to zero and the journal replaying to the same balances.
func TestConcurrentRandomPostsKeepInvariants(t *testing.T) {
	l := New()
	accounts := []AccountID{"a", "b", "c", "d", "e"}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(g)))
			for i := 0; i < 500; i++ {
				n := 2 + r.Intn(3)
				entries := make([]Entry, 0, n)
				var sum int64
				for k := 0; k < n-1; k++ {
					amt := int64(r.Intn(10000) + 1)
					if r.Intn(2) == 0 {
						amt = -amt
					}
					entries = append(entries, Entry{accounts[r.Intn(len(accounts))], amt})
					sum += amt
				}
				if sum == 0 {
					continue
				}
				entries = append(entries, Entry{accounts[r.Intn(len(accounts))], -sum})
				if err := l.Post(Txn{ID: fmt.Sprintf("g%d-%d", g, i), Entries: entries}); err != nil {
					t.Error(err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	if l.Sum() != 0 {
		t.Fatalf("sum = %d, want 0", l.Sum())
	}
	if !l.Replay() {
		t.Fatal("replay does not match balances")
	}
}
