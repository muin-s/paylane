package sim

import (
	"math"
	"reflect"
	"testing"
)

func requirePassed(t *testing.T, rep Report) {
	t.Helper()
	for _, c := range rep.Checks {
		if !c.OK {
			t.Errorf("seed %d: check %q failed: %s", rep.Config.Seed, c.Name, c.Detail)
		}
	}
	if !rep.Passed {
		t.Fatalf("seed %d: report not passed", rep.Config.Seed)
	}
}

func TestDefaultsPass(t *testing.T) {
	rep := Run(Defaults)
	requirePassed(t, rep)
	if rep.LostResponses == 0 || rep.Replays == 0 {
		t.Fatalf("defaults should exercise lost responses and replays: %+v", rep)
	}
	if rep.Webhooks.Retries == 0 || rep.DuplicatesIgnored == 0 {
		t.Fatalf("defaults should exercise webhook retries and duplicates: %+v", rep.Webhooks)
	}
	if len(rep.Checks) < 6 {
		t.Fatalf("only %d checks ran", len(rep.Checks))
	}
}

// Property test: the invariants hold for many seeds and fault mixes.
func TestInvariantsAcrossSeedsAndFaults(t *testing.T) {
	if testing.Short() {
		t.Skip("long")
	}
	mixes := []Config{
		{LostResponse: 0, WebhookFailure: 0, LostAck: 0},
		{LostResponse: 0.5, WebhookFailure: 0.3, LostAck: 0.3, OutageMinutes: 60},
		{LostResponse: 0.9, WebhookFailure: 0.9, LostAck: 0.9, OutageMinutes: 600, MaxClientRetry: 1},
		{LostResponse: 0.3, WebhookFailure: 1, LostAck: 0},
	}
	for seed := int64(1); seed <= 40; seed++ {
		for _, m := range mixes {
			c := Defaults
			c.Seed = seed
			c.Operations = 300
			c.LostResponse, c.WebhookFailure, c.LostAck = m.LostResponse, m.WebhookFailure, m.LostAck
			c.OutageMinutes = m.OutageMinutes
			if m.MaxClientRetry != 0 {
				c.MaxClientRetry = m.MaxClientRetry
			}
			requirePassed(t, Run(c))
		}
	}
}

func TestSameSeedSameRun(t *testing.T) {
	a, b := Run(Defaults), Run(Defaults)
	if !reflect.DeepEqual(a, b) {
		t.Fatal("same config gave different reports")
	}
	c := Defaults
	c.Seed = 2
	if reflect.DeepEqual(a.Balances, Run(c).Balances) {
		t.Fatal("different seeds gave identical balances")
	}
}

func TestReceiverAlwaysDownDeadLettersEverything(t *testing.T) {
	c := Defaults
	c.WebhookFailure = 1
	c.Operations = 50
	rep := Run(c)
	requirePassed(t, rep)
	if rep.Webhooks.Delivered != 0 || rep.Webhooks.DeadLetter != rep.Webhooks.Total || rep.EventsProcessed != 0 {
		t.Fatalf("webhooks = %+v, processed %d", rep.Webhooks, rep.EventsProcessed)
	}
}

func TestNoFaultsNoRetries(t *testing.T) {
	c := Defaults
	c.LostResponse, c.WebhookFailure, c.LostAck, c.OutageMinutes = 0, 0, 0, 0
	rep := Run(c)
	requirePassed(t, rep)
	if rep.Requests != rep.Operations || rep.Replays != 0 || rep.Webhooks.Retries != 0 || rep.DuplicatesIgnored != 0 {
		t.Fatalf("fault-free run retried: %+v", rep)
	}
}

func TestNormalizeClampsHostileInput(t *testing.T) {
	c := Config{
		Merchants: -5, Operations: 1 << 30, LostResponse: math.NaN(), WebhookFailure: 7,
		LostAck: -1, OutageMinutes: 1 << 20, FeeBPS: 1 << 40, MaxClientRetry: 0, TimelineEntries: -3,
	}.Normalize()
	want := Config{Merchants: 1, Operations: 20000, LostResponse: 0, WebhookFailure: 1,
		LostAck: 0, OutageMinutes: 1440, FeeBPS: 1000, MaxClientRetry: 1, TimelineEntries: 0}
	if c != want {
		t.Fatalf("got %+v\nwant %+v", c, want)
	}
	requirePassed(t, Run(Config{Operations: 1}))
}

func TestTimelineIsBounded(t *testing.T) {
	c := Defaults
	c.TimelineEntries = 5
	if got := len(Run(c).Timeline); got > 5 {
		t.Fatalf("timeline has %d entries, want <= 5", got)
	}
}
