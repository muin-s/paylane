// Command paylane-sim runs a fault-injection simulation and prints the report.
// It exits with status 1 if any invariant fails, so it can gate CI.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"github.com/muin-s/paylane/sim"
)

func main() {
	c := sim.Defaults
	flag.Int64Var(&c.Seed, "seed", c.Seed, "random seed; the same seed gives the same run")
	flag.IntVar(&c.Merchants, "merchants", c.Merchants, "number of merchants")
	flag.IntVar(&c.Operations, "ops", c.Operations, "client operations")
	flag.Float64Var(&c.LostResponse, "lost-response", c.LostResponse, "chance a response is lost")
	flag.Float64Var(&c.WebhookFailure, "webhook-failure", c.WebhookFailure, "chance a webhook delivery fails")
	flag.Float64Var(&c.LostAck, "lost-ack", c.LostAck, "chance a webhook ack is lost")
	flag.IntVar(&c.OutageMinutes, "outage", c.OutageMinutes, "receiver outage in minutes")
	flag.Int64Var(&c.FeeBPS, "fee-bps", c.FeeBPS, "fee in basis points")
	asJSON := flag.Bool("json", false, "print the full report as JSON")
	flag.Parse()

	rep := sim.Run(c)
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(rep)
	} else {
		fmt.Printf("%d operations, %d requests, %d lost responses, %d replays\n",
			rep.Operations, rep.Requests, rep.LostResponses, rep.Replays)
		fmt.Printf("webhooks: %d events, %d attempts, %d retries, %d dead-lettered, %d duplicates ignored\n",
			rep.Webhooks.Total, rep.Webhooks.Attempts, rep.Webhooks.Retries, rep.Webhooks.DeadLetter, rep.DuplicatesIgnored)
		for _, ch := range rep.Checks {
			mark := "PASS"
			if !ch.OK {
				mark = "FAIL"
			}
			fmt.Printf("  %s  %s (%s)\n", mark, ch.Name, ch.Detail)
		}
	}
	if !rep.Passed {
		os.Exit(1)
	}
}
