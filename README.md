# paylane

[![CI](https://github.com/muin-s/paylane/actions/workflows/ci.yml/badge.svg)](https://github.com/muin-s/paylane/actions/workflows/ci.yml)

A payments core in Go that keeps money correct when the network is not:
a double-entry ledger, idempotency keys, a payment state machine, and a
transactional outbox that delivers webhooks with retries. A deterministic
fault-injection simulator proves the guarantees hold.

**Live demo: [muin-s.github.io/paylane](https://muin-s.github.io/paylane/)**.
The real engine, compiled to WebAssembly, runs in your browser. Turn up lost
responses, failing webhooks and outages, and watch every invariant hold.

## The problem

A client sends "capture ₹500". The server charges the card, then the response
is lost. The client cannot tell whether the charge happened, so it retries.
Without care, the customer pays twice. The same happens in reverse with
webhooks: the merchant processes an event, the acknowledgement is lost, and the
event arrives again.

paylane makes both safe.

## Design

| Piece | What it guarantees |
| --- | --- |
| `ledger` | Every transaction's entries sum to zero, in integer minor units. Balances can be rebuilt by replaying the journal. Overflow and duplicate transaction IDs are rejected. |
| `payment` | Authorize, capture (partial allowed, once), refund (partial, repeatable, never more than captured) and void, as a state machine. Every write takes an idempotency key: a retry returns the stored result, success or failure, instead of running again. Reusing a key with different parameters is rejected. Keys and payments are scoped per merchant. |
| `outbox` | The ledger entry, the event and the idempotency record commit together. Events are delivered at least once with exponential backoff and full jitter, then dead-lettered. The receiver dedupes by event ID, so each event is processed exactly once. |
| `sim` | Runs thousands of operations with lost responses, webhook failures, lost acks and a receiver outage, from a seed, so any run can be replayed. It checks the ledger against an independent model the client builds from its own responses. |
| `api` | The engine over HTTP, in the style of Stripe's API. |

A capture of ₹500 at a 2% fee posts:

| Account | Debit | Credit |
| --- | ---: | ---: |
| `processor:receivable` | ₹500.00 | |
| `merchant:acme` | | ₹490.00 |
| `revenue:fees` | | ₹10.00 |

## Checks every simulation runs

1. The ledger sums to zero.
2. Replaying the journal gives the same balances.
3. No double charge: ledger balances match what the client expected, despite every retry.
4. No payment is captured or refunded beyond its amount.
5. Every webhook is processed at most once.
6. Every event is delivered or dead-lettered.
7. Every acknowledged event was really processed.

To make sure the checks can fail, the test suite was run with idempotency
switched off: check 3 failed at once.

## Run it

```sh
go test -race ./...                       # unit, property and concurrency tests
go run ./cmd/paylane-sim -seed 7 -ops 5000 -lost-response 0.5 -outage 120
go run ./cmd/paylaned -addr :8080         # HTTP API
```

```sh
curl -s localhost:8080/v1/payments -H 'X-Merchant: acme' -H 'Idempotency-Key: a1' \
  -d '{"amount":50000,"currency":"INR"}'
curl -si localhost:8080/v1/payments/pay_000001/capture -H 'X-Merchant: acme' \
  -H 'Idempotency-Key: c1' -d '{"amount":50000}'   # repeat it: Idempotent-Replayed: true
curl -s localhost:8080/v1/ledger
```

| Endpoint | |
| --- | --- |
| `POST /v1/payments` | authorize `{amount, currency}`, 201 |
| `POST /v1/payments/{id}/capture` | `{amount}` |
| `POST /v1/payments/{id}/refund` | `{amount}` |
| `POST /v1/payments/{id}/void` | |
| `GET /v1/payments/{id}` | |
| `GET /v1/ledger` | balances, sum, journal check |

Errors use typed codes (`idempotency_key_reused`, `payment_state`, ...).
Bodies are size-limited and unknown fields are rejected.

## Limits

State lives in memory behind one mutex, standing in for a database
transaction. A production version would keep the ledger, outbox and
idempotency records in one Postgres transaction, with a unique index on
`(merchant, idempotency_key)` and a separate worker draining the outbox.

## License

MIT
