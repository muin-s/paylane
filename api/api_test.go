package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/muin-s/paylane/ledger"
	"github.com/muin-s/paylane/outbox"
	"github.com/muin-s/paylane/payment"
)

type client struct {
	t   *testing.T
	srv *httptest.Server
	l   *ledger.Ledger
}

func newClient(t *testing.T) *client {
	t.Helper()
	l := ledger.New()
	e := payment.NewEngine(l, outbox.New(outbox.DefaultPolicy, 1), payment.Config{
		FeeBPS: 200, Now: func() time.Time { return time.Unix(0, 0).UTC() },
	})
	srv := httptest.NewServer(New(e, l))
	t.Cleanup(srv.Close)
	return &client{t: t, srv: srv, l: l}
}

func (c *client) do(method, path, merchant, key, body string) (*http.Response, map[string]any) {
	c.t.Helper()
	req, err := http.NewRequest(method, c.srv.URL+path, strings.NewReader(body))
	if err != nil {
		c.t.Fatal(err)
	}
	if merchant != "" {
		req.Header.Set("X-Merchant", merchant)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp, out
}

func errCode(body map[string]any) string {
	e, _ := body["error"].(map[string]any)
	s, _ := e["code"].(string)
	return s
}

func TestFullFlowOverHTTP(t *testing.T) {
	c := newClient(t)
	resp, p := c.do("POST", "/v1/payments", "acme", "k1", `{"amount":10000,"currency":"INR"}`)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("authorize: %d %v", resp.StatusCode, p)
	}
	id := p["id"].(string)

	resp, p = c.do("POST", "/v1/payments/"+id+"/capture", "acme", "k2", `{"amount":10000}`)
	if resp.StatusCode != http.StatusOK || p["status"] != "captured" || p["fee"].(float64) != 200 {
		t.Fatalf("capture: %d %v", resp.StatusCode, p)
	}
	resp, p = c.do("POST", "/v1/payments/"+id+"/refund", "acme", "k3", `{"amount":2500}`)
	if resp.StatusCode != http.StatusOK || p["status"] != "partially_refunded" {
		t.Fatalf("refund: %d %v", resp.StatusCode, p)
	}
	resp, p = c.do("GET", "/v1/payments/"+id, "acme", "", "")
	if resp.StatusCode != http.StatusOK || p["refunded"].(float64) != 2500 {
		t.Fatalf("get: %d %v", resp.StatusCode, p)
	}
	resp, p = c.do("GET", "/v1/ledger", "", "", "")
	if resp.StatusCode != http.StatusOK || p["sum"].(float64) != 0 || p["journal_matches"] != true {
		t.Fatalf("ledger: %d %v", resp.StatusCode, p)
	}
}

func TestRetryIsReplayedNotRepeated(t *testing.T) {
	c := newClient(t)
	_, p := c.do("POST", "/v1/payments", "acme", "k1", `{"amount":500,"currency":"INR"}`)
	id := p["id"].(string)
	for i := 0; i < 3; i++ {
		resp, _ := c.do("POST", "/v1/payments/"+id+"/capture", "acme", "cap", `{"amount":500}`)
		replayed := resp.Header.Get("Idempotent-Replayed") == "true"
		if resp.StatusCode != http.StatusOK || replayed != (i > 0) {
			t.Fatalf("attempt %d: status %d replayed %v", i, resp.StatusCode, replayed)
		}
	}
	if n := len(c.l.Journal()); n != 1 {
		t.Fatalf("journal has %d transactions, want 1", n)
	}
	// A replayed authorize is 200, not 201: nothing new was created.
	resp, _ := c.do("POST", "/v1/payments", "acme", "k1", `{"amount":500,"currency":"INR"}`)
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Idempotent-Replayed") != "true" {
		t.Fatalf("replayed authorize: %d", resp.StatusCode)
	}
}

func TestErrorResponses(t *testing.T) {
	c := newClient(t)
	_, p := c.do("POST", "/v1/payments", "acme", "a", `{"amount":500,"currency":"INR"}`)
	id := p["id"].(string)
	cases := []struct {
		name, method, path, merchant, key, body string
		status                                  int
		code                                    string
	}{
		{"no merchant", "POST", "/v1/payments", "", "x", `{"amount":1,"currency":"INR"}`, 401, "merchant_required"},
		{"no key", "POST", "/v1/payments", "acme", "", `{"amount":1,"currency":"INR"}`, 400, "idempotency_key_required"},
		{"bad json", "POST", "/v1/payments", "acme", "b", `{"amount":`, 400, "invalid_json"},
		{"unknown field", "POST", "/v1/payments", "acme", "c", `{"amount":1,"currency":"INR","admin":true}`, 400, "invalid_json"},
		{"two objects", "POST", "/v1/payments", "acme", "d", `{"amount":1,"currency":"INR"}{}`, 400, "invalid_json"},
		{"too big", "POST", "/v1/payments", "acme", "e", `{"currency":"` + strings.Repeat("A", MaxBody) + `"}`, 400, "invalid_json"},
		{"bad currency", "POST", "/v1/payments", "acme", "f", `{"amount":1,"currency":"rupees"}`, 400, "invalid_request"},
		{"negative", "POST", "/v1/payments", "acme", "g", `{"amount":-1,"currency":"INR"}`, 400, "invalid_request"},
		{"key reused", "POST", "/v1/payments", "acme", "a", `{"amount":999,"currency":"INR"}`, 422, "idempotency_key_reused"},
		{"over capture", "POST", "/v1/payments/" + id + "/capture", "acme", "h", `{"amount":501}`, 409, "payment_state"},
		{"refund uncaptured", "POST", "/v1/payments/" + id + "/refund", "acme", "i", `{"amount":1}`, 409, "payment_state"},
		{"unknown id", "POST", "/v1/payments/pay_x/void", "acme", "j", ``, 404, "not_found"},
		{"other merchant", "GET", "/v1/payments/" + id, "globex", "", "", 404, "not_found"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, body := c.do(tc.method, tc.path, tc.merchant, tc.key, tc.body)
			if resp.StatusCode != tc.status || errCode(body) != tc.code {
				t.Fatalf("got %d %q, want %d %q (%v)", resp.StatusCode, errCode(body), tc.status, tc.code, body)
			}
		})
	}
	if len(c.l.Journal()) != 0 {
		t.Fatal("an error response moved money")
	}
}

func TestMethodNotAllowedAndHealth(t *testing.T) {
	c := newClient(t)
	resp, _ := c.do("DELETE", "/v1/payments", "acme", "", "")
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("DELETE: %d", resp.StatusCode)
	}
	resp, body := c.do("GET", "/healthz", "", "", "")
	if resp.StatusCode != 200 || body["status"] != "ok" {
		t.Fatalf("healthz: %d %v", resp.StatusCode, body)
	}
}
