// Package api exposes the payment engine over HTTP.
//
// Merchants identify themselves with the X-Merchant header (a stand-in for
// API-key auth) and make writes safe to retry with an Idempotency-Key header,
// as in Stripe's API. A replayed response carries Idempotent-Replayed: true.
package api

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/muin-s/paylane/ledger"
	"github.com/muin-s/paylane/payment"
)

// MaxBody is the largest request body accepted.
const MaxBody = 4 << 10

// Server is an http.Handler for the payments API.
type Server struct {
	engine *payment.Engine
	ledger *ledger.Ledger
	mux    *http.ServeMux
}

// New returns a server for the given engine and ledger.
func New(e *payment.Engine, l *ledger.Ledger) *Server {
	s := &Server{engine: e, ledger: l, mux: http.NewServeMux()}
	s.mux.HandleFunc("POST /v1/payments", s.authorize)
	s.mux.HandleFunc("GET /v1/payments/{id}", s.get)
	s.mux.HandleFunc("POST /v1/payments/{id}/capture", s.amountOp(e.Capture))
	s.mux.HandleFunc("POST /v1/payments/{id}/refund", s.amountOp(e.Refund))
	s.mux.HandleFunc("POST /v1/payments/{id}/void", s.void)
	s.mux.HandleFunc("GET /v1/ledger", s.balances)
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.mux.ServeHTTP(w, r) }

type apiError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]apiError{"error": {Code: code, Message: msg}})
}

// writeResult maps engine outcomes to HTTP responses.
func writeResult(w http.ResponseWriter, res payment.Result, err error, created bool) {
	if res.Replayed {
		w.Header().Set("Idempotent-Replayed", "true")
	}
	switch {
	case err == nil:
		status := http.StatusOK
		if created && !res.Replayed {
			status = http.StatusCreated
		}
		writeJSON(w, status, res.Payment)
	case errors.Is(err, payment.ErrMissingKey):
		fail(w, http.StatusBadRequest, "idempotency_key_required", "send an Idempotency-Key header of 1 to 255 characters")
	case errors.Is(err, payment.ErrKeyReused):
		fail(w, http.StatusUnprocessableEntity, "idempotency_key_reused", err.Error())
	case errors.Is(err, payment.ErrNotFound):
		fail(w, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, payment.ErrInvalid):
		fail(w, http.StatusBadRequest, "invalid_request", err.Error())
	case errors.Is(err, payment.ErrBadState), errors.Is(err, payment.ErrExceeds):
		fail(w, http.StatusConflict, "payment_state", err.Error())
	default:
		fail(w, http.StatusInternalServerError, "internal", "internal error")
	}
}

func merchant(w http.ResponseWriter, r *http.Request) (string, bool) {
	m := r.Header.Get("X-Merchant")
	if m == "" || len(m) > 64 {
		fail(w, http.StatusUnauthorized, "merchant_required", "send an X-Merchant header")
		return "", false
	}
	return m, true
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, MaxBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		fail(w, http.StatusBadRequest, "invalid_json", err.Error())
		return false
	}
	if dec.More() {
		fail(w, http.StatusBadRequest, "invalid_json", "body must hold a single JSON object")
		return false
	}
	return true
}

func (s *Server) authorize(w http.ResponseWriter, r *http.Request) {
	m, ok := merchant(w, r)
	if !ok {
		return
	}
	var body struct {
		Amount   int64  `json:"amount"`
		Currency string `json:"currency"`
	}
	if !decode(w, r, &body) {
		return
	}
	res, err := s.engine.Authorize(r.Header.Get("Idempotency-Key"), m, body.Currency, body.Amount)
	writeResult(w, res, err, true)
}

func (s *Server) amountOp(op func(key, merchant, id string, amount int64) (payment.Result, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		m, ok := merchant(w, r)
		if !ok {
			return
		}
		var body struct {
			Amount int64 `json:"amount"`
		}
		if !decode(w, r, &body) {
			return
		}
		res, err := op(r.Header.Get("Idempotency-Key"), m, r.PathValue("id"), body.Amount)
		writeResult(w, res, err, false)
	}
}

func (s *Server) void(w http.ResponseWriter, r *http.Request) {
	m, ok := merchant(w, r)
	if !ok {
		return
	}
	res, err := s.engine.Void(r.Header.Get("Idempotency-Key"), m, r.PathValue("id"))
	writeResult(w, res, err, false)
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	m, ok := merchant(w, r)
	if !ok {
		return
	}
	p, err := s.engine.Get(m, r.PathValue("id"))
	if err != nil {
		writeResult(w, payment.Result{}, err, false)
		return
	}
	writeJSON(w, http.StatusOK, p)
}

// balances is an operator endpoint showing every account and the invariant.
func (s *Server) balances(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"balances":        s.ledger.Balances(),
		"sum":             s.ledger.Sum(),
		"journal_matches": s.ledger.Replay(),
	})
}
