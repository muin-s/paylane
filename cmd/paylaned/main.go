// Command paylaned serves the payments API.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/muin-s/paylane/api"
	"github.com/muin-s/paylane/ledger"
	"github.com/muin-s/paylane/outbox"
	"github.com/muin-s/paylane/payment"
)

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	fee := flag.Int64("fee-bps", 200, "processing fee in basis points")
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	l := ledger.New()
	e := payment.NewEngine(l, outbox.New(outbox.DefaultPolicy, time.Now().UnixNano()), payment.Config{FeeBPS: *fee})

	srv := &http.Server{
		Addr:              *addr,
		Handler:           api.New(e, l),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		log.Info("listening", "addr", *addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("server failed", "err", err)
			os.Exit(1)
		}
	}()
	<-ctx.Done()
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdown); err != nil {
		log.Error("shutdown", "err", err)
	}
	log.Info("stopped", "ledger_sum", l.Sum())
}
