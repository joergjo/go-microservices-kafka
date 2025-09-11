package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

func main() {
	var b string
	flag.StringVar(&b, "broker", "localhost:9094", "Kafka broker address")
	flag.Parse()
	os.Exit(run(b))
}

func run(brokerAddr string) int {
	p, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers": brokerAddr,
	})
	if err != nil {
		slog.Error("create Kafka producer", "error", err)
		return 1
	}
	defer p.Close()

	mux := http.NewServeMux()
	mux.Handle("GET /healthz", healthz())
	mux.Handle("POST /order", order(p))

	addr := net.JoinHostPort("", "9000")
	srv := http.Server{
		Addr:    addr,
		Handler: mux,
	}

	errC := make(chan error, 1)
	go func() {
		slog.Info("starting Order service", "address", addr)
		errC <- srv.ListenAndServe()
	}()

	sigC := make(chan os.Signal, 1)
	signal.Notify(sigC, os.Interrupt, syscall.SIGTERM)

	exit := 0
	select {
	case err := <-errC:
		if err != http.ErrServerClosed {
			slog.Error("server error", "error", err)
			exit = 1
		}
	case sig := <-sigC:
		signal.Stop(sigC)
		slog.Warn("received signal, shutting down server", "signal", sig.String())
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			slog.Error("shutdown server", "error", err)
			if err := srv.Close(); err != nil {
				slog.Error("close server", "error", err)
			}
			exit = 1
		}
		slog.Info("server shutdown complete")
	}
	return exit
}
