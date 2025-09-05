package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

func main() {
	os.Exit(run())
}

func run() int {
	p, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers": "localhost:9094",
	})
	if err != nil {
		slog.Error("create Kafka producer", "error", err)
		os.Exit(1)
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
		slog.Info("starting server", "address", addr)
		errC <- srv.ListenAndServe()
	}()

	sigC := make(chan os.Signal, 1)
	signal.Notify(sigC, os.Interrupt)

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

func healthz() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("UP"))
	}
}

func order(p *kafka.Producer) http.HandlerFunc {
	topic := "order-received"
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Content-Type") != "application/json" {
			w.WriteHeader(http.StatusUnsupportedMediaType)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			slog.Error("read request body", "error", err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		defer r.Body.Close()
		if err := p.Produce(&kafka.Message{
			TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: kafka.PartitionAny},
			Value:          body,
		}, nil); err != nil {
			slog.Error("produce message", "error", err)
			var kErr kafka.Error
			if errors.As(err, &kErr) && kErr.Code() == kafka.ErrQueueFull {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}
}
