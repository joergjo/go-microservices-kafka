package main

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

func healthz() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("UP"))
	}
}

func order(p *kafka.Producer) http.HandlerFunc {
	topic := "OrderReceived"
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
		o, err := validatePayload(body)
		if err != nil {
			slog.Error("unmarshal order", "error", err)
			w.WriteHeader(http.StatusBadRequest)
			w.Write([]byte(err.Error()))
			return
		}
		e := NewOrderReceived(o)
		body, err = json.Marshal(e)
		if err != nil {
			slog.Error("marshal event", "error", err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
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

func validatePayload(b []byte) (Order, error) {
	var o Order
	if err := json.Unmarshal(b, &o); err != nil {
		return Order{}, err
	}
	if !o.IsValid() {
		return Order{}, ErrInvalidOrder
	}
	return o, nil
}
