package main

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"
)

type order struct {
	ID        string            `json:"id"`
	Name      string            `json:"name"`
	Timestamp string            `json:"timestamp"`
	Body      map[string]string `json:"body"`
}

func main() {
	slog.Info("Creating order")
	b, err := newOrder()
	if err != nil {
		slog.Error("create order", "error", err)
		return
	}
	slog.Info("Sending order")
	resp, err := http.Post("http://localhost:9000/order", "application/json", bytes.NewReader(b))
	if err != nil {
		slog.Error("send order", "error", err)
		return
	}
	defer resp.Body.Close()
	if !isHttpSuccess(resp.StatusCode) {
		slog.Error("send order", "status", resp.StatusCode)
		return
	}
	slog.Info("Order sent")
}

func isHttpSuccess(statusCode int) bool {
	return statusCode >= 200 && statusCode < 300
}

func newOrder() ([]byte, error) {
	o := order{
		ID:        uuid.New().String(),
		Name:      "order.received",
		Timestamp: time.Now().Format(time.RFC3339),
		Body:      map[string]string{"orderId": uuid.New().String()},
	}
	return json.Marshal(o)
}
