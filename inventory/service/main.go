package main

import (
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
)

const pollTimeoutMs = 100

func main() {
	var b, g, r string
	flag.StringVar(&b, "broker", "localhost:9094", "Kafka broker address")
	flag.StringVar(&g, "group", "inventory", "Kafka consumer group")
	flag.StringVar(&r, "redis", "localhost:16379", "Redis address")
	flag.Parse()
	os.Exit(run(b, g, r))
}

func run(brokerAddr, group, redisAddr string) int {
	h := slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	})
	slog.SetDefault(slog.New(h))

	s, err := newService(brokerAddr, group, redisAddr)
	if err != nil {
		slog.Error("creating service", "error", err)
		return 1
	}
	defer s.close()

	sigC := make(chan os.Signal, 1)
	signal.Notify(sigC, os.Interrupt, syscall.SIGTERM)
	slog.Info("starting inventory service")
	if err = s.run(sigC); err != nil {
		slog.Error("running service", "error", err)
		return 1
	}
	slog.Warn("stopped inventory service")
	return 0
}
