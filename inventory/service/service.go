package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/redis/go-redis/v9"
)

const sentinel = "1"

type service struct {
	redis        *redis.Client
	consumer     *kafka.Consumer
	producer     *kafka.Producer
	receiveTopic string
	confirmTopic string
	dql          string
}

const flushTimeoutMs = 1000

func newService(brokerAddr, group, redisAddr string) (*service, error) {
	s := service{
		receiveTopic: "OrderReceived",
		confirmTopic: "OrderConfirmed",
		dql:          "DeadLetterQueue",
	}
	var err error
	s.producer, err = kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers": brokerAddr,
	})
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			s.producer.Close()
		}
	}()

	s.consumer, err = kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers": brokerAddr,
		"group.id":          group,
		"auto.offset.reset": "latest", //TODO
	})
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			s.consumer.Close()
		}
	}()

	s.redis = redis.NewClient(&redis.Options{
		Addr: redisAddr,
	})
	defer func() {
		if err != nil {
			s.redis.Close()
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second*2)
	defer cancel()
	if err := s.redis.Ping(ctx).Err(); err != nil {
		return nil, err
	}

	return &s, nil
}

func (s *service) close() error {
	s.producer.Close()

	var errs []error
	if err := s.consumer.Close(); err != nil {
		errs = append(errs, err)
	}
	if err := s.redis.Close(); err != nil {
		errs = append(errs, err)
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}

	return nil
}

func (s *service) run(sigC <-chan os.Signal) error {
	var err error
	if err = s.consumer.SubscribeTopics([]string{s.receiveTopic}, nil); err != nil {
		return err
	}

	run := true
	for run {
		select {
		case sig := <-sigC:
			slog.Warn("received signal, shutting down server", "signal", sig.String())
			run = false
		default:
			ev := s.consumer.Poll(pollTimeoutMs)
			if ev == nil {
				continue
			}
			switch e := ev.(type) {
			case *kafka.Message:
				s.handle(e)
			case *kafka.AssignedPartitions:
				slog.Debug("assigned partitions", "partitions", e.Partitions)
			case *kafka.RevokedPartitions:
				slog.Debug("revoked partitions", "partitions", e.Partitions)
			case *kafka.Error:
				slog.Error("Kafka error", "error", e.Error())
				if e.Code() == kafka.ErrAllBrokersDown {
					slog.Warn("all brokers down, shutting down")
					run = false
					err = e
				}
			default:
				slog.Debug("unknown event", "data", e.String())
			}
		}
	}
	return err
}

func (s *service) handle(m *kafka.Message) error {
	var oe OrderEvent
	if err := json.Unmarshal(m.Value, &oe); err != nil {
		s.handlePoison(m, "cannot unmarshal")
		return err
	}
	if oe.Name != EventOrderReceived {
		s.handlePoison(m, fmt.Sprintf("unknown: %s", oe.Name))
		return ErrInvalidOrderEvent
	}

	isDup, err := s.checkDuplicate(oe)
	if err != nil {
		return err
	}
	if isDup {
		slog.Warn("duplicate OrderReceived event", "id", oe.ID)
		return nil
	}

	if !oe.Body.IsValid() {
		s.handlePoison(m, "invalid order")
		return ErrInvalidOrder
	}
	s.handleOrder(oe.Body)
	return nil
}

func (s *service) checkDuplicate(oe OrderEvent) (bool, error) {
	val, err := s.redis.SetArgs(context.Background(), oe.ID, sentinel, redis.SetArgs{Get: true}).Result()
	if err != nil {
		if err != redis.Nil {
			return false, err
		}
		return false, nil
	}
	if val != sentinel {
		panic(fmt.Sprintf("unexpected value during duplicate check: %s", val))
	}
	return true, nil
}

func (s *service) handlePoison(m *kafka.Message, reason string) error {
	slog.Debug("poison message", "topic", m.TopicPartition, "body", string(m.Value))
	errEv := NewErrorEvent(EventErrorOrderReceived, reason, m.Value)
	body, err := json.Marshal(errEv)
	if err != nil {
		return err
	}

	return s.producer.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &s.dql, Partition: kafka.PartitionAny},
		Value:          body,
	}, nil)
}

func (s *service) handleOrder(o Order) error {
	oid := slog.Attr{Key: "order_id", Value: slog.StringValue(o.OrderID)}
	cid := slog.Attr{Key: "customer_id", Value: slog.StringValue(o.Customer.CustomerID)}
	c := slog.Attr{Key: "name", Value: slog.StringValue(fmt.Sprintf("%s %s", o.Customer.FirstName, o.Customer.LastName))}
	p := slog.Attr{Key: "products", Value: slog.StringValue(fmt.Sprintf("%v", o.Products))}
	slog.Info("order received", oid, cid, c, p)

	body, err := json.Marshal(o)
	if err != nil {
		return err
	}

	return s.producer.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &s.confirmTopic, Partition: kafka.PartitionAny},
		Value:          body,
	}, nil)
}
