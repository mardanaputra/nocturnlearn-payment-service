package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/nocturnlearn/payment-service/internal/domain"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// EventPublisher publishes payment domain events to an event broker.
type EventPublisher interface {
	Publish(ctx context.Context, event domain.PaymentEvent) error
	Ping(ctx context.Context) error
	Close()
}

// Producer publishes PaymentEvent messages to Redpanda using franz-go.
type Producer struct {
	client *kgo.Client
	topic  string
}

// NewProducer initializes a Redpanda producer client.
func NewProducer(brokers []string, topic string) (*Producer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.DefaultProduceTopic(topic),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		return nil, fmt.Errorf("create redpanda producer: %w", err)
	}

	return &Producer{
		client: client,
		topic:  topic,
	}, nil
}

// EnsureTopic creates the configured topic if it does not already exist.
func (p *Producer) EnsureTopic(ctx context.Context) error {
	adm := kadm.NewClient(p.client)
	resp, err := adm.CreateTopics(ctx, 3, 1, nil, p.topic)
	if err != nil {
		return fmt.Errorf("create topic %s: %w", p.topic, err)
	}
	for _, topicResp := range resp {
		if topicResp.Err != nil && !errors.Is(topicResp.Err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("create topic %s: %w", p.topic, topicResp.Err)
		}
	}
	return nil
}

// Publish serializes and synchronously produces a PaymentEvent partitioned by user_id.
func (p *Producer) Publish(ctx context.Context, event domain.PaymentEvent) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal payment event: %w", err)
	}

	record := &kgo.Record{
		Topic: p.topic,
		Key:   []byte(event.Data.UserID),
		Value: payload,
	}

	if err := p.client.ProduceSync(ctx, record).FirstErr(); err != nil {
		return fmt.Errorf("produce event %s: %w", event.EventType, err)
	}
	return nil
}

// Ping verifies connectivity to the Redpanda cluster.
func (p *Producer) Ping(ctx context.Context) error {
	pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	return p.client.Ping(pingCtx)
}

// Close flushes and closes the Redpanda producer client.
func (p *Producer) Close() {
	p.client.Close()
}
