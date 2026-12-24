package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/nocturnlearn/payment-service/internal/domain"
	"github.com/twmb/franz-go/pkg/kgo"
)

// EventHandler processes a single PaymentEvent. Returning an error triggers retry with backoff.
type EventHandler func(ctx context.Context, event domain.PaymentEvent) error

// Consumer reads payment events from Redpanda in a consumer group and commits offsets after processing.
type Consumer struct {
	client  *kgo.Client
	handler EventHandler
	logger  *slog.Logger
}

// NewConsumer creates a Redpanda consumer group client with manual offset commit.
func NewConsumer(brokers []string, topic, group string, handler EventHandler, logger *slog.Logger) (*Consumer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		return nil, fmt.Errorf("create redpanda consumer: %w", err)
	}

	return &Consumer{
		client:  client,
		handler: handler,
		logger:  logger,
	}, nil
}

// Run polls Redpanda and processes records until ctx is canceled.
func (c *Consumer) Run(ctx context.Context) error {
	for {
		fetches := c.client.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}

		if errs := fetches.Errors(); len(errs) > 0 {
			for _, fe := range errs {
				if errors.Is(fe.Err, context.Canceled) {
					return nil
				}
				c.logger.Error("redpanda fetch error", "topic", fe.Topic, "partition", fe.Partition, "err", fe.Err)
			}
		}

		iter := fetches.RecordIter()
		for !iter.Done() {
			record := iter.Next()
			if err := c.processWithRetry(ctx, record); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				c.logger.Error("stopped processing record due to error", "offset", record.Offset, "err", err)
				continue
			}

			if err := c.client.CommitRecords(ctx, record); err != nil && !errors.Is(err, context.Canceled) {
				c.logger.Error("failed to commit offset", "topic", record.Topic, "partition", record.Partition, "offset", record.Offset, "err", err)
			}
		}
	}
}

func (c *Consumer) processWithRetry(ctx context.Context, record *kgo.Record) error {
	var event domain.PaymentEvent
	if err := json.Unmarshal(record.Value, &event); err != nil {
		c.logger.Error("malformed event payload, skipping offset", "offset", record.Offset, "err", err)
		return nil
	}

	backoff := 500 * time.Millisecond
	const maxBackoff = 30 * time.Second

	for attempt := 1; ; attempt++ {
		err := c.handler(ctx, event)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, domain.ErrPermanentEventFailure) {
			c.logger.Error("permanent event processing failure, skipping offset",
				"event_id", event.EventID,
				"event_type", event.EventType,
				"offset", record.Offset,
				"err", err,
			)
			return nil
		}

		c.logger.Warn("event processing failed, retrying with backoff",
			"event_id", event.EventID,
			"event_type", event.EventType,
			"attempt", attempt,
			"backoff", backoff,
			"err", err,
		)

		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}

		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

// Close closes the Redpanda consumer client cleanly.
func (c *Consumer) Close() {
	c.client.Close()
}
