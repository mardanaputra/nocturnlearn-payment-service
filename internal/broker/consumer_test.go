package broker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/nocturnlearn/payment-service/internal/domain"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestConsumer_ProcessWithRetry_SkipsPermanentError(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	calls := 0

	c := &Consumer{
		logger: logger,
		handler: func(_ context.Context, _ domain.PaymentEvent) error {
			calls++
			return errors.Join(domain.ErrPermanentEventFailure, errors.New("fk violation"))
		},
	}

	raw, _ := json.Marshal(domain.PaymentEvent{
		EventID:   "evt_perm",
		EventType: domain.EventPaymentSucceeded,
	})
	err := c.processWithRetry(context.Background(), &kgo.Record{Offset: 10, Value: raw})
	if err != nil {
		t.Fatalf("expected nil so permanent error skips offset, got %v", err)
	}
	if calls != 1 {
		t.Fatalf("expected 1 handler invocation without retry, got %d", calls)
	}
}

func TestConsumer_ProcessWithRetry_RetriesTransientThenSucceeds(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	calls := 0

	c := &Consumer{
		logger: logger,
		handler: func(_ context.Context, _ domain.PaymentEvent) error {
			calls++
			if calls == 1 {
				return errors.New("temporary network failure")
			}
			return nil
		},
	}

	raw, _ := json.Marshal(domain.PaymentEvent{
		EventID:   "evt_temp",
		EventType: domain.EventPaymentSucceeded,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	err := c.processWithRetry(ctx, &kgo.Record{Offset: 11, Value: raw})
	if err != nil {
		t.Fatalf("expected transient error to succeed on retry, got %v", err)
	}
	if calls != 2 {
		t.Fatalf("expected 2 attempts, got %d", calls)
	}
}
