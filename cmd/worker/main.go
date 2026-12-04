package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nocturnlearn/payment-service/internal/broker"
	"github.com/nocturnlearn/payment-service/internal/config"
	"github.com/nocturnlearn/payment-service/internal/domain"
	"github.com/nocturnlearn/payment-service/internal/repository"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	cfg, err := config.Load()
	if err != nil {
		logger.Error("failed to load configuration", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	supabaseRepo := repository.NewSupabaseRepository(
		cfg.SupabaseURL,
		cfg.SupabaseServiceRoleKey,
		cfg.IsDevelopment(),
		logger,
	)

	eventHandler := buildEventHandler(supabaseRepo, logger)

	consumer, err := connectConsumerWithRetry(
		ctx,
		cfg.RedpandaBrokers,
		cfg.RedpandaTopicPayment,
		cfg.RedpandaConsumerGroup,
		eventHandler,
		logger,
	)
	if err != nil {
		logger.Error("failed to initialize redpanda consumer", "err", err)
		os.Exit(1)
	}
	defer consumer.Close()

	logger.Info("starting redpanda enrollment worker",
		"topic", cfg.RedpandaTopicPayment,
		"group", cfg.RedpandaConsumerGroup,
	)

	if err := consumer.Run(ctx); err != nil {
		logger.Error("worker exited with error", "err", err)
		os.Exit(1)
	}

	logger.Info("redpanda enrollment worker stopped")
}

func buildEventHandler(supabaseRepo repository.EnrollmentRepository, logger *slog.Logger) broker.EventHandler {
	return func(ctx context.Context, event domain.PaymentEvent) error {
		if event.EventType != domain.EventPaymentSucceeded {
			logger.Info("ignoring non-succeeded payment event",
				"event_id", event.EventID,
				"event_type", event.EventType,
				"transaction_id", event.Data.TransactionID,
			)
			return nil
		}

		payload := domain.EnrollmentUpsertPayload{
			UserID:        event.Data.UserID,
			CourseID:      event.Data.CourseID,
			TransactionID: event.Data.TransactionID,
			Status:        "ACTIVE",
			EnrolledAt:    event.OccurredAt,
		}

		if err := supabaseRepo.UpsertEnrollment(ctx, payload); err != nil {
			return err
		}

		logger.Info("enrollment synced to supabase",
			"event_id", event.EventID,
			"transaction_id", event.Data.TransactionID,
			"user_id", event.Data.UserID,
			"course_id", event.Data.CourseID,
		)
		return nil
	}
}

func connectConsumerWithRetry(
	ctx context.Context,
	brokers []string,
	topic string,
	group string,
	handler broker.EventHandler,
	logger *slog.Logger,
) (*broker.Consumer, error) {
	var lastErr error
	for attempt := 1; attempt <= 10; attempt++ {
		c, err := broker.NewConsumer(brokers, topic, group, handler, logger)
		if err == nil {
			return c, nil
		}
		lastErr = err
		logger.Warn("waiting for redpanda consumer", "attempt", attempt, "err", err)

		timer := time.NewTimer(2 * time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	return nil, lastErr
}
