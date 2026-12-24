package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/nocturnlearn/payment-service/internal/broker"
	"github.com/nocturnlearn/payment-service/internal/config"
	"github.com/nocturnlearn/payment-service/internal/handler"
	"github.com/nocturnlearn/payment-service/internal/repository"
	"github.com/nocturnlearn/payment-service/internal/service"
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

	pgRepo, err := connectPostgresWithRetry(ctx, cfg.DatabaseURL, logger)
	if err != nil {
		logger.Error("failed to connect to postgres", "err", err)
		os.Exit(1)
	}
	defer pgRepo.Close()

	if err := pgRepo.RunMigration(ctx, "migrations/001_create_transactions.sql"); err != nil {
		logger.Error("failed to run database migration", "err", err)
		os.Exit(1)
	}

	producer, err := connectRedpandaWithRetry(ctx, cfg.RedpandaBrokers, cfg.RedpandaTopicPayment, logger)
	if err != nil {
		logger.Error("failed to initialize redpanda producer", "err", err)
		os.Exit(1)
	}
	defer producer.Close()

	paymentSvc := service.NewPaymentService(pgRepo, producer, service.PaymentServiceConfig{
		BaseURL:        cfg.AppBaseURL,
		WebhookSecret:  cfg.PaymentWebhookSecret,
		IsDevelopment:  cfg.IsDevelopment(),
		TransactionTTL: cfg.TransactionTTL,
	}, logger)

	paymentHandler := handler.NewPaymentHandler(paymentSvc, cfg.IsDevelopment(), logger)
	healthHandler := handler.NewHealthHandler(paymentSvc)
	uiHandler := handler.NewUIHandler(paymentSvc, cfg.SupabaseJWTSecret, cfg.IsDevelopment(), logger)

	router := buildRouter(cfg, logger, paymentHandler, healthHandler, uiHandler)

	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)

	srv := &http.Server{
		Addr:              fmt.Sprintf(":%s", cfg.AppPort),
		Handler:           router,
		Protocols:         protocols,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("starting payment API server", "port", cfg.AppPort, "env", cfg.AppEnv, "protocols", "HTTP/1.0, HTTP/1.1, HTTP/2.0 (h2c)")
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutting down payment API server")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			logger.Error("http server shutdown error", "err", err)
		}
	case err := <-errCh:
		if err != nil {
			logger.Error("http server error", "err", err)
			os.Exit(1)
		}
	}
}

func buildRouter(
	cfg *config.Config,
	logger *slog.Logger,
	paymentHandler *handler.PaymentHandler,
	healthHandler *handler.HealthHandler,
	uiHandler *handler.UIHandler,
) http.Handler {
	r := chi.NewRouter()
	r.Use(handler.RecoverPanic(logger))
	r.Use(handler.StructuredLogger(logger))
	r.Use(handler.DevelopmentCORS(cfg.IsDevelopment()))

	r.Get("/", uiHandler.ServeDashboard)

	r.Route("/api/v1", func(r chi.Router) {
		r.Get("/health", healthHandler.HealthCheck)
		r.Get("/protocol", healthHandler.ProtocolInfo)
		r.Post("/payments/webhook", paymentHandler.HandleWebhook)

		if cfg.IsDevelopment() {
			r.Post("/dev/token", uiHandler.GenerateDevToken)
			r.Post("/dev/simulate-webhook", uiHandler.SimulateWebhook)
		}

		r.Group(func(r chi.Router) {
			r.Use(handler.SupabaseJWTAuth(cfg.SupabaseJWTSecret))
			r.Get("/payments", paymentHandler.ListPayments)
			r.Post("/payments/initiate", paymentHandler.InitiatePayment)
			r.Get("/payments/{transaction_id}/verify", paymentHandler.VerifyPayment)
			r.Put("/payments/{transaction_id}", paymentHandler.UpdatePayment)
			r.Patch("/payments/{transaction_id}", paymentHandler.UpdatePayment)
			r.Delete("/payments/{transaction_id}", paymentHandler.DeletePayment)
		})
	})

	if cfg.IsDevelopment() {
		r.Get("/mock-pay/{transaction_id}", paymentHandler.MockPayPage)
	}

	return r
}

func connectPostgresWithRetry(ctx context.Context, dsn string, logger *slog.Logger) (*repository.PostgresRepository, error) {
	var lastErr error
	for attempt := 1; attempt <= 10; attempt++ {
		repo, err := repository.NewPostgresRepository(ctx, dsn)
		if err == nil {
			return repo, nil
		}
		lastErr = err
		logger.Warn("waiting for postgres", "attempt", attempt, "err", err)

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

func connectRedpandaWithRetry(ctx context.Context, brokers []string, topic string, logger *slog.Logger) (*broker.Producer, error) {
	var lastErr error
	for attempt := 1; attempt <= 10; attempt++ {
		p, err := broker.NewProducer(brokers, topic)
		if err == nil {
			if pingErr := p.Ping(ctx); pingErr == nil {
				if topicErr := p.EnsureTopic(ctx); topicErr != nil {
					logger.Warn("ensure topic failed, continuing", "topic", topic, "err", topicErr)
				}
				return p, nil
			} else {
				err = pingErr
				p.Close()
			}
		}
		lastErr = err
		logger.Warn("waiting for redpanda", "attempt", attempt, "err", err)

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
