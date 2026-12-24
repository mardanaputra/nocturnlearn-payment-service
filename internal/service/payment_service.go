package service

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/nocturnlearn/payment-service/internal/broker"
	"github.com/nocturnlearn/payment-service/internal/domain"
	"github.com/nocturnlearn/payment-service/internal/repository"
)

// PaymentServiceConfig holds configuration parameters needed by PaymentService.
type PaymentServiceConfig struct {
	BaseURL        string
	WebhookSecret  string
	IsDevelopment  bool
	TransactionTTL time.Duration
}

// PaymentService orchestrates payment initiation, verification, webhook processing, and event publishing.
type PaymentService struct {
	repo      repository.TransactionRepository
	publisher broker.EventPublisher
	cfg       PaymentServiceConfig
	logger    *slog.Logger
	now       func() time.Time
}

// NewPaymentService creates a new PaymentService instance.
func NewPaymentService(
	repo repository.TransactionRepository,
	publisher broker.EventPublisher,
	cfg PaymentServiceConfig,
	logger *slog.Logger,
) *PaymentService {
	if cfg.TransactionTTL <= 0 {
		cfg.TransactionTTL = 24 * time.Hour
	}
	return &PaymentService{
		repo:      repo,
		publisher: publisher,
		cfg:       cfg,
		logger:    logger,
		now:       func() time.Time { return time.Now().UTC() },
	}
}

// InitiatePayment validates the request, persists a PENDING transaction, and publishes payment.initiated.
func (s *PaymentService) InitiatePayment(
	ctx context.Context,
	authUserID string,
	req domain.InitiatePaymentRequest,
) (*domain.InitiatePaymentResponse, error) {
	if _, err := uuid.Parse(authUserID); err != nil {
		return nil, fmt.Errorf("%w: invalid authenticated user_id", domain.ErrUnauthorized)
	}
	if req.UserID != "" && req.UserID != authUserID {
		return nil, fmt.Errorf("%w: user_id does not match JWT subject", domain.ErrForbidden)
	}
	if _, err := uuid.Parse(req.CourseID); err != nil {
		return nil, fmt.Errorf("%w: course_id must be a valid UUID", domain.ErrInvalidInput)
	}
	if req.Amount <= 0 {
		return nil, fmt.Errorf("%w: amount must be greater than 0", domain.ErrInvalidInput)
	}
	if strings.TrimSpace(req.PaymentMethod) == "" {
		return nil, fmt.Errorf("%w: payment_method is required", domain.ErrInvalidInput)
	}

	currency := strings.ToUpper(strings.TrimSpace(req.Currency))
	if currency == "" {
		currency = "IDR"
	}

	alreadyPaid, err := s.repo.HasPaidTransaction(ctx, authUserID, req.CourseID)
	if err != nil {
		return nil, err
	}
	if alreadyPaid {
		return nil, domain.ErrAlreadyPaid
	}

	now := s.now()
	txID, err := generatePrefixedID("trx")
	if err != nil {
		return nil, fmt.Errorf("generate transaction id: %w", err)
	}

	paymentURL := s.buildPaymentURL(txID)
	tx := &domain.Transaction{
		ID:            txID,
		UserID:        authUserID,
		CourseID:      req.CourseID,
		Amount:        req.Amount,
		Currency:      currency,
		PaymentMethod: strings.ToLower(strings.TrimSpace(req.PaymentMethod)),
		Status:        domain.StatusPending,
		PaymentURL:    paymentURL,
		ExpiresAt:     now.Add(s.cfg.TransactionTTL),
		CreatedAt:     now,
		UpdatedAt:     now,
	}

	if err := s.repo.CreateTransaction(ctx, tx); err != nil {
		return nil, err
	}

	if err := s.publishTransactionEvent(ctx, domain.EventPaymentInitiated, tx, now); err != nil {
		return nil, err
	}

	return &domain.InitiatePaymentResponse{
		TransactionID: tx.ID,
		Status:        tx.Status,
		PaymentURL:    tx.PaymentURL,
		ExpiresAt:     tx.ExpiresAt,
	}, nil
}

// VerifyPayment returns the current transaction status if it belongs to authUserID.
func (s *PaymentService) VerifyPayment(
	ctx context.Context,
	authUserID string,
	transactionID string,
) (*domain.VerifyPaymentResponse, error) {
	if strings.TrimSpace(transactionID) == "" {
		return nil, fmt.Errorf("%w: transaction_id is required", domain.ErrInvalidInput)
	}

	tx, err := s.repo.GetTransactionByID(ctx, transactionID)
	if err != nil {
		return nil, err
	}
	if tx.UserID != authUserID {
		return nil, fmt.Errorf("%w: transaction does not belong to user", domain.ErrForbidden)
	}

	return &domain.VerifyPaymentResponse{
		TransactionID: tx.ID,
		CourseID:      tx.CourseID,
		Status:        tx.Status,
		PaidAt:        tx.PaidAt,
	}, nil
}

// GetMockTransaction fetches a transaction for development-mode mock payment display.
func (s *PaymentService) GetMockTransaction(ctx context.Context, transactionID string) (*domain.Transaction, error) {
	return s.repo.GetTransactionByID(ctx, transactionID)
}

// ListUserTransactions returns recent transactions belonging to the authenticated user.
func (s *PaymentService) ListUserTransactions(ctx context.Context, authUserID string, limit int) ([]*domain.Transaction, error) {
	if _, err := uuid.Parse(authUserID); err != nil {
		return nil, fmt.Errorf("%w: invalid authenticated user_id", domain.ErrUnauthorized)
	}
	return s.repo.ListTransactionsByUser(ctx, authUserID, limit)
}

// UpdatePayment updates payment_method, amount, or currency for a PENDING transaction owned by authUserID.
func (s *PaymentService) UpdatePayment(
	ctx context.Context,
	authUserID string,
	transactionID string,
	req domain.UpdatePaymentRequest,
) (*domain.Transaction, error) {
	if strings.TrimSpace(transactionID) == "" {
		return nil, fmt.Errorf("%w: transaction_id is required", domain.ErrInvalidInput)
	}

	tx, err := s.repo.GetTransactionByID(ctx, transactionID)
	if err != nil {
		return nil, err
	}
	if tx.UserID != authUserID {
		return nil, fmt.Errorf("%w: transaction does not belong to user", domain.ErrForbidden)
	}
	if tx.Status != domain.StatusPending {
		return nil, fmt.Errorf("%w: only PENDING transactions can be updated", domain.ErrInvalidStatusTransition)
	}

	newMethod := strings.ToLower(strings.TrimSpace(req.PaymentMethod))
	newCurrency := strings.ToUpper(strings.TrimSpace(req.Currency))
	if newMethod == "" && req.Amount == nil && newCurrency == "" {
		return nil, fmt.Errorf("%w: at least one field (payment_method, amount, currency) must be provided", domain.ErrInvalidInput)
	}

	if newMethod == "" {
		newMethod = tx.PaymentMethod
	}
	newAmount := tx.Amount
	if req.Amount != nil {
		if *req.Amount <= 0 {
			return nil, fmt.Errorf("%w: amount must be greater than 0", domain.ErrInvalidInput)
		}
		newAmount = *req.Amount
	}
	if newCurrency == "" {
		newCurrency = tx.Currency
	}

	return s.repo.UpdatePendingTransaction(ctx, transactionID, newMethod, newAmount, newCurrency)
}

// DeletePayment cancels and removes a PENDING transaction owned by authUserID.
func (s *PaymentService) DeletePayment(
	ctx context.Context,
	authUserID string,
	transactionID string,
) (*domain.DeletePaymentResponse, error) {
	if strings.TrimSpace(transactionID) == "" {
		return nil, fmt.Errorf("%w: transaction_id is required", domain.ErrInvalidInput)
	}

	tx, err := s.repo.GetTransactionByID(ctx, transactionID)
	if err != nil {
		return nil, err
	}
	if tx.UserID != authUserID {
		return nil, fmt.Errorf("%w: transaction does not belong to user", domain.ErrForbidden)
	}
	if tx.Status != domain.StatusPending {
		return nil, fmt.Errorf("%w: only PENDING transactions can be deleted", domain.ErrInvalidStatusTransition)
	}

	if err := s.repo.DeletePendingTransaction(ctx, transactionID); err != nil {
		return nil, err
	}

	return &domain.DeletePaymentResponse{
		Deleted:       true,
		TransactionID: transactionID,
	}, nil
}

// VerifyWebhookSignature validates X-Webhook-Signature using HMAC-SHA256.
func (s *PaymentService) VerifyWebhookSignature(rawBody []byte, signatureHeader string) bool {
	if s.cfg.WebhookSecret == "" || strings.TrimSpace(signatureHeader) == "" {
		return false
	}

	sig := strings.TrimSpace(signatureHeader)
	sig = strings.TrimPrefix(sig, "sha256=")
	sig = strings.ToLower(sig)

	providedMAC, err := hex.DecodeString(sig)
	if err != nil {
		return false
	}

	mac := hmac.New(sha256.New, []byte(s.cfg.WebhookSecret))
	_, _ = mac.Write(rawBody)
	expectedMAC := mac.Sum(nil)

	return hmac.Equal(providedMAC, expectedMAC)
}

// HandleWebhook processes a payment gateway callback idempotently and publishes payment.succeeded or payment.failed.
func (s *PaymentService) HandleWebhook(ctx context.Context, req domain.WebhookRequest) error {
	if strings.TrimSpace(req.TransactionID) == "" {
		return fmt.Errorf("%w: transaction_id is required", domain.ErrInvalidInput)
	}

	targetStatus, eventType, err := mapWebhookStatus(req.Status)
	if err != nil {
		return err
	}

	tx, err := s.repo.GetTransactionByID(ctx, req.TransactionID)
	if err != nil {
		return err
	}

	// Idempotency: if already PAID (or already in the exact target status), return success without publishing a duplicate event.
	if tx.Status == domain.StatusPaid || tx.Status == targetStatus {
		s.logger.Info("idempotent webhook ignored",
			"transaction_id", tx.ID,
			"current_status", tx.Status,
			"requested_status", targetStatus,
		)
		return nil
	}

	if tx.Status != domain.StatusPending {
		return fmt.Errorf("%w: cannot transition from %s to %s", domain.ErrInvalidStatusTransition, tx.Status, targetStatus)
	}

	now := s.now()
	var extRef *string
	if strings.TrimSpace(req.ExternalRef) != "" {
		ref := strings.TrimSpace(req.ExternalRef)
		extRef = &ref
	}

	var paidAt *time.Time
	if targetStatus == domain.StatusPaid {
		paidAt = &now
	}

	updated, transitioned, err := s.repo.TransitionStatus(
		ctx,
		req.TransactionID,
		domain.StatusPending,
		targetStatus,
		extRef,
		paidAt,
	)
	if err != nil {
		return err
	}

	if !transitioned {
		if updated.Status == domain.StatusPaid || updated.Status == targetStatus {
			return nil
		}
		return fmt.Errorf("%w: cannot transition from %s to %s", domain.ErrInvalidStatusTransition, updated.Status, targetStatus)
	}

	eventTime := now
	if updated.PaidAt != nil {
		eventTime = *updated.PaidAt
	}
	return s.publishTransactionEvent(ctx, eventType, updated, eventTime)
}

// CheckDependencies verifies PostgreSQL and Redpanda availability.
func (s *PaymentService) CheckDependencies(ctx context.Context) map[string]string {
	statuses := map[string]string{
		"postgres": "up",
		"redpanda": "up",
	}

	if err := s.repo.Ping(ctx); err != nil {
		statuses["postgres"] = "down"
	}
	if err := s.publisher.Ping(ctx); err != nil {
		statuses["redpanda"] = "down"
	}
	return statuses
}

func (s *PaymentService) publishTransactionEvent(
	ctx context.Context,
	eventType domain.EventType,
	tx *domain.Transaction,
	occurredAt time.Time,
) error {
	eventID, err := generatePrefixedID("evt")
	if err != nil {
		return fmt.Errorf("generate event id: %w", err)
	}

	event := domain.PaymentEvent{
		EventID:      eventID,
		EventType:    eventType,
		EventVersion: domain.CurrentEventVersion,
		OccurredAt:   occurredAt.UTC(),
		Data: domain.PaymentEventData{
			TransactionID: tx.ID,
			UserID:        tx.UserID,
			CourseID:      tx.CourseID,
			Amount:        tx.Amount,
			Currency:      tx.Currency,
			PaymentMethod: tx.PaymentMethod,
		},
	}

	return s.publisher.Publish(ctx, event)
}

func (s *PaymentService) buildPaymentURL(txID string) string {
	base := strings.TrimRight(s.cfg.BaseURL, "/")
	if base == "" {
		base = "http://localhost:8080"
	}
	if s.cfg.IsDevelopment {
		return fmt.Sprintf("%s/mock-pay/%s", base, txID)
	}
	return fmt.Sprintf("%s/pay/%s", base, txID)
}

func mapWebhookStatus(raw string) (domain.TransactionStatus, domain.EventType, error) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "SETTLED", "PAID", "SUCCESS", "SUCCEEDED":
		return domain.StatusPaid, domain.EventPaymentSucceeded, nil
	case "FAILED", "CANCELLED", "DENY":
		return domain.StatusFailed, domain.EventPaymentFailed, nil
	case "EXPIRED":
		return domain.StatusExpired, domain.EventPaymentFailed, nil
	default:
		return "", "", fmt.Errorf("%w: unsupported webhook status %q", domain.ErrInvalidInput, raw)
	}
}

func generatePrefixedID(prefix string) (string, error) {
	buf := make([]byte, 8)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return fmt.Sprintf("%s_%s", prefix, hex.EncodeToString(buf)), nil
}
