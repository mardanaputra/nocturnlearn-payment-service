package service

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/nocturnlearn/payment-service/internal/domain"
)

type memoryTransactionRepo struct {
	mu           sync.Mutex
	transactions map[string]*domain.Transaction
	pingErr      error
}

func newMemoryRepo() *memoryTransactionRepo {
	return &memoryTransactionRepo{
		transactions: make(map[string]*domain.Transaction),
	}
}

func (m *memoryTransactionRepo) HasPaidTransaction(_ context.Context, userID, courseID string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, tx := range m.transactions {
		if tx.UserID == userID && tx.CourseID == courseID && tx.Status == domain.StatusPaid {
			return true, nil
		}
	}
	return false, nil
}

func (m *memoryTransactionRepo) CreateTransaction(_ context.Context, tx *domain.Transaction) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	copyTx := *tx
	m.transactions[tx.ID] = &copyTx
	return nil
}

func (m *memoryTransactionRepo) GetTransactionByID(_ context.Context, id string) (*domain.Transaction, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tx, ok := m.transactions[id]
	if !ok {
		return nil, domain.ErrTransactionNotFound
	}
	copyTx := *tx
	return &copyTx, nil
}

func (m *memoryTransactionRepo) ListTransactionsByUser(_ context.Context, userID string, limit int) ([]*domain.Transaction, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*domain.Transaction
	for _, tx := range m.transactions {
		if tx.UserID == userID {
			copyTx := *tx
			out = append(out, &copyTx)
			if limit > 0 && len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (m *memoryTransactionRepo) UpdatePendingTransaction(
	_ context.Context,
	id, paymentMethod string,
	amount int64,
	currency string,
) (*domain.Transaction, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tx, ok := m.transactions[id]
	if !ok {
		return nil, domain.ErrTransactionNotFound
	}
	if tx.Status != domain.StatusPending {
		return nil, domain.ErrInvalidStatusTransition
	}
	tx.PaymentMethod = paymentMethod
	tx.Amount = amount
	tx.Currency = currency
	tx.UpdatedAt = time.Now().UTC()
	cp := *tx
	return &cp, nil
}

func (m *memoryTransactionRepo) DeletePendingTransaction(_ context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	tx, ok := m.transactions[id]
	if !ok {
		return domain.ErrTransactionNotFound
	}
	if tx.Status != domain.StatusPending {
		return domain.ErrInvalidStatusTransition
	}
	delete(m.transactions, id)
	return nil
}

func (m *memoryTransactionRepo) TransitionStatus(
	_ context.Context,
	id string,
	fromStatus domain.TransactionStatus,
	toStatus domain.TransactionStatus,
	externalRef *string,
	paidAt *time.Time,
) (*domain.Transaction, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	tx, ok := m.transactions[id]
	if !ok {
		return nil, false, domain.ErrTransactionNotFound
	}
	if tx.Status != fromStatus {
		copyTx := *tx
		return &copyTx, false, nil
	}

	tx.Status = toStatus
	if externalRef != nil {
		ref := *externalRef
		tx.ExternalRef = &ref
	}
	if paidAt != nil {
		t := *paidAt
		tx.PaidAt = &t
	}
	tx.UpdatedAt = time.Now().UTC()

	copyTx := *tx
	return &copyTx, true, nil
}

func (m *memoryTransactionRepo) Ping(_ context.Context) error {
	return m.pingErr
}

type memoryPublisher struct {
	mu      sync.Mutex
	events  []domain.PaymentEvent
	pingErr error
}

func (p *memoryPublisher) Publish(_ context.Context, event domain.PaymentEvent) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.events = append(p.events, event)
	return nil
}

func (p *memoryPublisher) Ping(_ context.Context) error {
	return p.pingErr
}

func (p *memoryPublisher) Close() {}

func (p *memoryPublisher) Events() []domain.PaymentEvent {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]domain.PaymentEvent, len(p.events))
	copy(out, p.events)
	return out
}

func newTestService(repo *memoryTransactionRepo, pub *memoryPublisher) *PaymentService {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	svc := NewPaymentService(repo, pub, PaymentServiceConfig{
		BaseURL:        "http://localhost:8080",
		WebhookSecret:  "test-secret-123",
		IsDevelopment:  true,
		TransactionTTL: 24 * time.Hour,
	}, logger)
	fixedNow := time.Date(2026, 12, 4, 23, 10, 0, 0, time.UTC)
	svc.now = func() time.Time { return fixedNow }
	return svc
}

func TestInitiatePayment_SuccessAndAlreadyPaidConflict(t *testing.T) {
	repo := newMemoryRepo()
	pub := &memoryPublisher{}
	svc := newTestService(repo, pub)

	userID := "11111111-1111-1111-1111-111111111111"
	courseID := "550e8400-e29b-41d4-a716-446655440000"

	resp, err := svc.InitiatePayment(context.Background(), userID, domain.InitiatePaymentRequest{
		CourseID:      courseID,
		Amount:        150000,
		Currency:      "IDR",
		PaymentMethod: "qris",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.Status != domain.StatusPending {
		t.Fatalf("expected PENDING status, got %s", resp.Status)
	}
	if resp.PaymentURL != "http://localhost:8080/mock-pay/"+resp.TransactionID {
		t.Fatalf("unexpected payment_url: %s", resp.PaymentURL)
	}

	events := pub.Events()
	if len(events) != 1 || events[0].EventType != domain.EventPaymentInitiated {
		t.Fatalf("expected 1 payment.initiated event, got %+v", events)
	}

	// Settle the transaction, then verify duplicate initiation returns ErrAlreadyPaid.
	if err := svc.HandleWebhook(context.Background(), domain.WebhookRequest{
		TransactionID: resp.TransactionID,
		ExternalRef:   "gw_abc123",
		Status:        "SETTLED",
	}); err != nil {
		t.Fatalf("webhook failed: %v", err)
	}

	_, err = svc.InitiatePayment(context.Background(), userID, domain.InitiatePaymentRequest{
		CourseID:      courseID,
		Amount:        150000,
		Currency:      "IDR",
		PaymentMethod: "qris",
	})
	if !errors.Is(err, domain.ErrAlreadyPaid) {
		t.Fatalf("expected ErrAlreadyPaid, got %v", err)
	}
}

func TestInitiatePayment_ValidationErrors(t *testing.T) {
	repo := newMemoryRepo()
	pub := &memoryPublisher{}
	svc := newTestService(repo, pub)

	userID := "11111111-1111-1111-1111-111111111111"

	_, err := svc.InitiatePayment(context.Background(), userID, domain.InitiatePaymentRequest{
		UserID:        "22222222-2222-2222-2222-222222222222",
		CourseID:      "550e8400-e29b-41d4-a716-446655440000",
		Amount:        150000,
		PaymentMethod: "qris",
	})
	if !errors.Is(err, domain.ErrForbidden) {
		t.Fatalf("expected ErrForbidden on mismatched user_id, got %v", err)
	}

	_, err = svc.InitiatePayment(context.Background(), userID, domain.InitiatePaymentRequest{
		CourseID:      "550e8400-e29b-41d4-a716-446655440000",
		Amount:        0,
		PaymentMethod: "qris",
	})
	if !errors.Is(err, domain.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput on non-positive amount, got %v", err)
	}
}

func TestHandleWebhook_IdempotencyAndStatusTransitions(t *testing.T) {
	repo := newMemoryRepo()
	pub := &memoryPublisher{}
	svc := newTestService(repo, pub)

	userID := "11111111-1111-1111-1111-111111111111"
	courseID := "550e8400-e29b-41d4-a716-446655440000"

	resp, err := svc.InitiatePayment(context.Background(), userID, domain.InitiatePaymentRequest{
		CourseID:      courseID,
		Amount:        150000,
		Currency:      "IDR",
		PaymentMethod: "qris",
	})
	if err != nil {
		t.Fatalf("initiate failed: %v", err)
	}

	// First webhook settles the payment and emits payment.succeeded.
	err = svc.HandleWebhook(context.Background(), domain.WebhookRequest{
		TransactionID: resp.TransactionID,
		ExternalRef:   "gw_001",
		Status:        "SETTLED",
	})
	if err != nil {
		t.Fatalf("first webhook failed: %v", err)
	}

	// Second identical webhook must be idempotent and MUST NOT emit a duplicate event.
	err = svc.HandleWebhook(context.Background(), domain.WebhookRequest{
		TransactionID: resp.TransactionID,
		ExternalRef:   "gw_001",
		Status:        "SETTLED",
	})
	if err != nil {
		t.Fatalf("duplicate webhook failed: %v", err)
	}

	// Even a late FAILED webhook after PAID must be ignored idempotently per PRD 5.3.
	err = svc.HandleWebhook(context.Background(), domain.WebhookRequest{
		TransactionID: resp.TransactionID,
		ExternalRef:   "gw_001",
		Status:        "FAILED",
	})
	if err != nil {
		t.Fatalf("late webhook after PAID should be idempotent, got %v", err)
	}

	events := pub.Events()
	if len(events) != 2 {
		t.Fatalf("expected exactly 2 events (initiated + succeeded), got %d", len(events))
	}
	if events[1].EventType != domain.EventPaymentSucceeded {
		t.Fatalf("expected payment.succeeded, got %s", events[1].EventType)
	}
	if events[1].Data.UserID != userID || events[1].Data.TransactionID != resp.TransactionID {
		t.Fatalf("unexpected event payload: %+v", events[1])
	}

	// Verify FAILED -> SETTLED transition is rejected.
	failedResp, err := svc.InitiatePayment(context.Background(), userID, domain.InitiatePaymentRequest{
		CourseID:      "660e8400-e29b-41d4-a716-446655440000",
		Amount:        99000,
		Currency:      "IDR",
		PaymentMethod: "va",
	})
	if err != nil {
		t.Fatalf("second initiate failed: %v", err)
	}

	if err := svc.HandleWebhook(context.Background(), domain.WebhookRequest{
		TransactionID: failedResp.TransactionID,
		Status:        "FAILED",
	}); err != nil {
		t.Fatalf("failed webhook error: %v", err)
	}

	err = svc.HandleWebhook(context.Background(), domain.WebhookRequest{
		TransactionID: failedResp.TransactionID,
		Status:        "SETTLED",
	})
	if !errors.Is(err, domain.ErrInvalidStatusTransition) {
		t.Fatalf("expected ErrInvalidStatusTransition for FAILED->PAID, got %v", err)
	}
}

func TestVerifyWebhookSignature(t *testing.T) {
	svc := newTestService(newMemoryRepo(), &memoryPublisher{})
	body := []byte(`{"transaction_id":"trx_123","external_ref":"gw_1","status":"SETTLED"}`)

	mac := hmac.New(sha256.New, []byte("test-secret-123"))
	mac.Write(body)
	sig := hex.EncodeToString(mac.Sum(nil))

	if !svc.VerifyWebhookSignature(body, sig) {
		t.Fatal("expected raw hex HMAC signature to be valid")
	}
	if !svc.VerifyWebhookSignature(body, "sha256="+sig) {
		t.Fatal("expected sha256= prefixed HMAC signature to be valid")
	}
	if svc.VerifyWebhookSignature(body, "deadbeef") {
		t.Fatal("expected invalid signature to fail")
	}
	if svc.VerifyWebhookSignature(body, "") {
		t.Fatal("expected empty signature to fail")
	}
}

func TestUpdateAndDeletePayment(t *testing.T) {
	repo := newMemoryRepo()
	pub := &memoryPublisher{}
	svc := newTestService(repo, pub)

	userID := "11111111-1111-1111-1111-111111111111"
	otherUser := "22222222-2222-2222-2222-222222222222"

	resp, err := svc.InitiatePayment(context.Background(), userID, domain.InitiatePaymentRequest{
		CourseID:      "550e8400-e29b-41d4-a716-446655440000",
		Amount:        150000,
		Currency:      "IDR",
		PaymentMethod: "qris",
	})
	if err != nil {
		t.Fatalf("initiate failed: %v", err)
	}

	// Update by another user -> ErrForbidden
	_, err = svc.UpdatePayment(context.Background(), otherUser, resp.TransactionID, domain.UpdatePaymentRequest{
		PaymentMethod: "va",
	})
	if !errors.Is(err, domain.ErrForbidden) {
		t.Fatalf("expected ErrForbidden for other user update, got %v", err)
	}

	// Update method and amount by owner -> succeeds
	newAmount := int64(200000)
	updated, err := svc.UpdatePayment(context.Background(), userID, resp.TransactionID, domain.UpdatePaymentRequest{
		PaymentMethod: "VA",
		Amount:        &newAmount,
	})
	if err != nil {
		t.Fatalf("update failed: %v", err)
	}
	if updated.PaymentMethod != "va" || updated.Amount != 200000 {
		t.Fatalf("unexpected updated fields: %+v", updated)
	}

	// Delete pending by owner -> succeeds
	delResp, err := svc.DeletePayment(context.Background(), userID, resp.TransactionID)
	if err != nil {
		t.Fatalf("delete failed: %v", err)
	}
	if !delResp.Deleted || delResp.TransactionID != resp.TransactionID {
		t.Fatalf("unexpected delete response: %+v", delResp)
	}

	// Verify deleted transaction returns ErrTransactionNotFound
	_, err = svc.VerifyPayment(context.Background(), userID, resp.TransactionID)
	if !errors.Is(err, domain.ErrTransactionNotFound) {
		t.Fatalf("expected ErrTransactionNotFound after delete, got %v", err)
	}

	// Paid transaction cannot be updated or deleted
	paidResp, err := svc.InitiatePayment(context.Background(), userID, domain.InitiatePaymentRequest{
		CourseID:      "660e8400-e29b-41d4-a716-446655440001",
		Amount:        120000,
		PaymentMethod: "qris",
	})
	if err != nil {
		t.Fatalf("second initiate failed: %v", err)
	}
	if err := svc.HandleWebhook(context.Background(), domain.WebhookRequest{
		TransactionID: paidResp.TransactionID,
		Status:        "SETTLED",
	}); err != nil {
		t.Fatalf("webhook failed: %v", err)
	}

	_, err = svc.UpdatePayment(context.Background(), userID, paidResp.TransactionID, domain.UpdatePaymentRequest{PaymentMethod: "card"})
	if !errors.Is(err, domain.ErrInvalidStatusTransition) {
		t.Fatalf("expected ErrInvalidStatusTransition on PAID update, got %v", err)
	}
	_, err = svc.DeletePayment(context.Background(), userID, paidResp.TransactionID)
	if !errors.Is(err, domain.ErrInvalidStatusTransition) {
		t.Fatalf("expected ErrInvalidStatusTransition on PAID delete, got %v", err)
	}
}
