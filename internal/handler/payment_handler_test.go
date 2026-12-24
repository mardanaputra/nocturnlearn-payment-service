package handler

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/golang-jwt/jwt/v5"
	"github.com/nocturnlearn/payment-service/internal/domain"
	"github.com/nocturnlearn/payment-service/internal/service"
)

type stubRepo struct {
	mu           sync.Mutex
	transactions map[string]*domain.Transaction
}

func newStubRepo() *stubRepo {
	return &stubRepo{transactions: make(map[string]*domain.Transaction)}
}

func (s *stubRepo) HasPaidTransaction(_ context.Context, userID, courseID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, tx := range s.transactions {
		if tx.UserID == userID && tx.CourseID == courseID && tx.Status == domain.StatusPaid {
			return true, nil
		}
	}
	return false, nil
}

func (s *stubRepo) CreateTransaction(_ context.Context, tx *domain.Transaction) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := *tx
	s.transactions[tx.ID] = &cp
	return nil
}

func (s *stubRepo) GetTransactionByID(_ context.Context, id string) (*domain.Transaction, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, ok := s.transactions[id]
	if !ok {
		return nil, domain.ErrTransactionNotFound
	}
	cp := *tx
	return &cp, nil
}

func (s *stubRepo) ListTransactionsByUser(_ context.Context, userID string, limit int) ([]*domain.Transaction, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*domain.Transaction
	for _, tx := range s.transactions {
		if tx.UserID == userID {
			cp := *tx
			out = append(out, &cp)
			if limit > 0 && len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (s *stubRepo) UpdatePendingTransaction(
	_ context.Context,
	id, paymentMethod string,
	amount int64,
	currency string,
) (*domain.Transaction, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, ok := s.transactions[id]
	if !ok {
		return nil, domain.ErrTransactionNotFound
	}
	if tx.Status != domain.StatusPending {
		return nil, domain.ErrInvalidStatusTransition
	}
	tx.PaymentMethod = paymentMethod
	tx.Amount = amount
	tx.Currency = currency
	cp := *tx
	return &cp, nil
}

func (s *stubRepo) DeletePendingTransaction(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, ok := s.transactions[id]
	if !ok {
		return domain.ErrTransactionNotFound
	}
	if tx.Status != domain.StatusPending {
		return domain.ErrInvalidStatusTransition
	}
	delete(s.transactions, id)
	return nil
}

func (s *stubRepo) TransitionStatus(
	_ context.Context,
	id string,
	fromStatus, toStatus domain.TransactionStatus,
	externalRef *string,
	paidAt *time.Time,
) (*domain.Transaction, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, ok := s.transactions[id]
	if !ok {
		return nil, false, domain.ErrTransactionNotFound
	}
	if tx.Status != fromStatus {
		cp := *tx
		return &cp, false, nil
	}
	tx.Status = toStatus
	tx.ExternalRef = externalRef
	tx.PaidAt = paidAt
	cp := *tx
	return &cp, true, nil
}

func (s *stubRepo) Ping(_ context.Context) error { return nil }

type stubPub struct {
	events []domain.PaymentEvent
}

func (p *stubPub) Publish(_ context.Context, event domain.PaymentEvent) error {
	p.events = append(p.events, event)
	return nil
}
func (p *stubPub) Ping(_ context.Context) error { return nil }
func (p *stubPub) Close()                       {}

func signTestJWT(t *testing.T, secret, sub string) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.RegisteredClaims{
		Subject:   sub,
		ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
	})
	signed, err := tok.SignedString([]byte(secret))
	if err != nil {
		t.Fatalf("sign jwt: %v", err)
	}
	return signed
}

func TestPaymentEndpoints_EndToEndHandler(t *testing.T) {
	const jwtSecret = "jwt-secret"
	const webhookSecret = "webhook-secret"
	const userID = "11111111-1111-1111-1111-111111111111"

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	repo := newStubRepo()
	pub := &stubPub{}
	svc := service.NewPaymentService(repo, pub, service.PaymentServiceConfig{
		BaseURL:       "http://localhost:8080",
		WebhookSecret: webhookSecret,
		IsDevelopment: true,
	}, logger)
	h := NewPaymentHandler(svc, true, logger)
	healthH := NewHealthHandler(svc)

	r := chi.NewRouter()
	r.Route("/api/v1", func(r chi.Router) {
		r.Get("/health", healthH.HealthCheck)
		r.Post("/payments/webhook", h.HandleWebhook)
		r.Group(func(r chi.Router) {
			r.Use(SupabaseJWTAuth(jwtSecret))
			r.Post("/payments/initiate", h.InitiatePayment)
			r.Get("/payments/{transaction_id}/verify", h.VerifyPayment)
		})
	})

	// 1. Unauthorized without JWT
	req := httptest.NewRequest(http.MethodPost, "/api/v1/payments/initiate", bytes.NewBufferString(`{}`))
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", rec.Code)
	}

	// 2. Initiate with valid JWT
	token := signTestJWT(t, jwtSecret, userID)
	initBody := `{"course_id":"550e8400-e29b-41d4-a716-446655440000","amount":150000,"currency":"IDR","payment_method":"qris"}`
	req = httptest.NewRequest(http.MethodPost, "/api/v1/payments/initiate", bytes.NewBufferString(initBody))
	req.Header.Set("Authorization", "Bearer "+token)
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201 on initiate, got %d: %s", rec.Code, rec.Body.String())
	}

	var initResp domain.InitiatePaymentResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &initResp); err != nil {
		t.Fatalf("unmarshal initiate response: %v", err)
	}

	// 3. Signed webhook settles transaction
	whPayload, _ := json.Marshal(domain.WebhookRequest{
		TransactionID: initResp.TransactionID,
		ExternalRef:   "gw_abc123",
		Status:        "SETTLED",
	})
	mac := hmac.New(sha256.New, []byte(webhookSecret))
	mac.Write(whPayload)
	sig := hex.EncodeToString(mac.Sum(nil))

	req = httptest.NewRequest(http.MethodPost, "/api/v1/payments/webhook", bytes.NewReader(whPayload))
	req.Header.Set("X-Webhook-Signature", sig)
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on signed webhook, got %d: %s", rec.Code, rec.Body.String())
	}

	// 4. Verify returns PAID
	req = httptest.NewRequest(http.MethodGet, "/api/v1/payments/"+initResp.TransactionID+"/verify", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on verify, got %d: %s", rec.Code, rec.Body.String())
	}

	var verifyResp domain.VerifyPaymentResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &verifyResp); err != nil {
		t.Fatalf("unmarshal verify response: %v", err)
	}
	if verifyResp.Status != domain.StatusPaid {
		t.Fatalf("expected PAID status, got %s", verifyResp.Status)
	}
}

func TestUIAndDevEndpoints(t *testing.T) {
	const jwtSecret = "jwt-secret"
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	repo := newStubRepo()
	pub := &stubPub{}
	svc := service.NewPaymentService(repo, pub, service.PaymentServiceConfig{
		BaseURL:       "http://localhost:8080",
		WebhookSecret: "wh-secret",
		IsDevelopment: true,
	}, logger)

	h := NewPaymentHandler(svc, true, logger)
	uiH := NewUIHandler(svc, jwtSecret, true, logger)

	r := chi.NewRouter()
	r.Get("/", uiH.ServeDashboard)
	r.Post("/api/v1/dev/token", uiH.GenerateDevToken)
	r.Post("/api/v1/dev/simulate-webhook", uiH.SimulateWebhook)
	r.Get("/mock-pay/{transaction_id}", h.MockPayPage)
	r.Group(func(r chi.Router) {
		r.Use(SupabaseJWTAuth(jwtSecret))
		r.Get("/api/v1/payments", h.ListPayments)
		r.Post("/api/v1/payments/initiate", h.InitiatePayment)
	})

	// 1. Dashboard HTML
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Nocturnlearn Payment Console") {
		t.Fatalf("expected dashboard HTML, got %d", rec.Code)
	}

	// 2. Generate Dev JWT
	req = httptest.NewRequest(http.MethodPost, "/api/v1/dev/token", bytes.NewBufferString(`{}`))
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on dev token, got %d", rec.Code)
	}
	var tokResp struct {
		Token string `json:"token"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &tokResp)

	// 3. Initiate and view MockPay HTML + ListPayments
	req = httptest.NewRequest(http.MethodPost, "/api/v1/payments/initiate",
		bytes.NewBufferString(`{"course_id":"550e8400-e29b-41d4-a716-446655440000","amount":150000,"payment_method":"qris"}`))
	req.Header.Set("Authorization", "Bearer "+tokResp.Token)
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201 on initiate, got %d", rec.Code)
	}
	var initResp domain.InitiatePaymentResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &initResp)

	req = httptest.NewRequest(http.MethodGet, "/mock-pay/"+initResp.TransactionID, nil)
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "DEV MOCK GATEWAY") {
		t.Fatalf("expected mock pay HTML, got %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/payments", nil)
	req.Header.Set("Authorization", "Bearer "+tokResp.Token)
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), initResp.TransactionID) {
		t.Fatalf("expected transaction in list, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestCRUDMethodsAndProtocolInfo(t *testing.T) {
	const jwtSecret = "jwt-secret"
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	repo := newStubRepo()
	pub := &stubPub{}
	svc := service.NewPaymentService(repo, pub, service.PaymentServiceConfig{
		BaseURL:       "http://localhost:8080",
		WebhookSecret: "wh-secret",
		IsDevelopment: true,
	}, logger)

	h := NewPaymentHandler(svc, true, logger)
	healthH := NewHealthHandler(svc)

	r := chi.NewRouter()
	r.Use(StructuredLogger(logger))
	r.Get("/api/v1/protocol", healthH.ProtocolInfo)
	r.Group(func(r chi.Router) {
		r.Use(SupabaseJWTAuth(jwtSecret))
		r.Post("/api/v1/payments/initiate", h.InitiatePayment)
		r.Put("/api/v1/payments/{transaction_id}", h.UpdatePayment)
		r.Patch("/api/v1/payments/{transaction_id}", h.UpdatePayment)
		r.Delete("/api/v1/payments/{transaction_id}", h.DeletePayment)
		r.Get("/api/v1/payments/{transaction_id}/verify", h.VerifyPayment)
	})

	// 1. Protocol endpoint reports HTTP/1.0 when requested with HTTP/1.0
	req := httptest.NewRequest(http.MethodGet, "/api/v1/protocol", nil)
	req.Proto = "HTTP/1.0"
	req.ProtoMajor = 1
	req.ProtoMinor = 0
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("X-HTTP-Protocol") != "HTTP/1.0" {
		t.Fatalf("expected HTTP/1.0 protocol header, got %d header=%q", rec.Code, rec.Header().Get("X-HTTP-Protocol"))
	}

	token := signTestJWT(t, jwtSecret, "11111111-1111-1111-1111-111111111111")

	// 2. POST initiate
	req = httptest.NewRequest(http.MethodPost, "/api/v1/payments/initiate",
		bytes.NewBufferString(`{"course_id":"550e8400-e29b-41d4-a716-446655440000","amount":150000,"payment_method":"qris"}`))
	req.Header.Set("Authorization", "Bearer "+token)
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d", rec.Code)
	}
	var initResp domain.InitiatePaymentResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &initResp)

	// 3. PATCH update payment_method
	req = httptest.NewRequest(http.MethodPatch, "/api/v1/payments/"+initResp.TransactionID,
		bytes.NewBufferString(`{"payment_method":"va"}`))
	req.Header.Set("Authorization", "Bearer "+token)
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"payment_method":"va"`) {
		t.Fatalf("expected 200 with updated method va, got %d: %s", rec.Code, rec.Body.String())
	}

	// 4. PUT update amount
	req = httptest.NewRequest(http.MethodPut, "/api/v1/payments/"+initResp.TransactionID,
		bytes.NewBufferString(`{"amount":225000}`))
	req.Header.Set("Authorization", "Bearer "+token)
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"amount":225000`) {
		t.Fatalf("expected 200 with updated amount 225000, got %d: %s", rec.Code, rec.Body.String())
	}

	// 5. DELETE pending transaction
	req = httptest.NewRequest(http.MethodDelete, "/api/v1/payments/"+initResp.TransactionID, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"deleted":true`) {
		t.Fatalf("expected 200 deleted=true, got %d: %s", rec.Code, rec.Body.String())
	}

	// 6. GET verify after delete -> 404
	req = httptest.NewRequest(http.MethodGet, "/api/v1/payments/"+initResp.TransactionID+"/verify", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 after delete, got %d", rec.Code)
	}
}
