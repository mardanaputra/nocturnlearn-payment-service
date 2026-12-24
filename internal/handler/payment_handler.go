package handler

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/nocturnlearn/payment-service/internal/domain"
	"github.com/nocturnlearn/payment-service/internal/service"
	"github.com/nocturnlearn/payment-service/internal/ui"
)

// PaymentHandler handles REST endpoints for initiating, verifying, and receiving payment webhooks.
type PaymentHandler struct {
	svc    *service.PaymentService
	isDev  bool
	logger *slog.Logger
}

// NewPaymentHandler creates a PaymentHandler.
func NewPaymentHandler(svc *service.PaymentService, isDev bool, logger *slog.Logger) *PaymentHandler {
	return &PaymentHandler{
		svc:    svc,
		isDev:  isDev,
		logger: logger,
	}
}

// InitiatePayment handles POST /api/v1/payments/initiate.
func (h *PaymentHandler) InitiatePayment(w http.ResponseWriter, r *http.Request) {
	userID, ok := UserIDFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "unauthorized")
		return
	}

	var req domain.InitiatePaymentRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	resp, err := h.svc.InitiatePayment(r.Context(), userID, req)
	if err != nil {
		h.handleServiceError(w, err)
		return
	}

	writeJSON(w, http.StatusCreated, resp)
}

// VerifyPayment handles GET /api/v1/payments/{transaction_id}/verify.
func (h *PaymentHandler) VerifyPayment(w http.ResponseWriter, r *http.Request) {
	userID, ok := UserIDFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "unauthorized")
		return
	}

	txID := chi.URLParam(r, "transaction_id")
	resp, err := h.svc.VerifyPayment(r.Context(), userID, txID)
	if err != nil {
		h.handleServiceError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, resp)
}

// ListPayments handles GET /api/v1/payments for the authenticated user.
func (h *PaymentHandler) ListPayments(w http.ResponseWriter, r *http.Request) {
	userID, ok := UserIDFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "unauthorized")
		return
	}

	items, err := h.svc.ListUserTransactions(r.Context(), userID, 25)
	if err != nil {
		h.handleServiceError(w, err)
		return
	}
	if items == nil {
		items = []*domain.Transaction{}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"transactions": items,
	})
}

// UpdatePayment handles PUT/PATCH /api/v1/payments/{transaction_id}.
func (h *PaymentHandler) UpdatePayment(w http.ResponseWriter, r *http.Request) {
	userID, ok := UserIDFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "unauthorized")
		return
	}

	txID := chi.URLParam(r, "transaction_id")
	var req domain.UpdatePaymentRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	updated, err := h.svc.UpdatePayment(r.Context(), userID, txID, req)
	if err != nil {
		h.handleServiceError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, updated)
}

// DeletePayment handles DELETE /api/v1/payments/{transaction_id}.
func (h *PaymentHandler) DeletePayment(w http.ResponseWriter, r *http.Request) {
	userID, ok := UserIDFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "unauthorized")
		return
	}

	txID := chi.URLParam(r, "transaction_id")
	resp, err := h.svc.DeletePayment(r.Context(), userID, txID)
	if err != nil {
		h.handleServiceError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, resp)
}

// HandleWebhook handles POST /api/v1/payments/webhook.
func (h *PaymentHandler) HandleWebhook(w http.ResponseWriter, r *http.Request) {
	rawBody, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		writeError(w, http.StatusBadRequest, "failed to read request body")
		return
	}

	signature := r.Header.Get("X-Webhook-Signature")
	if !h.svc.VerifyWebhookSignature(rawBody, signature) {
		writeError(w, http.StatusUnauthorized, "invalid webhook signature")
		return
	}

	var req domain.WebhookRequest
	if err := json.Unmarshal(rawBody, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid webhook payload")
		return
	}

	if err := h.svc.HandleWebhook(r.Context(), req); err != nil {
		h.handleServiceError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, domain.WebhookResponse{Received: true})
}

// MockPayPage handles GET /mock-pay/{transaction_id} in development mode.
func (h *PaymentHandler) MockPayPage(w http.ResponseWriter, r *http.Request) {
	if !h.isDev {
		writeError(w, http.StatusNotFound, "not found")
		return
	}

	txID := chi.URLParam(r, "transaction_id")
	tx, err := h.svc.GetMockTransaction(r.Context(), txID)
	if err != nil {
		h.handleServiceError(w, err)
		return
	}

	if strings.Contains(r.Header.Get("Accept"), "application/json") || r.URL.Query().Get("format") == "json" {
		writeJSON(w, http.StatusOK, map[string]any{
			"mode":           "development_mock_gateway",
			"transaction_id": tx.ID,
			"course_id":      tx.CourseID,
			"amount":         tx.Amount,
			"currency":       tx.Currency,
			"payment_method": tx.PaymentMethod,
			"status":         tx.Status,
			"expires_at":     tx.ExpiresAt,
			"hint":           "Send signed POST /api/v1/payments/webhook with status SETTLED to complete payment",
		})
		return
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := ui.RenderMockPay(w, ui.MockPayViewData{
		TransactionID: tx.ID,
		CourseID:      tx.CourseID,
		Amount:        tx.Amount,
		Currency:      tx.Currency,
		PaymentMethod: strings.ToUpper(tx.PaymentMethod),
		Status:        string(tx.Status),
		ExpiresAt:     tx.ExpiresAt.Format(time.RFC3339),
	}); err != nil {
		h.logger.Error("failed to render mock pay page", "err", err)
	}
}

func (h *PaymentHandler) handleServiceError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, domain.ErrInvalidInput):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, domain.ErrUnauthorized), errors.Is(err, domain.ErrInvalidSignature):
		writeError(w, http.StatusUnauthorized, err.Error())
	case errors.Is(err, domain.ErrForbidden):
		writeError(w, http.StatusForbidden, err.Error())
	case errors.Is(err, domain.ErrTransactionNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, domain.ErrAlreadyPaid), errors.Is(err, domain.ErrInvalidStatusTransition), errors.Is(err, domain.ErrTransactionExpired):
		writeError(w, http.StatusConflict, err.Error())
	default:
		h.logger.Error("unexpected service error", "err", err)
		writeError(w, http.StatusInternalServerError, "internal server error")
	}
}
