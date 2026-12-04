package handler

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/nocturnlearn/payment-service/internal/domain"
	"github.com/nocturnlearn/payment-service/internal/service"
	"github.com/nocturnlearn/payment-service/internal/ui"
)

// UIHandler serves the embedded Payment Console UI and development-only simulation helpers.
type UIHandler struct {
	svc       *service.PaymentService
	jwtSecret string
	isDev     bool
	logger    *slog.Logger
}

// NewUIHandler creates a UIHandler.
func NewUIHandler(svc *service.PaymentService, jwtSecret string, isDev bool, logger *slog.Logger) *UIHandler {
	return &UIHandler{
		svc:       svc,
		jwtSecret: jwtSecret,
		isDev:     isDev,
		logger:    logger,
	}
}

// ServeDashboard serves GET / with the Nocturnlearn Payment Console HTML.
func (h *UIHandler) ServeDashboard(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(ui.IndexHTML())
}

// GenerateDevToken handles POST /api/v1/dev/token in development mode.
func (h *UIHandler) GenerateDevToken(w http.ResponseWriter, r *http.Request) {
	if !h.isDev {
		writeError(w, http.StatusNotFound, "not found")
		return
	}
	if strings.TrimSpace(h.jwtSecret) == "" {
		writeError(w, http.StatusInternalServerError, "SUPABASE_JWT_SECRET is not configured")
		return
	}

	var req struct {
		UserID string `json:"user_id"`
	}
	_ = json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&req)

	userID := strings.TrimSpace(req.UserID)
	if userID == "" {
		userID = "11111111-1111-1111-1111-111111111111"
	}
	if _, err := uuid.Parse(userID); err != nil {
		writeError(w, http.StatusBadRequest, "user_id must be a valid UUID")
		return
	}

	now := time.Now().UTC()
	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.RegisteredClaims{
		Subject:   userID,
		IssuedAt:  jwt.NewNumericDate(now),
		ExpiresAt: jwt.NewNumericDate(now.Add(24 * time.Hour)),
	})
	signed, err := tok.SignedString([]byte(h.jwtSecret))
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to sign dev token")
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{
		"token":   signed,
		"user_id": userID,
	})
}

// SimulateWebhook handles POST /api/v1/dev/simulate-webhook in development mode.
func (h *UIHandler) SimulateWebhook(w http.ResponseWriter, r *http.Request) {
	if !h.isDev {
		writeError(w, http.StatusNotFound, "not found")
		return
	}

	var req domain.WebhookRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	if err := h.svc.HandleWebhook(r.Context(), req); err != nil {
		(&PaymentHandler{svc: h.svc, isDev: h.isDev, logger: h.logger}).handleServiceError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"received":  true,
		"simulated": true,
	})
}
