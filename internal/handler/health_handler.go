package handler

import (
	"net/http"

	"github.com/nocturnlearn/payment-service/internal/service"
)

// HealthHandler reports service and dependency readiness.
type HealthHandler struct {
	svc *service.PaymentService
}

// NewHealthHandler creates a HealthHandler.
func NewHealthHandler(svc *service.PaymentService) *HealthHandler {
	return &HealthHandler{svc: svc}
}

// HealthCheck handles GET /api/v1/health.
func (h *HealthHandler) HealthCheck(w http.ResponseWriter, r *http.Request) {
	deps := h.svc.CheckDependencies(r.Context())

	overallStatus := "ok"
	httpCode := http.StatusOK
	for _, state := range deps {
		if state != "up" {
			overallStatus = "degraded"
			httpCode = http.StatusServiceUnavailable
			break
		}
	}

	writeJSON(w, httpCode, map[string]any{
		"status":   overallStatus,
		"services": deps,
	})
}
