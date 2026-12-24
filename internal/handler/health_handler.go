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
		"protocol": r.Proto,
		"services": deps,
	})
}

// ProtocolInfo handles GET /api/v1/protocol to inspect HTTP/1.0, HTTP/1.1, or HTTP/2.0 (h2c) negotiation.
func (h *HealthHandler) ProtocolInfo(w http.ResponseWriter, r *http.Request) {
	connHeader := r.Header.Get("Connection")
	if connHeader == "" && r.ProtoMajor == 1 && r.ProtoMinor == 0 {
		connHeader = "close (HTTP/1.0 default non-persistent)"
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"protocol":           r.Proto,
		"proto_major":        r.ProtoMajor,
		"proto_minor":        r.ProtoMinor,
		"multiplexing":       r.ProtoMajor >= 2,
		"connection_header":  connHeader,
		"tls":                r.TLS != nil,
		"http2_h2c_enabled":  true,
		"client_remote_addr": r.RemoteAddr,
	})
}
