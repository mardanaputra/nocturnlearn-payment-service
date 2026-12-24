package repository

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/nocturnlearn/payment-service/internal/domain"
)

// EnrollmentRepository syncs course enrollments to the LMS database (Supabase).
type EnrollmentRepository interface {
	UpsertEnrollment(ctx context.Context, payload domain.EnrollmentUpsertPayload) error
}

// SupabaseRepository calls the Supabase PostgREST API to upsert enrollments.
type SupabaseRepository struct {
	baseURL        string
	serviceRoleKey string
	httpClient     *http.Client
	mockMode       bool
	logger         *slog.Logger
}

// NewSupabaseRepository constructs a SupabaseRepository.
// In development mode with a placeholder SUPABASE_URL, it logs and simulates upserts
// so local Docker verification succeeds without external credentials.
func NewSupabaseRepository(baseURL, serviceRoleKey string, isDev bool, logger *slog.Logger) *SupabaseRepository {
	trimmed := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	isPlaceholder := trimmed == "" || strings.Contains(trimmed, "your-project.supabase.co")

	return &SupabaseRepository{
		baseURL:        trimmed,
		serviceRoleKey: strings.TrimSpace(serviceRoleKey),
		httpClient:     &http.Client{Timeout: 10 * time.Second},
		mockMode:       isDev && isPlaceholder,
		logger:         logger,
	}
}

// UpsertEnrollment upserts an ACTIVE enrollment record in Supabase via REST API.
func (r *SupabaseRepository) UpsertEnrollment(ctx context.Context, payload domain.EnrollmentUpsertPayload) error {
	if r.mockMode {
		r.logger.Info("development mode: simulated Supabase enrollment upsert",
			"user_id", payload.UserID,
			"course_id", payload.CourseID,
			"transaction_id", payload.TransactionID,
			"status", payload.Status,
		)
		return nil
	}

	if r.baseURL == "" || r.serviceRoleKey == "" {
		return fmt.Errorf("supabase url or service role key is not configured")
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal enrollment payload: %w", err)
	}

	endpoint := fmt.Sprintf("%s/rest/v1/enrollments?on_conflict=user_id,course_id", r.baseURL)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build supabase request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("apikey", r.serviceRoleKey)
	req.Header.Set("Authorization", "Bearer "+r.serviceRoleKey)
	req.Header.Set("Prefer", "resolution=merge-duplicates")

	resp, err := r.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("supabase request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusNoContent {
		respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		msg := strings.TrimSpace(string(respBody))
		if resp.StatusCode >= 400 && resp.StatusCode < 500 &&
			resp.StatusCode != http.StatusRequestTimeout &&
			resp.StatusCode != http.StatusTooManyRequests {
			return fmt.Errorf("%w: supabase returned status %d: %s", domain.ErrPermanentEventFailure, resp.StatusCode, msg)
		}
		return fmt.Errorf("supabase returned status %d: %s", resp.StatusCode, msg)
	}

	return nil
}
