package repository

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/nocturnlearn/payment-service/internal/domain"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestSupabaseRepository_UpsertEnrollment(t *testing.T) {
	var capturedPath string
	var capturedQuery string
	var capturedAPIKey string
	var capturedAuth string
	var capturedPrefer string
	var capturedPayload domain.EnrollmentUpsertPayload

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	repo := NewSupabaseRepository("https://example.supabase.co", "service-role-secret", false, logger)
	repo.httpClient = &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			capturedPath = r.URL.Path
			capturedQuery = r.URL.RawQuery
			capturedAPIKey = r.Header.Get("apikey")
			capturedAuth = r.Header.Get("Authorization")
			capturedPrefer = r.Header.Get("Prefer")
			_ = json.NewDecoder(r.Body).Decode(&capturedPayload)
			return &http.Response{
				StatusCode: http.StatusCreated,
				Body:       io.NopCloser(bytes.NewReader(nil)),
				Header:     make(http.Header),
			}, nil
		}),
	}

	err := repo.UpsertEnrollment(context.Background(), domain.EnrollmentUpsertPayload{
		UserID:        "11111111-1111-1111-1111-111111111111",
		CourseID:      "550e8400-e29b-41d4-a716-446655440000",
		TransactionID: "trx_123",
		Status:        "ACTIVE",
		EnrolledAt:    time.Date(2026, 12, 4, 23, 10, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if capturedPath != "/rest/v1/enrollments" || capturedQuery != "on_conflict=user_id,course_id" {
		t.Fatalf("unexpected endpoint: %s?%s", capturedPath, capturedQuery)
	}
	if capturedAPIKey != "service-role-secret" || capturedAuth != "Bearer service-role-secret" {
		t.Fatalf("unexpected auth headers: apikey=%q auth=%q", capturedAPIKey, capturedAuth)
	}
	if capturedPrefer != "resolution=merge-duplicates" {
		t.Fatalf("unexpected Prefer header: %q", capturedPrefer)
	}
	if capturedPayload.TransactionID != "trx_123" || capturedPayload.Status != "ACTIVE" {
		t.Fatalf("unexpected payload: %+v", capturedPayload)
	}
}
