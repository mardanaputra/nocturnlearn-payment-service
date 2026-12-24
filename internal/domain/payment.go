package domain

import "time"

// TransactionStatus represents the lifecycle state of a payment transaction.
type TransactionStatus string

const (
	StatusPending TransactionStatus = "PENDING"
	StatusPaid    TransactionStatus = "PAID"
	StatusFailed  TransactionStatus = "FAILED"
	StatusExpired TransactionStatus = "EXPIRED"
)

// EventType represents the Redpanda event types emitted by the payment service.
type EventType string

const (
	EventPaymentInitiated EventType = "payment.initiated"
	EventPaymentSucceeded EventType = "payment.succeeded"
	EventPaymentFailed    EventType = "payment.failed"
)

const CurrentEventVersion = "1.0"

// Transaction models a row in the transactions table.
type Transaction struct {
	ID            string            `json:"transaction_id"`
	UserID        string            `json:"user_id"`
	CourseID      string            `json:"course_id"`
	Amount        int64             `json:"amount"`
	Currency      string            `json:"currency"`
	PaymentMethod string            `json:"payment_method"`
	Status        TransactionStatus `json:"status"`
	PaymentURL    string            `json:"payment_url"`
	ExternalRef   *string           `json:"external_ref,omitempty"`
	PaidAt        *time.Time        `json:"paid_at,omitempty"`
	ExpiresAt     time.Time         `json:"expires_at"`
	CreatedAt     time.Time         `json:"created_at"`
	UpdatedAt     time.Time         `json:"updated_at"`
}

// InitiatePaymentRequest is the payload for POST /api/v1/payments/initiate.
type InitiatePaymentRequest struct {
	UserID        string `json:"user_id,omitempty"`
	CourseID      string `json:"course_id"`
	Amount        int64  `json:"amount"`
	Currency      string `json:"currency"`
	PaymentMethod string `json:"payment_method"`
}

// InitiatePaymentResponse is the 201 response for POST /api/v1/payments/initiate.
type InitiatePaymentResponse struct {
	TransactionID string            `json:"transaction_id"`
	Status        TransactionStatus `json:"status"`
	PaymentURL    string            `json:"payment_url"`
	ExpiresAt     time.Time         `json:"expires_at"`
}

// UpdatePaymentRequest is the payload for PUT/PATCH /api/v1/payments/{transaction_id}.
type UpdatePaymentRequest struct {
	PaymentMethod string `json:"payment_method,omitempty"`
	Amount        *int64 `json:"amount,omitempty"`
	Currency      string `json:"currency,omitempty"`
}

// DeletePaymentResponse is the 200 response for DELETE /api/v1/payments/{transaction_id}.
type DeletePaymentResponse struct {
	Deleted       bool   `json:"deleted"`
	TransactionID string `json:"transaction_id"`
}

// VerifyPaymentResponse is the 200 response for GET /api/v1/payments/{transaction_id}/verify.
type VerifyPaymentResponse struct {
	TransactionID string            `json:"transaction_id"`
	CourseID      string            `json:"course_id"`
	Status        TransactionStatus `json:"status"`
	PaidAt        *time.Time        `json:"paid_at,omitempty"`
}

// WebhookRequest is the callback payload for POST /api/v1/payments/webhook.
type WebhookRequest struct {
	TransactionID string `json:"transaction_id"`
	ExternalRef   string `json:"external_ref"`
	Status        string `json:"status"`
}

// WebhookResponse is the 200 response for POST /api/v1/payments/webhook.
type WebhookResponse struct {
	Received bool `json:"received"`
}

// PaymentEvent is the Redpanda message envelope for payment events.
type PaymentEvent struct {
	EventID      string           `json:"event_id"`
	EventType    EventType        `json:"event_type"`
	EventVersion string           `json:"event_version"`
	OccurredAt   time.Time        `json:"occurred_at"`
	Data         PaymentEventData `json:"data"`
}

// PaymentEventData holds the transaction snapshot published to Redpanda.
type PaymentEventData struct {
	TransactionID string `json:"transaction_id"`
	UserID        string `json:"user_id"`
	CourseID      string `json:"course_id"`
	Amount        int64  `json:"amount"`
	Currency      string `json:"currency"`
	PaymentMethod string `json:"payment_method"`
}

// EnrollmentUpsertPayload is sent to Supabase REST API on payment.succeeded.
type EnrollmentUpsertPayload struct {
	UserID        string    `json:"user_id"`
	CourseID      string    `json:"course_id"`
	TransactionID string    `json:"transaction_id"`
	Status        string    `json:"status"`
	EnrolledAt    time.Time `json:"enrolled_at"`
}
