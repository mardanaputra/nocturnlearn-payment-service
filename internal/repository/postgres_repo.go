package repository

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nocturnlearn/payment-service/internal/domain"
)

// TransactionRepository defines persistence operations for payment transactions.
type TransactionRepository interface {
	HasPaidTransaction(ctx context.Context, userID, courseID string) (bool, error)
	CreateTransaction(ctx context.Context, tx *domain.Transaction) error
	GetTransactionByID(ctx context.Context, id string) (*domain.Transaction, error)
	ListTransactionsByUser(ctx context.Context, userID string, limit int) ([]*domain.Transaction, error)
	UpdatePendingTransaction(ctx context.Context, id, paymentMethod string, amount int64, currency string) (*domain.Transaction, error)
	DeletePendingTransaction(ctx context.Context, id string) error
	TransitionStatus(
		ctx context.Context,
		id string,
		fromStatus domain.TransactionStatus,
		toStatus domain.TransactionStatus,
		externalRef *string,
		paidAt *time.Time,
	) (*domain.Transaction, bool, error)
	Ping(ctx context.Context) error
}

// PostgresRepository implements TransactionRepository using PostgreSQL via pgxpool.
type PostgresRepository struct {
	pool *pgxpool.Pool
}

// NewPostgresRepository connects to PostgreSQL and verifies connectivity.
func NewPostgresRepository(ctx context.Context, databaseURL string) (*PostgresRepository, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse database url: %w", err)
	}

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create pgx pool: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	return &PostgresRepository{pool: pool}, nil
}

// Close releases all pooled database connections.
func (r *PostgresRepository) Close() {
	r.pool.Close()
}

// Ping checks PostgreSQL health.
func (r *PostgresRepository) Ping(ctx context.Context) error {
	return r.pool.Ping(ctx)
}

// RunMigration executes an idempotent SQL migration file.
func (r *PostgresRepository) RunMigration(ctx context.Context, path string) error {
	sqlBytes, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read migration %s: %w", path, err)
	}
	if _, err := r.pool.Exec(ctx, string(sqlBytes)); err != nil {
		return fmt.Errorf("execute migration %s: %w", path, err)
	}
	return nil
}

// HasPaidTransaction returns true if the user already has a PAID transaction for the course.
func (r *PostgresRepository) HasPaidTransaction(ctx context.Context, userID, courseID string) (bool, error) {
	const query = `
		SELECT EXISTS (
			SELECT 1 FROM transactions
			WHERE user_id = $1 AND course_id = $2 AND status = $3
		)`
	var exists bool
	if err := r.pool.QueryRow(ctx, query, userID, courseID, string(domain.StatusPaid)).Scan(&exists); err != nil {
		return false, fmt.Errorf("check paid transaction: %w", err)
	}
	return exists, nil
}

// CreateTransaction inserts a new transaction row.
func (r *PostgresRepository) CreateTransaction(ctx context.Context, tx *domain.Transaction) error {
	const query = `
		INSERT INTO transactions (
			id, user_id, course_id, amount, currency, payment_method,
			status, payment_url, external_ref, paid_at, expires_at, created_at, updated_at
		) VALUES (
			$1, $2, $3, $4, $5, $6,
			$7, $8, $9, $10, $11, $12, $13
		)`
	_, err := r.pool.Exec(ctx, query,
		tx.ID,
		tx.UserID,
		tx.CourseID,
		tx.Amount,
		tx.Currency,
		tx.PaymentMethod,
		string(tx.Status),
		tx.PaymentURL,
		tx.ExternalRef,
		tx.PaidAt,
		tx.ExpiresAt,
		tx.CreatedAt,
		tx.UpdatedAt,
	)
	if err != nil {
		return fmt.Errorf("insert transaction: %w", err)
	}
	return nil
}

// GetTransactionByID fetches a transaction by its ID.
func (r *PostgresRepository) GetTransactionByID(ctx context.Context, id string) (*domain.Transaction, error) {
	const query = `
		SELECT id, user_id::text, course_id::text, amount, currency, payment_method,
		       status, COALESCE(payment_url, ''), external_ref, paid_at, expires_at, created_at, updated_at
		FROM transactions
		WHERE id = $1`
	row := r.pool.QueryRow(ctx, query, id)
	tx, err := scanTransaction(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.ErrTransactionNotFound
		}
		return nil, fmt.Errorf("get transaction by id: %w", err)
	}
	return tx, nil
}

// ListTransactionsByUser returns the most recent transactions for a given user.
func (r *PostgresRepository) ListTransactionsByUser(ctx context.Context, userID string, limit int) ([]*domain.Transaction, error) {
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	const query = `
		SELECT id, user_id::text, course_id::text, amount, currency, payment_method,
		       status, COALESCE(payment_url, ''), external_ref, paid_at, expires_at, created_at, updated_at
		FROM transactions
		WHERE user_id = $1
		ORDER BY created_at DESC
		LIMIT $2`
	rows, err := r.pool.Query(ctx, query, userID, limit)
	if err != nil {
		return nil, fmt.Errorf("list transactions by user: %w", err)
	}
	defer rows.Close()

	var result []*domain.Transaction
	for rows.Next() {
		tx, err := scanTransaction(rows)
		if err != nil {
			return nil, fmt.Errorf("scan transaction: %w", err)
		}
		result = append(result, tx)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate transactions: %w", err)
	}
	return result, nil
}

// UpdatePendingTransaction updates payment details while the transaction is still PENDING.
func (r *PostgresRepository) UpdatePendingTransaction(
	ctx context.Context,
	id, paymentMethod string,
	amount int64,
	currency string,
) (*domain.Transaction, error) {
	const query = `
		UPDATE transactions
		SET payment_method = $1,
		    amount = $2,
		    currency = $3,
		    updated_at = NOW()
		WHERE id = $4 AND status = $5
		RETURNING id, user_id::text, course_id::text, amount, currency, payment_method,
		          status, COALESCE(payment_url, ''), external_ref, paid_at, expires_at, created_at, updated_at`

	row := r.pool.QueryRow(ctx, query, paymentMethod, amount, currency, id, string(domain.StatusPending))
	tx, err := scanTransaction(row)
	if err == nil {
		return tx, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("update pending transaction: %w", err)
	}

	current, getErr := r.GetTransactionByID(ctx, id)
	if getErr != nil {
		return nil, getErr
	}
	return nil, fmt.Errorf("%w: cannot update transaction with status %s", domain.ErrInvalidStatusTransition, current.Status)
}

// DeletePendingTransaction deletes a transaction only while it is still PENDING.
func (r *PostgresRepository) DeletePendingTransaction(ctx context.Context, id string) error {
	const query = `DELETE FROM transactions WHERE id = $1 AND status = $2`
	tag, err := r.pool.Exec(ctx, query, id, string(domain.StatusPending))
	if err != nil {
		return fmt.Errorf("delete pending transaction: %w", err)
	}
	if tag.RowsAffected() > 0 {
		return nil
	}

	current, getErr := r.GetTransactionByID(ctx, id)
	if getErr != nil {
		return getErr
	}
	return fmt.Errorf("%w: cannot delete transaction with status %s", domain.ErrInvalidStatusTransition, current.Status)
}

// TransitionStatus atomically transitions a transaction from fromStatus to toStatus.
// Returns (updatedTx, true, nil) if the transition occurred, or (currentTx, false, nil) if already in another state.
func (r *PostgresRepository) TransitionStatus(
	ctx context.Context,
	id string,
	fromStatus domain.TransactionStatus,
	toStatus domain.TransactionStatus,
	externalRef *string,
	paidAt *time.Time,
) (*domain.Transaction, bool, error) {
	const query = `
		UPDATE transactions
		SET status = $1,
		    external_ref = COALESCE($2, external_ref),
		    paid_at = COALESCE($3, paid_at),
		    updated_at = NOW()
		WHERE id = $4 AND status = $5
		RETURNING id, user_id::text, course_id::text, amount, currency, payment_method,
		          status, COALESCE(payment_url, ''), external_ref, paid_at, expires_at, created_at, updated_at`

	row := r.pool.QueryRow(ctx, query, string(toStatus), externalRef, paidAt, id, string(fromStatus))
	tx, err := scanTransaction(row)
	if err == nil {
		return tx, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, false, fmt.Errorf("transition transaction status: %w", err)
	}

	current, getErr := r.GetTransactionByID(ctx, id)
	if getErr != nil {
		return nil, false, getErr
	}
	return current, false, nil
}

func scanTransaction(row pgx.Row) (*domain.Transaction, error) {
	var tx domain.Transaction
	var status string
	err := row.Scan(
		&tx.ID,
		&tx.UserID,
		&tx.CourseID,
		&tx.Amount,
		&tx.Currency,
		&tx.PaymentMethod,
		&status,
		&tx.PaymentURL,
		&tx.ExternalRef,
		&tx.PaidAt,
		&tx.ExpiresAt,
		&tx.CreatedAt,
		&tx.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	tx.Status = domain.TransactionStatus(status)
	return &tx, nil
}
