package domain

import "errors"

var (
	ErrInvalidInput            = errors.New("invalid input")
	ErrUnauthorized            = errors.New("unauthorized")
	ErrForbidden               = errors.New("forbidden")
	ErrTransactionNotFound     = errors.New("transaction not found")
	ErrAlreadyPaid             = errors.New("course already paid by this user")
	ErrInvalidSignature        = errors.New("invalid webhook signature")
	ErrInvalidStatusTransition = errors.New("invalid transaction status transition")
	ErrTransactionExpired      = errors.New("transaction has expired")
	ErrPermanentEventFailure   = errors.New("permanent event processing error")
)
