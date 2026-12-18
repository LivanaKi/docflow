package domain

import "errors"

var (
	ErrNotFound            = errors.New("conversion not found")
	ErrInvalidInput        = errors.New("invalid input")
	ErrInvalidTransition   = errors.New("invalid status transition")
	ErrIdempotencyConflict = errors.New("idempotency key already used with different input") // нова
)
