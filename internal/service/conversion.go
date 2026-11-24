// Package service contains the application use cases. It depends only on
// the domain and on small interfaces that adapters implement.
package service

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/LivanaKi/docflow/internal/domain"
)

// Repository is declared here, by the consumer, not in the storage package.
type Repository interface {
	CreateWithEvent(ctx context.Context, c domain.Conversion, msg domain.OutboxMessage) (domain.Conversion, error)
	Get(ctx context.Context, id string) (domain.Conversion, error)
}

type Conversions struct {
	repo  Repository
	now   func() time.Time
	newID func() string
}

func NewConversions(repo Repository) *Conversions {
	return &Conversions{
		repo:  repo,
		now:   time.Now,
		newID: randomID,
	}
}

// randomID — ваш generateID з хендлера, без повернення помилки:
// crypto/rand.Read у сучасному Go не повертає помилок на підтримуваних платформах.
func randomID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func (s *Conversions) Create(ctx context.Context, sourceURL, targetFormat, idempotencyKey string) (domain.Conversion, error) {
	if strings.TrimSpace(idempotencyKey) == "" {
		return domain.Conversion{}, fmt.Errorf("%w: idempotency_key is required", domain.ErrInvalidInput)
	}

	c, err := domain.NewConversion(s.newID(), idempotencyKey, sourceURL, targetFormat, s.now().UTC())
	if err != nil {
		return domain.Conversion{}, err
	}

	payload, err := json.Marshal(domain.ConversionRequested{ConversionID: c.ID})
	if err != nil {
		return domain.Conversion{}, fmt.Errorf("marshal event: %w", err)
	}
	msg := domain.OutboxMessage{Topic: domain.TopicConversionRequested, Key: c.ID, Payload: payload}

	created, err := s.repo.CreateWithEvent(ctx, c, msg)
	if err != nil {
		return domain.Conversion{}, fmt.Errorf("save conversion: %w", err)
	}

	if created.SourceURL != c.SourceURL || created.TargetFormat != c.TargetFormat {
		return domain.Conversion{}, domain.ErrIdempotencyConflict
	}

	return created, nil
}

func (s *Conversions) Get(ctx context.Context, id string) (domain.Conversion, error) {
	if strings.TrimSpace(id) == "" {
		return domain.Conversion{}, fmt.Errorf("%w: id is required", domain.ErrInvalidInput)
	}

	return s.repo.Get(ctx, id)
}
